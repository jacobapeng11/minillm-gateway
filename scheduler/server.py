"""Authenticated OpenAI chat endpoint, integrated tokenizers and SSE relay."""
import asyncio
from contextlib import suppress
import hmac
import json
import time

import aiohttp
from aiohttp import web

from .core import Pool, QueueUnavailable
from .policy import apply_policy, inspect_payload, thinking_options, tool_exception, validate


def error(status, code, message, retry=None):
    headers = {} if retry is None else {"Retry-After": str(retry)}
    return web.json_response({"error": {"type": code, "code": code, "message": message}},
                             status=status, headers=headers)


def prepare(node, payload):
    body = dict(payload, model=node.model)
    # Keep this prefix identical for the tool call and result. Never mutate
    # messages shared with the other candidate tokenizers or change a reply.
    if node.tool_system_note and payload.get("tools"):
        messages = payload["messages"]
        first = messages[0]
        if first.get("role") == "system":
            if isinstance(first.get("content"), str):
                system = dict(first, content=first["content"] + "\n" + node.tool_system_note)
                body["messages"] = [system, *messages[1:]]
        elif first.get("role") != "developer":
            body["messages"] = [{"role": "system", "content": node.tool_system_note}, *messages]
    if node.disable_thinking:
        kwargs = dict(body.get("chat_template_kwargs", {}))
        kwargs.update(enable_thinking=False, reasoning_effort="off")
        body["chat_template_kwargs"] = kwargs
    effort = body.get("reasoning_effort")
    if isinstance(effort, str) and effort in node.effort_map:
        body["reasoning_effort"] = node.effort_map[effort]
    template = body.get("chat_template_kwargs", {})
    effort = template.get("reasoning_effort")
    if isinstance(effort, str) and effort in node.effort_map:
        body["chat_template_kwargs"] = dict(template, reasoning_effort=node.effort_map[effort])
    return body


def rewrite(data, alias):
    if not isinstance(data, dict) or data.get("error"):
        raise ValueError("invalid upstream response")
    if "model" in data or "choices" in data:
        data["model"] = alias
    return data


async def relay_sse(response, out, alias, limit):
    """Handle split UTF-8, comments and multiline SSE, including tool deltas."""
    pending = bytearray()
    lines = []
    size = 0
    seen = False
    tool_call = False
    async for chunk in response.content.iter_any():
        pending.extend(chunk)
        start = 0
        while (end := pending.find(b"\n", start)) >= 0:
            line = bytes(pending[start:end]).rstrip(b"\r")
            start = end + 1
            size += len(line)
            if size > limit:
                raise ValueError("oversize event")
            if line.startswith(b"data:"):
                lines.append(line[5:].lstrip(b" "))
            elif line.startswith(b":"):
                await out.write(b": keep-alive\n\n")
            elif not line:
                size = 0
                if not lines:
                    continue
                event = b"\n".join(lines)
                lines.clear()
                if event.strip() == b"[DONE]":
                    if not seen:
                        raise ValueError("missing completion")
                    await out.write(b"data: [DONE]\n\n")
                    await out.write_eof()
                    return tool_call
                item = rewrite(json.loads(event), alias)
                seen |= bool(item.get("choices"))
                tool_call |= any(c.get("finish_reason") == "tool_calls" for c in item.get("choices") or [])
                data = json.dumps(item, ensure_ascii=False, separators=(",", ":")).encode()
                await out.write(b"data: " + data + b"\n\n")
        del pending[:start]
        if len(pending) + size > limit:
            raise ValueError("oversize event")
    raise ValueError("stream ended before completion")


class Scheduler:
    def __init__(self, cfg):
        self.cfg = cfg
        self.pool = Pool(cfg)
        self.counters = asyncio.Semaphore(cfg["tokenize_parallel"])
        self.inflight = 0
        self.overloads = 0
        self.model = cfg["model"]
        self.body_limit = cfg["body_mib"] << 20

    @web.middleware
    async def authorize(self, request, handler):
        if request.path != "/health" and self.cfg["api_key"]:
            values = request.headers.getall("Authorization", [])
            expected = ("Bearer " + self.cfg["api_key"]).encode()
            if len(values) != 1 or not hmac.compare_digest(values[0].encode(), expected):
                return error(401, "authentication_error", "A scheduler key is required")
        return await handler(request)

    async def connections(self, app):
        timeout = aiohttp.ClientTimeout(total=None, connect=self.cfg["connect_timeout_s"],
                                        sock_read=self.cfg["read_timeout_s"])
        async with aiohttp.ClientSession(timeout=timeout, trust_env=False,
                                         cookie_jar=aiohttp.DummyCookieJar(),
                                         headers={"Accept-Encoding": "identity"},
                                         connector=aiohttp.TCPConnector(
                                             limit=self.cfg["max_inflight"] + len(self.pool.nodes)
                                         )) as self.http:
            await self.probe_all()
            task = asyncio.create_task(self.probe_periodically())
            try:
                yield
            finally:
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task

    async def probe(self, node):
        try:
            async with self.http.get(node.url + node.health_path, timeout=self.cfg["health_timeout_s"],
                                     headers=node.headers(), allow_redirects=False) as res:
                ok = res.status == 200
                if ok and node.health_path == "/v1/models":
                    data = await res.json()
                    ok = any(item.get("id") == node.model for item in data["data"])
                node.healthy = ok
        except (aiohttp.ClientError, TimeoutError, ValueError, TypeError, AttributeError, KeyError):
            node.healthy = False

    async def probe_all(self):
        await asyncio.gather(*(self.probe(node) for node in self.pool.nodes))
        self.pool.dispatch()

    async def probe_periodically(self):
        while True:
            await asyncio.sleep(self.cfg["health_interval_s"])
            await self.probe_all()

    async def count_on(self, node, payload, media):
        body = prepare(node, payload)
        fields = ("messages", "tools", "tool_choice", "documents", "add_generation_prompt",
                  "continue_final_message", "add_special_tokens", "chat_template_kwargs", "model")
        data = {k: body[k] for k in fields if k in body}
        if media:
            # The engine owns media expansion. Reserve a complete slot until EOF.
            return 0
        if node.backend == "openai":
            # Explicit fallback for API servers without a tokenizer. Not a token count.
            return len(json.dumps(data, ensure_ascii=False).encode())

        async def post(path, obj):
            async with self.http.post(node.url + path, json=obj, headers=node.headers(),
                                      allow_redirects=False) as response:
                if response.status != 200:
                    raise ValueError("tokenizer rejected request")
                return await response.json()

        async with self.counters, asyncio.timeout(self.cfg["tokenize_timeout_s"]):
            if node.backend == "llama_cpp":
                prompt = (await post("/apply-template", data))["prompt"]
                if not isinstance(prompt, str):
                    raise ValueError("invalid template")
                result = await post("/tokenize", {"content": prompt, "add_special": True, "parse_special": True})
                if isinstance(result.get("tokens"), list):
                    return len(result["tokens"])
            else:
                result = await post("/tokenize", data)
                if type(result.get("count")) is int and result["count"] >= 0:
                    return result["count"]
        raise ValueError("invalid token count")

    async def count_group(self, group, payload, media):
        # Identical template/tokenizer pairs opt in to sharing a single count.
        for n in group:
            try:
                return await self.count_on(n, payload, media)
            except (aiohttp.ClientError, TimeoutError, ValueError, KeyError, AttributeError, TypeError):
                continue
        return None

    async def health(self, request):
        ok = any(n.healthy for n in self.pool.nodes)
        return web.json_response({"ready": ok}, status=200 if ok else 503)

    async def models(self, request):
        return web.json_response({"object": "list", "data": [
            {"id": self.model, "object": "model", "owned_by": "local", "created": 0,
             "max_model_len": self.cfg["context_limit"]}]})

    async def status(self, request):
        return web.json_response(dict(self.pool.status(), inflight=self.inflight, overloads=self.overloads))

    async def chat(self, request):
        if self.inflight >= self.cfg["max_inflight"]:
            self.overloads += 1
            return error(429, "rate_limit_error", "Too many concurrent requests", 2)
        self.inflight += 1
        try:
            return await self.route(request)
        finally:
            self.inflight -= 1

    async def route(self, request):
        try:
            body = await request.read()
            payload = json.loads(body)
            output = validate(payload, self.cfg["default_output"])
            thinking_options(payload, self.cfg["default_thinking_off"])
        except (ValueError, UnicodeError, RecursionError):
            return error(400, "invalid_request_error", "Invalid messages, template, stream or output limit")
        except web.HTTPRequestEntityTooLarge:
            return error(413, "body_too_large", "Request exceeds the body limit")
        if payload.get("model") != self.model:
            return error(404, "model_not_found", "Use the public model alias")
        required, texts = inspect_payload(payload)
        features = bool(required.intersection(self.cfg["feature_routes"]))
        # A burst of long regex scans can block small responses before tokenization.
        routing = self.cfg["scheduling"]
        if (routing["enabled"] and not features and len(body) > routing["tokenize_grace_bytes"]
                and routing["tokenize_grace_s"]):
            await asyncio.sleep(routing["tokenize_grace_s"])
        del body
        guarded, lookup = apply_policy(payload, self.cfg["policy"], required, texts)
        del texts
        media = bool(required.intersection({"vision", "audio", "other"}))
        exceptions = {n for n in self.pool.nodes if tool_exception(n, payload, required)}
        compatible = [n for n in self.pool.nodes if required.issubset(n.capabilities)
                      and (not guarded or n.allow_guarded) and (not n.lookup_only or lookup or n in exceptions)
                      and not (n.disable_thinking and "thinking" in required)]
        if not compatible:
            return error(400, "unsupported_capability", "No configured replica supports this request")
        groups = {}
        for node in compatible:
            if node.healthy:
                group = (node.tokenizer_group or node.name, node.backend, node.disable_thinking,
                         node.tool_system_note)
                groups.setdefault(group, []).append(node)
        if not groups:
            return error(503, "upstream_unavailable", "No compatible replica is healthy")
        counts = await asyncio.gather(*(self.count_group(g, payload, media) for g in groups.values()))
        by_node = {n: count for g, count in zip(groups.values(), counts) if count is not None for n in g}
        if not by_node:
            return error(503, "tokenizer_unavailable", "No compatible token counter is available")
        cfg = self.cfg
        usable = {n: c for n, c in by_node.items() if c + output <= min(cfg["context_limit"], n.context, n.budget)}
        if not usable:
            return error(400, "context_length_exceeded", "Prompt and requested completion exceed available windows")
        # One conservative reservation across compatible templates prevents overbooking.
        raw = max(usable.values()) + output
        if features:
            lane = "features"
        elif raw <= cfg["split_at"]:
            lane = "short"
        elif raw <= cfg["extended_after"]:
            lane = "long"
        else:
            lane = "extended"
        if not cfg["lane_limits"][lane]:
            return error(400, "unsupported_tier", "Request tier is disabled")
        if media:
            reserve = max(min(n.context, n.budget) for n in usable)
        elif lane in ("long", "extended"):
            reserve = min(cfg["context_limit"], raw + cfg["safety_tokens"])
        else:
            reserve = raw
        if "tools" in required:
            usable = {n: c for n, c in usable.items() if not n.tool_max_tokens or reserve <= n.tool_max_tokens}
            if not usable:
                return error(400, "context_length_exceeded", "Request exceeds configured tool windows")
        if not any(n.supports(lane, reserve, guarded) for n in usable):
            if not any(reserve <= min(n.context, n.budget) for n in usable):
                return error(400, "context_length_exceeded", "No room for the configured safety margin")
            return error(503, "upstream_unavailable", "No healthy replica can serve this tier")
        start = time.monotonic()
        try:
            session = self.pool.affinity.key(request.headers, payload)
            async with self.pool.acquire(lane, reserve, guarded, usable, lookup=lookup or bool(exceptions),
                                         session=session,
                                         tool_result=payload["messages"][-1].get("role") == "tool") as node:
                waited = time.monotonic() - start
                return await self.forward(request, node, payload, lane, reserve, waited)
        except QueueUnavailable:
            return error(503, "upstream_unavailable", "No healthy replica can serve this tier")
        except (TimeoutError, OverflowError):
            return error(429, "rate_limit_error", "Inference queue is busy", cfg["retry_after"][lane])

    async def forward(self, request, node, payload, lane, reserve, waited):
        def record(event):
            self.pool.record_event(lane, reserve, event)

        headers = node.headers()
        if request.headers.get("X-Request-ID"):
            headers["X-Request-ID"] = request.headers["X-Request-ID"]
        response_headers = {"Cache-Control": "no-store", "X-Accel-Buffering": "no"}
        if self.cfg["expose_routing"]:
            response_headers.update({"X-Scheduler-Node": node.name, "X-Scheduler-Lane": lane,
                                     "X-Scheduler-Wait-Ms": f"{1000 * waited:.1f}"})
        out = None
        try:
            async with self.http.post(node.url + "/v1/chat/completions", json=prepare(node, payload),
                                      headers=headers, allow_redirects=False) as res:
                if res.status != 200:
                    status = res.status if res.status in (400, 413, 422, 429, 503, 504) else 502
                    record({429: "upstream_overflow", 504: "upstream_timeout"}.get(status, "upstream_failed"))
                    return error(status, "upstream_error", "Backend rejected the request",
                                 res.headers.get("Retry-After") if status == 429 else None)
                if payload.get("stream"):
                    if res.content_type != "text/event-stream":
                        raise ValueError("invalid SSE")
                    out = web.StreamResponse(headers=response_headers)
                    out.content_type = "text/event-stream"
                    await out.prepare(request)
                    tool_call = await relay_sse(res, out, self.model, self.body_limit)
                    result = out
                else:
                    content = rewrite(await res.json(), self.model)
                    if not content.get("choices"):
                        raise ValueError("invalid completion")
                    tool_call = any(c.get("finish_reason") == "tool_calls" for c in content["choices"])
                    result = web.json_response(content, headers=response_headers)
                affinity = self.pool.affinity
                affinity.remember(affinity.key(request.headers, payload), node,
                                  tool_call and lane in ("long", "extended"), self.pool.dispatch,
                                  tokens=reserve, lane=lane)
                record("completed")
                return result
        except asyncio.CancelledError:
            record("cancelled")
            raise
        except (aiohttp.ClientError, OSError, ValueError, TimeoutError) as exc:
            timed_out = isinstance(exc, TimeoutError)
            record("upstream_timeout" if timed_out else "upstream_failed")
            if isinstance(exc, aiohttp.ClientConnectorError):
                node.healthy = False
            if out is not None and out.prepared:
                record("incomplete")
                if request.transport is not None:
                    request.transport.close()
                return out
            return error(504 if timed_out else 502, "upstream_error", "No valid completion from backend")

    def application(self):
        app = web.Application(client_max_size=self.body_limit, middlewares=[self.authorize])
        app.cleanup_ctx.append(self.connections)
        app.router.add_get("/health", self.health)
        app.router.add_get("/status", self.status)
        app.router.add_get("/v1/models", self.models)
        app.router.add_post("/v1/chat/completions", self.chat)
        return app
