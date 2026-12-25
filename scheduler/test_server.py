"""Exercise the real HTTP stack using local, synthetic inference backends."""
import asyncio
import json
import secrets
import unittest

from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from .server import Scheduler
from .test_core import node, settings


class HTTPTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.auth = secrets.token_hex(20)
        self.response = "ok"
        self.replies = []
        self.count = 90
        self.seen = []
        self.working = True
        self.started = asyncio.Event()
        self.finish = asyncio.Event()
        app = web.Application()
        app.router.add_route("*", "/{path:.*}", self.upstream)
        self.server = TestServer(app)
        await self.server.start_server()
        self.addAsyncCleanup(self.server.close)

    async def upstream(self, request):
        if request.headers.get("Authorization") != "Bearer " + self.auth:
            raise web.HTTPForbidden()
        self.seen.append(request.path)
        if request.path == "/v1/models":
            return web.json_response({"data": [{"id": "private"}] if self.working else []})
        payload = await request.json()
        if request.path == "/apply-template":
            return web.json_response({"prompt": "templated"})
        if request.path == "/tokenize":
            if "content" in payload:
                return web.json_response({"tokens": [1] * self.count})
            return web.json_response({"count": self.count})
        self.replies.append(payload)
        if self.response == "busy":
            return web.json_response({"error": self.auth}, status=429, headers={"Retry-After": "9"})
        if self.response == "block":
            self.started.set()
            await self.finish.wait()
        if payload.get("stream"):
            s = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
            await s.prepare(request)
            data = json.dumps({"model": "private", "choices": [{"delta": {"content": "你好"}}]},
                              ensure_ascii=False).encode()
            i = data.index("你".encode()) + 1
            await s.write(b": pulse\r\n\r\ndata: " + data[:i])
            await s.write(data[i:] + b"\r\n\r\n")
            if self.response == "hold_stream":
                self.started.set()
                await self.finish.wait()
                return s
            if self.response != "cut":
                await s.write(b"data: [DONE]\n\n")
            return s
        return web.json_response({"model": "private", "choices": [{"message": {"content": "ok"}}]})

    async def start(self, backend="vllm", caps=None, **options):
        from unittest.mock import patch
        with patch.dict("os.environ", UPSTREAM_TOKEN=self.auth):
            cfg = settings(nodes=[node(url=str(self.server.make_url("/")).rstrip("/"), backend=backend,
                                       capabilities=caps or ["text"], limit=1, api_key_env="UPSTREAM_TOKEN")],
                           expose_routing=True, default_output=10, split_at=100, **options)
        self.scheduler = Scheduler(cfg)
        self.client = TestClient(TestServer(self.scheduler.application(), handler_cancellation=True))
        await self.client.start_server()
        self.addAsyncCleanup(self.client.close)
        self.headers = {"Authorization": "Bearer " + cfg["api_key"]}

    async def send(self, **updates):
        payload = {"model": "local-chat", "messages": [{"role": "user", "content": "hi"}]}
        return await self.client.post("/v1/chat/completions", json=payload | updates, headers=self.headers)

    async def test_tool_window_includes_generation_and_safety(self):
        await self.start(caps=["text", "tools"], safety_tokens=20)
        worker = self.scheduler.pool.nodes[0]
        worker.tool_max_tokens = 45000
        tools = [{"type": "function", "function": {"name": "read"}}]
        self.count = 44970
        self.assertEqual((await self.send(tools=tools)).status, 200)
        self.count += 1
        self.assertEqual((await self.send(tools=tools)).status, 400)
        self.assertEqual((await self.send()).status, 200)

    async def test_affinity_and_thinking(self):
        await self.start(caps=["text", "thinking"], default_thinking_off=True, affinity={"enabled": True})
        self.headers["X-Session-ID"] = "synthetic-thread"
        self.response = "busy"
        self.assertEqual((await self.send()).status, 429)
        self.assertFalse(self.scheduler.pool.affinity.bindings)
        self.response = "ok"
        self.assertEqual((await self.send()).status, 200)
        self.assertFalse(self.replies[-1]["chat_template_kwargs"]["enable_thinking"])
        self.assertNotIn("X-Session-ID", self.replies[-1])
        self.assertIn("[DONE]", await (await self.send(stream=True, enable_thinking=True)).text())
        self.assertTrue(self.replies[-1]["chat_template_kwargs"]["enable_thinking"])
        self.assertNotIn("enable_thinking", self.replies[-1])
        self.assertEqual(self.scheduler.pool.affinity.events["same_replica"], 1)
        self.assertEqual((await self.send(reasoning_effort="low")).status, 200)
        self.assertTrue(self.replies[-1]["chat_template_kwargs"]["enable_thinking"])
        self.assertEqual((await self.send(enable_thinking=False, reasoning_effort="low")).status, 400)

    async def test_auth_and_alias(self):
        await self.start()
        self.assertEqual((await self.client.get("/status")).status, 401)
        self.assertEqual((await self.client.get("/health")).status, 200)
        status = await self.client.get("/status", headers=self.headers)
        self.assertNotIn(self.auth, await status.text())
        self.assertEqual((await self.send(model="private")).status, 404)
        self.assertEqual((await self.send(n=3)).status, 400)
        self.assertEqual((await self.send(max_tokens=10, max_completion_tokens=11)).status, 400)
        self.assertEqual((await self.send(tools=[{}])).status, 400)
        answer = await self.send(max_completion_tokens=10)
        self.assertEqual(answer.headers["X-Scheduler-Lane"], "short")
        self.assertEqual((await answer.json())["model"], "local-chat")
        self.assertEqual(self.replies[-1]["model"], "private")
        self.assertEqual(self.replies[-1]["max_tokens"], 10)
        self.assertNotIn("max_completion_tokens", self.replies[-1])
        self.assertEqual((await self.send(max_tokens=131072)).status, 400)

    async def test_configured_tokenizer_grace(self):
        from unittest.mock import AsyncMock, patch
        from scheduler.policy import apply_policy

        await self.start(scheduling={"enabled": True, "interactive_cutoff": 8,
                                     "tokenize_grace_bytes": 256, "tokenize_grace_s": .15})
        with patch("scheduler.server.asyncio.sleep", new_callable=AsyncMock) as pause:
            self.assertEqual((await self.send()).status, 200)
            pause.assert_not_awaited()
            large = [{"role": "user", "content": "a" * 300}]

            def scan(*args):
                pause.assert_awaited_once_with(.15)
                return apply_policy(*args)

            with patch("scheduler.server.apply_policy", side_effect=scan) as policy:
                self.assertEqual((await self.send(messages=large)).status, 200)
                policy.assert_called_once()
            pause.assert_awaited_once_with(.15)

    async def test_llama_cpp_and_stream(self):
        await self.start("llama_cpp")
        r = await self.send(stream=True, max_tokens=11)
        self.assertEqual(r.headers["X-Scheduler-Lane"], "long")
        text = await r.text()
        self.assertIn("你好", text)
        self.assertNotIn("private", text)
        self.assertIn("local-chat", text)
        self.assertEqual(text.count("[DONE]"), 1)
        self.assertIn("/apply-template", self.seen)
        self.assertIn("/tokenize", self.seen)
        self.assertEqual(self.scheduler.pool.large_active, 0)

    async def test_features_skip_large_text_grace(self):
        from unittest.mock import AsyncMock, patch

        await self.start("openai", ["text", "vision"], scheduling={
            "enabled": True, "interactive_cutoff": 8, "tokenize_grace_bytes": 32, "tokenize_grace_s": .2,
        })
        msg = [{"role": "user", "content": [{"type": "image_url",
                                             "image_url": {"url": "data:image/png;base64,AA=="}}]}]
        with patch("scheduler.server.asyncio.sleep", new_callable=AsyncMock) as pause:
            self.assertEqual((await self.send(messages=msg)).status, 200)
            pause.assert_not_awaited()

    async def test_tools_and_media(self):
        await self.start("openai", ["text", "tools", "vision"])
        tools = [{"type": "function", "function": {"name": "read_ticket"}}]
        self.assertEqual((await self.send(tools=tools)).status, 200)
        self.assertEqual(self.replies[-1]["tools"], tools)
        msg = [{"role": "user", "content": [{"type": "image_url",
                                             "image_url": {"url": "data:image/png;base64,AA=="}}]}]
        r = await self.send(messages=msg)
        self.assertEqual(r.headers["X-Scheduler-Lane"], "features")
        self.assertEqual(self.replies[-1]["messages"], msg)
        self.assertNotIn("/tokenize", self.seen)

    async def test_health_and_errors(self):
        await self.start()
        self.working = False
        await self.scheduler.probe_all()
        self.assertEqual((await self.send()).status, 503)
        self.working = True
        await self.scheduler.probe_all()
        self.response = "busy"
        r = await self.send()
        self.assertEqual(r.status, 429)
        self.assertEqual(r.headers["Retry-After"], "9")
        self.assertNotIn(self.auth, await r.text())
        self.assertEqual(len(self.replies), 1)

    async def test_no_duplicate_on_stream_interruption(self):
        await self.start()
        self.response = "cut"
        import aiohttp
        try:
            r = await self.send(stream=True)
            self.assertNotIn("[DONE]", await r.text())
        except aiohttp.ClientError:
            pass
        self.assertEqual(len(self.replies), 1)
        self.assertEqual(self.scheduler.pool.queue_events["short"]["incomplete"], 1)
        self.assertFalse(self.scheduler.pool.nodes[0].tokens)

    async def test_cancel_running_stream(self):
        await self.start(waiting_limits={"short": 0})
        self.response = "hold_stream"
        try:
            r = await self.send(stream=True)
            await asyncio.wait_for(self.started.wait(), 3)
            self.assertTrue(await r.content.readline())
            self.assertEqual((await self.send()).status, 429)
            r.close()
            async with asyncio.timeout(3):
                while self.scheduler.inflight:
                    await asyncio.sleep(0.01)
            self.assertFalse(self.scheduler.pool.nodes[0].tokens)
            self.assertEqual(self.scheduler.pool.queue_events["short"]["cancelled"], 1)
            self.response = "ok"
            self.assertEqual((await self.send()).status, 200)
        finally:
            self.finish.set()

    async def test_queued_overflow(self):
        await self.start(waiting_limits={"short": 0})
        self.response = "block"
        task = asyncio.create_task(self.send())
        try:
            await asyncio.wait_for(self.started.wait(), 3)
            self.assertEqual((await self.send()).status, 429)
        finally:
            self.finish.set()
        self.assertEqual((await task).status, 200)
        self.assertFalse(self.scheduler.inflight)
