"""Local replay harness. One admission budget shared across all plans; only Higress selects nodes."""

import asyncio, time, json, hashlib, hmac, re, secrets, sys
from aiohttp import web, ClientSession, ClientTimeout
from scheduler import config
from scheduler.server import Scheduler, prepare, relay_sse
from scheduler.policy import validate, thinking_options, inspect_payload, tool_exception

cfg = config.load(sys.argv[1])
s = Scheduler(cfg)
model = cfg["model"]
by_name = {n.name: n for n in s.pool.nodes}
nodes = [by_name[k] for k in ("guarded", "dual-d", "dual-mix")]
assert len(nodes) == 3 and all(n.large_limit == 2 for n in nodes)
auth = "Bearer " + cfg["api_key"]
allowed = asyncio.Semaphore(6)
slots = [asyncio.Semaphore(2) for n in nodes]
active = [0, 0, 0]
pending = [0, 0, 0]
held = {}
tokens = [0, 0, 0]
grants = {}
wait = 0


def release(h):
    if held.pop(h, None):
        allowed.release()


def fail(status):
    return web.json_response({"error": {"code": status}}, status=status)


def now():
    return time.monotonic()


async def metrics(req):
    i = req.app["i"]
    node = nodes[i]
    try:
        async with s.http.get(
            node.url + "/metrics",
            headers=node.headers(),
            timeout=1.8,
            allow_redirects=False,
        ) as r:
            if r.status != 200:
                return fail(503)
            lines = (await r.text()).splitlines()

        def val(k):
            return sum(
                float(l.split()[-1])
                for l in lines
                if l.split("{")[0].split(" ")[0].split(":")[-1] == k
            )

        queue = (
            val("num_requests_waiting" if i == 0 else "requests_deferred") + pending[i]
        )
        data = "vllm:num_requests_waiting " + str(queue) + "\n"
        if i == 0:
            data += "vllm:kv_cache_usage_perc " + str(val("kv_cache_usage_perc")) + "\n"
        return web.Response(text=data)
    except Exception:
        return fail(503)


async def back(req):
    i = req.app["i"]
    node = nodes[i]
    gid = req.headers.get("x-lab-id", "")
    if gid not in grants:
        return fail(403)
    rid, started, cap, rawsha, ts = grants.pop(gid)
    body = await req.read()
    if not hmac.compare_digest(hashlib.sha256(body).digest(), rawsha) or i not in cap:
        return fail(400)
    payload = json.loads(body)
    pending[i] += 1
    try:
        try:
            await asyncio.wait_for(
                slots[i].acquire(), max(0.001, 115 - (now() - started))
            )
        except TimeoutError:
            return fail(429)
    finally:
        pending[i] -= 1
    amt = cap[i]
    try:
        if amt + tokens[i] > node.budget:
            return fail(429)
        tokens[i] += amt
        active[i] += 1
        try:
            print(
                json.dumps(
                    dict(
                        request_id=rid,
                        backend=node.name,
                        queue_ms=round((now() - started) * 1e3, 2),
                        token_ms=ts,
                        via=req.headers.get("x-policy-route", ""),
                        p=amt,
                    )
                ),
                flush=True,
            )
            data = prepare(node, payload)
            async with s.http.post(
                node.url + "/v1/chat/completions",
                json=data,
                headers=node.headers(),
                allow_redirects=False,
            ) as r:
                if r.status != 200:
                    return fail(r.status)
                out = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
                await out.prepare(req)
                async for b in r.content.iter_any():
                    await out.write(b)
                await out.write_eof()
                return out
        finally:
            tokens[i] -= amt
            active[i] -= 1
    finally:
        slots[i].release()


async def front(req):
    global wait
    if not hmac.compare_digest(
        req.headers.get("Authorization", "").encode(), auth.encode()
    ):
        return fail(401)
    rid = req.headers.get("X-Request-ID", "")
    sid = req.headers.get("X-Session-ID", "")
    if not re.fullmatch("[a-f0-9]{32}", rid) or not re.fullmatch(
        "[a-f0-9]{10}-[0-9]{3}", sid
    ):
        return fail(403)
    raw = await req.read()
    payload = json.loads(raw)
    if payload.get("model") != model or not payload.get("stream"):
        return fail(400)
    begin = now()
    output = validate(payload, cfg["default_output"])
    thinking_options(payload, True)
    required, _ = inspect_payload(payload)
    if required != {"tools"}:
        return fail(400)
    if len(raw) > 16384:
        await asyncio.sleep(0.16)
    counts = await asyncio.gather(
        s.count_group(nodes[:1], payload, False),
        s.count_group(nodes[1:], payload, False),
    )
    cap = {}
    for i, n in enumerate(nodes):
        cnt = counts[int(i > 0)]
        if (
            cnt is not None
            and cnt + output + 64 <= min(n.context, n.budget)
            and (not n.lookup_only or tool_exception(n, payload, required))
        ):
            cap[i] = cnt + output + 64
    if len(cap) != 3:
        return fail(503)
    started = now()
    ts = round((started - begin) * 1000, 2)
    if sid in held:
        held.pop(sid).cancel()
    else:
        if wait >= 16 and allowed.locked():
            return fail(429)
        wait += 1
        try:
            try:
                async with asyncio.timeout(115):
                    await allowed.acquire()
            except TimeoutError:
                return fail(429)
        finally:
            wait -= 1
    keep = False
    gid = secrets.token_hex(16)
    try:
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode()
        grants[gid] = (rid, started, cap, hashlib.sha256(body).digest(), ts)
        heads = {
            "Content-Type": "application/json",
            "x-lab-id": gid,
            "x-session-id": sid,
            "x-token-budgets": ",".join(str(cap[i]) for i in range(3)),
            "x-running": ",".join(map(str, active)),
            "x-reserved-tokens": ",".join(map(str, tokens)),
        }
        url = "http://127.0.0.1:%d/v1/chat/completions" % (18340 + req.app["i"])
        async with s.http.post(
            url, headers=heads, data=body, allow_redirects=False
        ) as res:
            if res.status != 200:
                print("gateway-status", res.status, flush=True)
                return fail(res.status)
            out = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
            await out.prepare(req)
            tool = await relay_sse(res, out, model, 16 << 20)
            if tool and sid not in held:
                held[sid] = asyncio.get_running_loop().call_later(1.5, release, sid)
                keep = True
            return out
    finally:
        grants.pop(gid, None)
        if not keep:
            allowed.release()


async def main():
    async with ClientSession(
        timeout=ClientTimeout(total=None, connect=4, sock_read=315), trust_env=False
    ) as sess:
        s.http = sess
        services = []
        for backend in [True, False]:
            for i in range(3):
                a = web.Application(client_max_size=16 << 20)
                a["i"] = i if backend else i + 1
                if backend:
                    a.router.add_get("/metrics", metrics)
                a.router.add_post("/v1/chat/completions", back if backend else front)
                r = web.AppRunner(a, access_log=None, handler_cancellation=True)
                await r.setup()
                await web.TCPSite(
                    r, "127.0.0.1", (18361 if backend else 18331) + i
                ).start()
                services.append(r)
        print("ready", flush=True)
        await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
