"""Loopback-only protocol fixtures. These workers do not run inference."""
import asyncio
import json
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path
import tomllib

from aiohttp import web

from .config import configure
from .server import Scheduler


@asynccontextmanager
async def worker(name, model=None):
    model = model or name

    async def models(request):
        return web.json_response({"data": [{"id": model}]})

    def prompt(payload):
        return "".join(m["content"] for m in payload["messages"] if isinstance(m.get("content"), str))

    async def apply_template(request):
        return web.json_response({"prompt": prompt(await request.json())})

    async def count(request):
        payload = await request.json()
        if "content" in payload:
            return web.json_response({"tokens": [1] * min(len(payload["content"]), 131073)})
        return web.json_response({"count": len(prompt(payload))})

    async def chat(request):
        body = await request.json()
        if body["model"] != model:
            raise web.HTTPBadRequest()
        await asyncio.sleep(.025)
        content = "Demo only · " + name
        message = {"role": "assistant", "content": content}
        if not body.get("stream"):
            return web.json_response({"model": name, "choices": [{"message": message}]})
        stream = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
        await stream.prepare(request)
        part = {"model": name, "choices": [{"index": 0, "delta": message}]}
        await stream.write(b"data: " + json.dumps(part).encode() + b"\n\n")
        await stream.write(b"data: [DONE]\n\n")
        await stream.write_eof()
        return stream

    app = web.Application()
    app.router.add_get("/v1/models", models)
    app.router.add_post("/apply-template", apply_template)
    app.router.add_post("/tokenize", count)
    app.router.add_post("/v1/chat/completions", chat)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    try:
        await web.TCPSite(runner, "127.0.0.1", 0).start()
        yield "http://127.0.0.1:" + str(runner.addresses[0][1])
    finally:
        await runner.cleanup()


async def application(port, *, fleet=False):
    stack = AsyncExitStack()
    try:
        if fleet:
            data = tomllib.loads(Path(__file__).with_name("fleet.example.toml").read_text(encoding="utf-8"))
            data.pop("api_key_file")
        else:
            replicas = []
            for name, minimum, maximum in (("demo-short", 0, 128), ("demo-long", 129, 4096)):
                replicas.append(dict(name=name, model=name, min_request_tokens=minimum,
                                     context=maximum, limit=1))
            data = dict(nodes=replicas, split_at=128, default_output=16, context_limit=4096,
                        very_long_min_tokens=2048)
        for n in data["nodes"]:
            n["url"] = await stack.enter_async_context(worker(n["name"], n["model"]))
        data.update(port=port, expose_routing=True)
        app = Scheduler(configure(data, Path.cwd(), demo=True)).application()
    except BaseException:
        await stack.aclose()
        raise

    async def stop_workers(app):
        await stack.aclose()

    app.on_cleanup.append(stop_workers)
    return app
