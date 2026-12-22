"""Loopback-only protocol fixtures. These workers do not run inference."""
import asyncio
import json
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path

from aiohttp import web

from .config import configure
from .server import Scheduler


@asynccontextmanager
async def worker(name):
    async def models(request):
        return web.json_response({"data": [{"id": name}]})

    async def count(request):
        return web.json_response({"count": len((await request.json())["messages"][0]["content"])})

    async def chat(request):
        body = await request.json()
        if body["model"] != name:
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
    app.router.add_post("/tokenize", count)
    app.router.add_post("/v1/chat/completions", chat)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    try:
        await web.TCPSite(runner, "127.0.0.1", 0).start()
        yield "http://127.0.0.1:" + str(runner.addresses[0][1])
    finally:
        await runner.cleanup()


async def application(port):
    stack = AsyncExitStack()
    try:
        replicas = []
        for name, minimum, maximum in (("demo-short", 0, 128), ("demo-long", 129, 4096)):
            url = await stack.enter_async_context(worker(name))
            replicas.append(dict(name=name, model=name, url=url, context=maximum,
                                 min_request_tokens=minimum, limit=1))
        data = dict(nodes=replicas, split_at=128, default_output=16, context_limit=4096,
                    port=port, expose_routing=True, very_long_min_tokens=2048)
        app = Scheduler(configure(data, Path.cwd(), demo=True)).application()
    except BaseException:
        await stack.aclose()
        raise

    async def stop_workers(app):
        await stack.aclose()

    app.on_cleanup.append(stop_workers)
    return app
