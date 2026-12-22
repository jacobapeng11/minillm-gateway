"""Run the standalone MiniLLM GPU scheduler."""
import argparse
import json
from pathlib import Path
import secrets
import tomllib

from aiohttp import web

from . import config
from .server import Scheduler


def initialize(args):
    folder = args.directory
    template = Path(__file__).with_name("scheduler.example.toml").read_text(encoding="utf-8")
    header, node = template.split("[[nodes]]", 1)
    node = (node.replace('"http://127.0.0.1:8080"', json.dumps(args.url))
            .replace('model = "local-chat"', "model = " + json.dumps(args.upstream_model))
            .replace('backend = "vllm"', "backend = " + json.dumps(args.backend)))
    content = header + "[[nodes]]" + node
    candidate = tomllib.loads(content)
    config.parse_node(candidate["nodes"][0], folder)
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    files = {
        "scheduler.key": secrets.token_urlsafe(32) + "\n",
        "client.key": secrets.token_urlsafe(32) + "\n",
        "scheduler.toml": content,
        "gateway.yaml": """listen: 127.0.0.1:8020
providers:
  local:
    adapter: openai
    base_url: http://127.0.0.1:8000/v1
    secret_file: ./scheduler.key
    models: [local-chat]
    enabled: [local-chat]
    stream_enabled: [local-chat]
clients:
  app:
    key_file: ./client.key
    allow: [local-chat]
""",
    }
    if any((folder / name).exists() for name in files):
        raise ValueError("destination already contains configuration or credentials")
    for name, value in files.items():
        path = folder / name
        with path.open("x", encoding="utf-8", newline="\n") as target:
            path.chmod(0o600)
            target.write(value)
    print("Created scheduler.toml, gateway.yaml and two separate key files.")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    commands = cli.add_subparsers(dest="action", required=True)
    init = commands.add_parser("init", help="generate private local configs without overwriting files")
    init.add_argument("directory", type=Path)
    init.add_argument("--url", default="http://127.0.0.1:8080")
    init.add_argument("--backend", choices=("vllm", "llama_cpp", "openai"), default="vllm")
    init.add_argument("--upstream-model", default="local-chat")
    demo = commands.add_parser("demo", help="two synthetic loopback workers, no secrets or GPU needed")
    demo.add_argument("--port", type=int, default=8000)
    for action in ("serve", "check"):
        commands.add_parser(action).add_argument("config", type=Path)
    args = cli.parse_args()
    if args.action == "demo":
        from .demo import application
        app, host, port = application(args.port), "127.0.0.1", args.port
    else:
        try:
            if args.action == "init":
                initialize(args)
                return
            cfg = config.load(args.config)
            app, host, port = Scheduler(cfg).application(), cfg["host"], cfg["port"]
        except (TypeError, ValueError, OSError, OverflowError) as exc:
            # Do not echo TOML content, raw URLs or credential paths.
            if isinstance(exc, tomllib.TOMLDecodeError):
                cli.error("invalid TOML syntax")
            cli.error(str(exc) if type(exc) is ValueError else "invalid or inaccessible configuration")
        if args.action == "check":
            print(f"OK: {len(cfg['nodes'])} replicas")
            return
    web.run_app(app, host=host, port=port, access_log=None, handler_cancellation=True)


if __name__ == "__main__":
    main()
