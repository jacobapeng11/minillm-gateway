"""Run the standalone MiniLLM GPU scheduler."""
import argparse
import json
from pathlib import Path
import secrets
import tomllib

from aiohttp import web

from . import config
from .server import Scheduler


def fleet_template(replicas):
    template = Path(__file__).with_name("fleet.example.toml").read_text(encoding="utf-8")
    if not replicas:
        return template
    endpoints = {}
    for pair in replicas:
        name, sep, url = pair.partition("=")
        if not sep or name in endpoints or not url:
            raise ValueError("use one --replica NAME=URL per worker")
        endpoints[name] = url
    header, *nodes = template.split("[[nodes]]")
    blocks = [header]
    for node in nodes:
        spec = tomllib.loads(node)
        if spec["name"] in endpoints:
            url = endpoints.pop(spec["name"])
            blocks.append("[[nodes]]" + node.replace(json.dumps(spec["url"]), json.dumps(url), 1))
    if endpoints:
        raise ValueError("unknown replica name in fleet example")
    return "".join(blocks)


def initialize(args):
    folder = args.directory
    if args.fleet:
        if any((args.url, args.backend, args.upstream_model)):
            raise ValueError("use --replica with --fleet, then edit per-node model IDs in TOML")
        content = fleet_template(args.replica)
    else:
        if args.replica:
            raise ValueError("--replica requires --fleet")
        template = Path(__file__).with_name("scheduler.example.toml").read_text(encoding="utf-8")
        header, node = template.split("[[nodes]]", 1)
        node = (node.replace('"http://127.0.0.1:8080"', json.dumps(args.url or "http://127.0.0.1:8080"))
                .replace('model = "local-chat"', "model = " + json.dumps(args.upstream_model or "local-chat"))
                .replace('backend = "vllm"', "backend = " + json.dumps(args.backend or "vllm")))
        content = header + "[[nodes]]" + node
    candidate = tomllib.loads(content)
    candidate.pop("api_key_file")
    config.configure(candidate, folder, demo=True)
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
""".replace("[local-chat]", "[" + candidate["model"] + "]"),
    }
    if any((folder / name).exists() for name in files):
        raise ValueError("destination already contains configuration or credentials")
    for name, value in files.items():
        path = folder / name
        with path.open("x", encoding="utf-8", newline="\n") as target:
            path.chmod(0o600)
            target.write(value)
    print("Created scheduler.toml, gateway.yaml and two separate key files.")
    if args.fleet and not args.replica:
        print("Replace all .invalid endpoints and review model IDs and limits before serving.")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    commands = cli.add_subparsers(dest="action", required=True)
    init = commands.add_parser("init", help="generate private local configs without overwriting files")
    init.add_argument("directory", type=Path)
    init.add_argument("--url")
    init.add_argument("--backend", choices=("vllm", "llama_cpp", "openai"))
    init.add_argument("--upstream-model")
    init.add_argument("--fleet", action="store_true", help="initialize the configurable multi-replica policy")
    init.add_argument("--replica", action="append", metavar="NAME=URL",
                      help="keep only the selected fleet entries, with these backend root URLs")
    demo = commands.add_parser("demo", help="two synthetic loopback workers, no secrets or GPU needed")
    demo.add_argument("--port", type=int, default=8000)
    demo.add_argument("--fleet", action="store_true", help="simulate every replica in fleet.example.toml")
    for action in ("serve", "check"):
        commands.add_parser(action).add_argument("config", type=Path)
    args = cli.parse_args()
    if args.action == "demo":
        from .demo import application
        app, host, port = application(args.port, fleet=args.fleet), "127.0.0.1", args.port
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
