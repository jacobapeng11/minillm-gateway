"""Load TOML without embedding deployment credentials in configuration."""
from copy import deepcopy
from ipaddress import ip_address
import math
import os
from pathlib import Path
import re
import tomllib
from urllib.parse import urlsplit


CAPABILITIES = {"text", "tools", "structured", "vision", "audio", "other", "thinking"}
DEFAULTS = {
    "host": "127.0.0.1", "port": 8000, "model": "local-chat",
    "body_mib": 16, "max_inflight": 128, "default_output": 1024, "safety_tokens": 64,
    "health_interval_s": 10.0, "health_timeout_s": 3.0, "tokenize_timeout_s": 20.0,
    "connect_timeout_s": 4.0, "read_timeout_s": 870.0, "tokenize_parallel": 16,
    "default_thinking_off": False,
    "expose_routing": False, "feature_routes": ["vision", "audio", "other"],
    "limit": 12, "max_waiting": 128, "context_limit": 131072,
    "split_at": 32768, "extended_after": 131072, "large_limit": 4,
    "prioritize_short": True, "very_long_min_tokens": 92160,
    "very_long_wait_reserve": 2, "guarded_long_admission_delay_s": 0.0,
    "lane_limits": {"short": 8, "long": 4, "extended": 0, "features": 2},
    "waiting_limits": {"short": 64, "long": 6, "extended": 0, "features": 12},
    "waiting_timeouts": {"short": 60, "long": 230, "extended": 230, "features": 45},
    "retry_after": {"short": 5, "long": 15, "extended": 15, "features": 5},
}
NODE_DEFAULTS = {
    "backend": "vllm", "health_path": "/v1/models", "lookup_only": False,
    "allow_guarded": True, "capabilities": ["text"], "weight": 1.0,
    "min_request_tokens": 0, "guarded_short_head_start_s": 0.0,
    "tool_allowlist": [], "tool_system_note": "", "tool_max_tokens": 0,
    "disable_thinking": False, "effort_map": {}, "tokenizer_group": "",
    "interactive": False, "shared": False, "fast_lookup": False,
}
SCHEDULING = {
    "enabled": False, "interactive_cutoff": 2048, "upper_mid_start": 24577,
    "tokenize_grace_bytes": 16384, "tokenize_grace_s": 0.16,
    "slow_after_s": 30.0, "slow_retry_s": 32.0,
    "avoid_second_after_s": 38.0, "guarded_lead_s": 4.0,
}
OPTIONAL = {"budget", "short_limit", "long_limit", "extended_limit", "large_limit",
            "large_weight", "guarded_weight", "short_max_tokens", "guarded_short_max_tokens"}
SECRET = {"api_key_env", "api_key_file"}
NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,109}")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def secret(section, base, required=False):
    names = SECRET.intersection(section)
    require(len(names) <= 1, "choose one credential source")
    if not names:
        require(not required, "scheduler authentication requires api_key_file or api_key_env")
        return ""
    kind = names.pop()
    source = section.pop(kind)
    require(isinstance(source, str) and source, "empty credential source")
    try:
        key = (os.environ[source] if kind == "api_key_env" else
               (base / source).read_text(encoding="utf-8")).strip()
    except (OSError, KeyError, UnicodeError):
        raise ValueError("credential file or environment variable unavailable") from None
    require(key.isascii() and key.isprintable() and " " not in key and 1 <= len(key) <= 512,
            "invalid credential format")
    require(not required or len(key) >= 16, "scheduler key must contain at least 16 characters")
    return key


def number(x, label, minimum=0, integer=False):
    require(type(x) in ((int,) if integer else (int, float)) and math.isfinite(x)
            and x >= minimum, f"invalid value for {label}")


def cap_list(x, label):
    require(isinstance(x, list) and all(isinstance(c, str) and c in CAPABILITIES for c in x),
            f"invalid capabilities in {label}")


def parse_node(raw, base):
    required = {"name", "url", "model", "context", "limit"}
    require(isinstance(raw, dict) and raw.keys() >= required,
            "each node needs name, url, model, context and limit")
    require(not raw.keys() - required - NODE_DEFAULTS.keys() - OPTIONAL - SECRET,
            "unknown node setting")
    n = deepcopy(NODE_DEFAULTS) | raw
    n["api_key"] = secret(n, base)
    require(isinstance(n["name"], str) and NAME.fullmatch(n["name"]), "invalid node name")
    require(isinstance(n["model"], str) and n["model"].strip(), "invalid upstream model")
    require(isinstance(n["url"], str) and not any(c.isspace() for c in n["url"]), "invalid node URL")
    n["url"] = n["url"].rstrip("/")
    u = urlsplit(n["url"])
    require(u.scheme in ("http", "https") and u.hostname and not u.username and "@" not in u.netloc
            and not u.query and not u.fragment and not u.path.endswith("/v1")
            and (u.port is None or u.port > 0), "expected backend root URL without /v1 or credentials")
    require(isinstance(n["health_path"], str) and n["health_path"].startswith("/")
            and "?" not in n["health_path"], "invalid health path")
    require(n["backend"] in ("vllm", "llama_cpp", "openai"), "unknown backend")
    cap_list(n["capabilities"], "node")
    note = n["tool_system_note"]
    require(isinstance(note, str) and len(note) <= 1024 and (not note or "tools" in n["capabilities"]),
            "invalid tool_system_note")
    tools = n["tool_allowlist"]
    require(isinstance(tools, list) and all(isinstance(t, str) and t and len(t) <= 128 for t in tools)
            and (not tools or ("tools" in n["capabilities"] and n["lookup_only"]))
            and ("*" not in tools or tools == ["*"]), "invalid lookup worker tool_allowlist")
    require(n["capabilities"], "empty node capabilities")
    require(isinstance(n["tokenizer_group"], str), "invalid tokenizer group")
    for k in ("disable_thinking", "lookup_only", "allow_guarded", "interactive", "shared", "fast_lookup"):
        require(type(n[k]) is bool, f"{k} must be boolean")
    require(isinstance(n["effort_map"], dict) and all(isinstance(x, str) for x in n["effort_map"].values()),
            "invalid effort map")
    for k in ("limit", "context"):
        number(n[k], k, 1, True)
    for k in ("short_limit", "large_limit", "long_limit", "extended_limit"):
        n.setdefault(k, 0 if k == "extended_limit" else n["limit"])
        number(n[k], k, 0, True)
        require(n[k] <= n["limit"], f"{k} exceeds node limit")
    number(n["tool_max_tokens"], "tool_max_tokens", integer=True)
    require(n["tool_max_tokens"] <= n["context"] and (not n["tool_max_tokens"] or "tools" in n["capabilities"]),
            "invalid tool_max_tokens")
    n.setdefault("budget", n["limit"] * n["context"])
    for k in ("budget", "short_max_tokens", "guarded_short_max_tokens"):
        if k in n:
            number(n[k], k, 1, True)
    number(n["min_request_tokens"], "min_request_tokens", 0, True)
    require(n["min_request_tokens"] <= min(n["context"], n["budget"]), "minimum exceeds node capacity")
    for k in ("weight", "large_weight", "guarded_weight"):
        if k in n:
            number(n[k], k, 1e-9)
    number(n["guarded_short_head_start_s"], "guarded_short_head_start_s")
    if "guarded_short_max_tokens" in n:
        require(0 < n.get("short_max_tokens", 0) <= n["guarded_short_max_tokens"],
                "guarded short range requires short_max_tokens")
    return n


def scheduling(raw, cfg):
    require(isinstance(raw, dict) and raw.keys() <= SCHEDULING.keys(), "unknown scheduling setting")
    settings = SCHEDULING | raw
    require(type(settings["enabled"]) is bool, "scheduling.enabled must be boolean")
    for key, default in SCHEDULING.items():
        if key != "enabled":
            number(settings[key], key, 1 if type(default) is int else 0, type(default) is int)
    require(settings["avoid_second_after_s"] >= settings["slow_after_s"],
            "avoid_second_after_s must be at least slow_after_s")
    if not settings["enabled"]:
        return settings
    cutoff = settings["interactive_cutoff"]
    require(cutoff < cfg["split_at"], "interactive_cutoff must be below split_at")
    for n in cfg["nodes"]:
        if n["interactive"]:
            require(not n["large_limit"] and n["short_limit"] and not n["lookup_only"]
                    and "guarded_short_max_tokens" not in n and n["min_request_tokens"] <= cutoff,
                    "interactive workers need short capacity only")
            n["short_max_tokens"] = min(n.get("short_max_tokens", cutoff), cutoff)
        if n["shared"]:
            require(n["allow_guarded"] and not n["lookup_only"] and n["large_limit"]
                    and n["long_limit"] and n["short_limit"] and "guarded_short_max_tokens" not in n,
                    "shared workers need guarded short and long capacity")
            require(cutoff < settings["upper_mid_start"] <= min(
                cfg["split_at"], n.get("short_max_tokens", cfg["split_at"]), n["context"], n["budget"]),
                "upper_mid_start must fit the shared worker's medium range")
            n["min_request_tokens"] = max(n["min_request_tokens"], cutoff + 1)
            require(n["min_request_tokens"] <= settings["upper_mid_start"],
                    "shared worker minimum exceeds upper_mid_start")
        if n["fast_lookup"]:
            require(n["lookup_only"] and n["large_limit"] and n["long_limit"],
                    "fast_lookup requires a long-capable lookup_only worker")
    return settings


def load(path, *, demo=False):
    path = Path(path).resolve()
    with path.open("rb") as f:
        raw = tomllib.load(f)
    return configure(raw, path.parent, demo=demo)


def configure(raw, base, *, demo=False):
    from .policy import compile_policy
    raw = deepcopy(raw)
    require(not raw.keys() - DEFAULTS.keys() - SECRET - {"nodes", "policy", "scheduling", "affinity"},
            "unknown scheduler setting")
    key = secret(raw, base, required=not demo)
    nodes = raw.pop("nodes", [])
    require(isinstance(nodes, list) and nodes, "at least one node is required")
    policy = compile_policy(raw.pop("policy", {}))
    routing = raw.pop("scheduling", {})
    affinity = raw.pop("affinity", {})
    hints = dict(enabled=False, capacity=4096, ttl_s=900, tool_handoff_s=0, user_fallback=False,
                 prompt_fallback=False, reserve_replica=False, handoff_extra_tokens=0)
    require(isinstance(affinity, dict) and affinity.keys() <= hints.keys(), "invalid affinity settings")
    hints.update(affinity)
    for key_name in ("enabled", "user_fallback", "prompt_fallback", "reserve_replica"):
        require(type(hints[key_name]) is bool, f"invalid affinity.{key_name}")
    number(hints["handoff_extra_tokens"], "handoff_extra_tokens", integer=True)
    number(hints["capacity"], "capacity", 1, True)
    number(hints["ttl_s"], "ttl_s", 0.001)
    number(hints["tool_handoff_s"], "tool_handoff_s")
    require(hints["tool_handoff_s"] <= min(3, hints["ttl_s"]), "handoff exceeds TTL or 3 seconds")
    cfg = deepcopy(DEFAULTS)
    for k, v in raw.items():
        if isinstance(cfg[k], dict):
            require(isinstance(v, dict) and v.keys() <= cfg[k].keys(), f"invalid lanes in {k}")
            for lane, x in v.items():
                number(x, k, 0.001 if k == "waiting_timeouts" else 0, k != "waiting_timeouts")
            cfg[k].update(v)
        else:
            cfg[k] = v
    for k, default in DEFAULTS.items():
        if type(default) is int:
            number(cfg[k], k, 0 if k in ("safety_tokens", "max_waiting", "large_limit",
                                        "very_long_wait_reserve") else 1, True)
        elif type(default) is float or k.endswith("_s"):
            number(cfg[k], k, 0 if k.startswith("guarded_") else 0.001)
        elif type(default) is bool:
            require(type(cfg[k]) is bool, f"{k} must be boolean")
    require(isinstance(cfg["model"], str) and NAME.fullmatch(cfg["model"]), "invalid public model")
    try:
        address = ip_address(cfg["host"])
    except ValueError:
        raise ValueError("host must be an IP address") from None
    require(isinstance(cfg["host"], str) and (not demo or address.is_loopback), "invalid listen address")
    require(cfg["port"] <= 65535 and cfg["body_mib"] <= 128, "port or body_mib out of range")
    require(cfg["split_at"] <= cfg["extended_after"] and cfg["default_output"] < cfg["context_limit"],
            "invalid routing thresholds")
    require(cfg["very_long_wait_reserve"] <= cfg["waiting_limits"]["long"], "invalid long queue reserve")
    cap_list(cfg["feature_routes"], "feature_routes")
    cfg["nodes"] = [parse_node(n, base) for n in nodes]
    cfg["scheduling"] = scheduling(routing, cfg)
    for k in ("name", "url"):
        require(len({n[k] for n in cfg["nodes"]}) == len(nodes), f"duplicate node {k}")
    cfg.update(api_key=key, policy=policy, affinity=hints)
    return cfg
