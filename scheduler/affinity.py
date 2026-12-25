"""Process-local, bounded routing hints. KV state always stays with the inference engine."""
import asyncio
from collections import Counter, OrderedDict
import hashlib
import secrets
import time


class Affinity:
    def __init__(self, options):
        self.enabled = options.get("enabled", False)
        self.capacity = options.get("capacity", 4096)
        self.lifetime = options.get("ttl_s", 900)
        self.handoff = options.get("tool_handoff_s", 0)
        self.fallback = options.get("user_fallback", False)
        self.prompt_fallback = options.get("prompt_fallback", False)
        self.secret = secrets.token_bytes(32)
        self.bindings = OrderedDict()
        self.holds = {}
        self.events = Counter()

    def key(self, headers, payload):
        if not self.enabled:
            return None
        value = headers.get("X-Session-ID")
        source = b"session:"
        if value is None and self.fallback:
            value = payload.get("user")
            source = b"user:"
        if value is None and self.prompt_fallback:
            # An optional routing hint for older clients. Never use as identity.
            first = next((m.get("content") for m in payload["messages"] if m.get("role") == "user"), None)
            if isinstance(first, str) and len(first.strip()) >= 32:
                return hashlib.blake2b(b"prefix:" + first[:4096].encode(), key=self.secret, digest_size=16).digest()
        if not isinstance(value, str) or not value.strip() or len(value.encode()) > 256:
            return None
        return hashlib.blake2b(source + value.encode(), key=self.secret, digest_size=16).digest()

    def prune(self):
        now = time.monotonic()
        while self.bindings and next(iter(self.bindings.values()))[1] <= now:
            self.bindings.popitem(last=False)

    def lookup(self, key):
        if key is None:
            return None
        self.prune()
        node = self.bindings.get(key, (None,))[0]
        self.events["known" if node else "new"] += 1
        return node

    def remember(self, key, node, tool_call, dispatch):
        if key is None:
            return
        self.prune()
        self.bindings[key] = (node, time.monotonic() + self.lifetime)
        self.bindings.move_to_end(key)
        while len(self.bindings) > self.capacity:
            self.bindings.popitem(last=False)
        self.consume(key)
        if tool_call and self.handoff and len(self.holds) < self.capacity:
            # Give the tool result a bounded chance to reuse its slot. No GPU
            # resources are allocated here. Expiry wakes the existing queue.
            loop = asyncio.get_running_loop()
            def release():
                self.holds.pop(key, None)
                dispatch()
            self.holds[key] = (node, loop.call_later(self.handoff, release))
            self.events["handoff_started"] += 1

    def consume(self, key):
        hold = self.holds.pop(key, None)
        if hold:
            hold[1].cancel()

    def available(self, key, node, lane):
        if not self.holds or lane not in ("long", "extended"):
            return True
        others = sum(n is node and k != key for k, (n, _) in self.holds.items())
        return not others or node.large_active + others < node.large_limit

    def status(self):
        self.prune()
        return dict(enabled=self.enabled, sessions=len(self.bindings),
                    pending_handoffs=len(self.holds), events=dict(self.events))
