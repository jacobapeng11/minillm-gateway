"""Session hints must not override eligibility, health or KV limits."""
import asyncio
import unittest
from unittest.mock import patch

from .affinity import Affinity
from .policy import inspect_payload, thinking_options, tool_exception
from .test_core import available, node, settings


class HintTests(unittest.TestCase):
    def test_bounded_hints(self):
        a = Affinity(dict(enabled=True, capacity=2, ttl_s=1, user_fallback=True, prompt_fallback=True))
        body = {"user": "caller", "messages": [{"role": "user", "content": "x" * 64}]}
        key = a.key({"X-Session-ID": "caller"}, body)
        user = a.key({}, body)
        del body["user"]
        prefix = a.key({}, body)
        self.assertEqual(len({key, user, prefix}), 3)
        self.assertIsNone(a.key({"X-Session-ID": "z" * 257}, body))
        self.assertIsNone(Affinity({}).key({"X-Session-ID": "caller"}, body))
        with patch("scheduler.affinity.time.monotonic", return_value=2) as clock:
            for k in (key, user, prefix):
                a.remember(k, "replica", False, None)
            self.assertIsNone(a.lookup(key))
            self.assertEqual(a.lookup(user), "replica")
            self.assertNotIn("caller", str(a.status()))
            clock.return_value = 4
            self.assertIsNone(a.lookup(user))
            self.assertEqual(a.status()["sessions"], 0)

    def test_validation(self):
        for options in (dict(tool_handoff_s=4), dict(ttl_s=1, tool_handoff_s=2),
                        dict(enabled=1), dict(capacity=0), dict(unknown=True)):
            with self.assertRaises(ValueError):
                settings(affinity=options)
        with self.assertRaises(ValueError):
            settings([node(tool_allowlist=["*"])])
        with self.assertRaises(ValueError):
            thinking_options({"enable_thinking": False, "reasoning_effort": "high"}, True)

    def test_optional_system_note_is_private_to_candidate(self):
        from .server import prepare
        worker = available(settings([node(capabilities=["tools"], tool_system_note="format")])).nodes[0]
        body = dict(messages=[dict(role="system", content="old")], tools=[{}])
        self.assertEqual(prepare(worker, body)["messages"][0]["content"], "old\nformat")
        self.assertEqual(body["messages"][0]["content"], "old")
        self.assertEqual(prepare(worker, dict(body, tools=[]))["messages"], body["messages"])
        body["messages"] = [dict(role="user", content="q")]
        self.assertEqual(prepare(worker, body)["messages"][0]["role"], "system")
        self.assertEqual(len(body["messages"]), 1)
        with self.assertRaises(ValueError):
            settings([node(tool_system_note="format")])

    def test_explicit_tools_only(self):
        worker = available(settings([node(lookup_only=True, capabilities=["tools"],
                                          tool_allowlist=["read"])])).nodes[0]
        body = dict(tools=[{"type": "function", "function": {"name": "read"}}], messages=[])
        thinking_options(body, True)
        self.assertTrue(tool_exception(worker, body, inspect_payload(body)[0]))
        body["tools"].append({"type": "function", "function": {"name": "write"}})
        self.assertFalse(tool_exception(worker, body, {"tools"}))
        worker.tool_allowlist = ["*"]
        self.assertFalse(tool_exception(worker, body, {"tools", "thinking"}))
        self.assertFalse(tool_exception(worker, body, {"tools", "vision"}))
        self.assertTrue(tool_exception(worker, body, {"tools"}))
        body["tools"] = [{"type": "search"}]
        self.assertFalse(tool_exception(worker, body, {"tools"}))


class DispatchTests(unittest.IsolatedAsyncioTestCase):
    async def test_same_and_fallback(self):
        p = available(settings([node(), node("beta", limit=1)], affinity=dict(enabled=True)))
        a, b = p.nodes
        k = b"other"
        p.affinity.remember(k, b, False, p.dispatch)
        async with p.acquire("long", 41000, session=k) as one:
            self.assertIs(one, b)
            async with p.acquire("long", 41000, session=k) as two:
                self.assertIs(two, a)
        async with p.acquire("long", 41000, allowed=[a], session=k) as other:
            self.assertIs(other, a)
        b.healthy = False
        async with p.acquire("long", 41000, session=k) as other:
            self.assertIs(other, a)
        self.assertEqual(p.affinity.events["fallback"], 3)

    async def test_handoff_and_expiry(self):
        p = available(settings([node(limit=1)], affinity=dict(enabled=True, tool_handoff_s=0.2)))
        a = p.nodes[0]
        k = b"hint"
        async def different():
            async with p.acquire("long", 41000, session=b"new"):
                return True
        p.affinity.remember(k, a, True, p.dispatch)
        other = asyncio.create_task(different())
        await asyncio.sleep(0)
        self.assertFalse(other.done())
        async with p.acquire("long", 41000, session=k):
            self.assertFalse(other.done())
            self.assertFalse(p.affinity.holds)
        self.assertTrue(await asyncio.wait_for(other, 2))
        p.affinity.remember(k, a, True, p.dispatch)
        self.assertTrue(await asyncio.wait_for(different(), 2))
        self.assertEqual(p.affinity.events["handoff_matched"], 1)
        self.assertFalse(p.affinity.holds)
