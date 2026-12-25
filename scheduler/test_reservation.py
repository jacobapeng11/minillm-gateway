"""Checks for bounded in-process reservations and per-replica tool windows."""
import asyncio
import unittest

from .test_core import available, node, settings


class Reservations(unittest.IsolatedAsyncioTestCase):
    def pool(self, *workers, seconds=1):
        return available(settings(list(workers), scheduling={"enabled": True}, large_limit=4, very_long_wait_reserve=0,
                                  waiting_limits={"long": 0, "short": 0},
                                  affinity=dict(enabled=True, tool_handoff_s=seconds,
                                                reserve_replica=True, handoff_extra_tokens=1024)))

    async def test_scope_and_token_protection(self):
        p = self.pool(node(budget=90000, context=90000), node("beta"))
        a, b = p.nodes
        p.affinity.remember(b"key", a, True, p.dispatch, tokens=40000)
        self.assertEqual(p.affinity.status()["by_replica"], {"alpha": 1})
        self.assertEqual(p.affinity.status()["reserved_tokens"], 41024)
        async with p.acquire("long", 50000, session=b"key") as worker:
            self.assertIs(worker, b)
            self.assertIn(b"key", p.affinity.holds)
            async with p.acquire("long", 48000, allowed=[a]):
                async with p.acquire("long", 41000, session=b"key", tool_result=True) as original:
                    self.assertIs(original, a)
                    self.assertEqual(a.tokens, 89000)
        self.assertEqual(p.affinity.status()["reserved_tokens"], 0)
        self.assertEqual(p.affinity.events["handoff_matched"], 1)

    async def test_two_results_and_cancellation(self):
        p = self.pool(node())
        a = p.nodes[0]
        for key in (b"a", b"b"):
            p.affinity.remember(key, a, True, p.dispatch, tokens=42000)
        with self.assertRaises(OverflowError):
            async with p.acquire("short", 50):
                self.fail()
        with self.assertRaises(asyncio.CancelledError):
            async with p.acquire("long", 43000, session=b"a", tool_result=True):
                raise asyncio.CancelledError
        self.assertEqual(a.tokens, 0)
        self.assertEqual(len(p.affinity.holds), 1)
        async with p.acquire("long", 43000, session=b"b", tool_result=True):
            self.assertFalse(p.affinity.holds)

    async def test_expiry_and_shared_short(self):
        p = self.pool(node(shared=True, short_limit=2), seconds=0.05)
        a = p.nodes[0]
        p.affinity.remember(b"id", a, True, p.dispatch, tokens=40000)
        with self.assertRaises(OverflowError):
            async with p.acquire("short", 5000, guarded=True):
                self.fail()
        await asyncio.sleep(.10)
        self.assertEqual(p.affinity.events["handoff_expired"], 1)
        async with p.acquire("short", 5000, guarded=True):
            self.assertFalse(p.affinity.holds)

    async def test_fallback_to_compatible_worker(self):
        p = self.pool(node(), node("beta"))
        a, b = p.nodes
        p.affinity.remember(b"id", a, True, p.dispatch, tokens=40000)
        a.healthy = False
        async with p.acquire("long", 41000, session=b"id", tool_result=True) as actual:
            self.assertIs(actual, b)
            self.assertFalse(p.affinity.holds)
        self.assertEqual(p.affinity.events["handoff_fallback"], 1)

    def test_invalid_config(self):
        for bad in [dict(reserve_replica=1), dict(handoff_extra_tokens=-1), dict(handoff_extra_tokens=False)]:
            with self.assertRaises(ValueError):
                settings(affinity=bad)
        for bad in [node(tool_max_tokens=1), node(capabilities=["tools"], tool_max_tokens=131073)]:
            with self.assertRaises(ValueError):
                settings([bad])

    def test_tool_pool_sample(self):
        from pathlib import Path
        import tomllib

        data = tomllib.loads(
            Path(__file__).with_name("tool-pool.example.toml").read_text(encoding="utf8")
        )
        data.pop("api_key_file")
        p = available(settings(**data))
        self.assertTrue(p.affinity.strict)
        self.assertEqual(p.affinity.extra, 1024)
        self.assertEqual(p.affinity.handoff, 3)
        tools = [n for n in p.nodes if "tools" in n.capabilities and n.long_limit]
        added = [n for n in tools if n.tool_max_tokens]
        self.assertEqual(sum(n.long_limit for n in tools if n.supports("long", 42000, True)), 12)
        self.assertEqual(len(added), 5)
        self.assertTrue(all(n.tool_max_tokens == 49152 and n.tool_allowlist == ["lookup_record"]
                            for n in added))
