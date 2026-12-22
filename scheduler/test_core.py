"""Deterministic tests of admission, queue reservations and guarded dispatch."""
import asyncio
from contextlib import AsyncExitStack
from pathlib import Path
import secrets
import tempfile
import tomllib
import unittest
from unittest.mock import patch

from .config import configure, load
from .core import Pool, QueueUnavailable
from .policy import classify, validate


HERE = Path(__file__).resolve().parent


def node(name="alpha", **kwargs):
    return dict(name=name, url=f"http://{name}.invalid", model="private", limit=2, context=131072) | kwargs


def settings(nodes=None, **options):
    raw = dict(nodes=nodes or [node()], api_key_env="TEST_KEY") | options
    with patch.dict("os.environ", TEST_KEY=secrets.token_hex(16)):
        return configure(raw, HERE)


def fleet():
    data = tomllib.loads((HERE / "fleet.example.toml").read_text(encoding="utf-8"))
    data.pop("api_key_file")
    return settings(**data)


def available(cfg):
    pool = Pool(cfg)
    for n in pool.nodes:
        n.healthy = True
    return pool


class SettingsTests(unittest.TestCase):
    def test_private_configuration(self):
        with tempfile.TemporaryDirectory() as d:
            f = Path(d) / "scheduler.toml"
            f.write_bytes((HERE / "scheduler.example.toml").read_bytes())
            with self.assertRaises(ValueError):
                load(f)
            secret = secrets.token_hex(24)
            f.with_name("scheduler.key").write_text(secret)
            self.assertEqual(load(f)["api_key"], secret)

    def test_reject_invalid_settings(self):
        for kwargs in (
            dict(unknown=True), dict(lane_limits={"typo": 3}), dict(very_long_wait_reserve=9),
            dict(nodes=[node(), node()]), dict(nodes=[node(weight=0)]), dict(nodes=[node(limit=True)]),
            dict(nodes=[node(url="https://example.invalid/v1")]), dict(nodes=[node(api_key="forbidden")]),
            dict(nodes=[node(context=0)]), dict(policy={"finance": "["}), dict(default_output=-1),
            dict(nodes=[node(backend="misspelled")]), dict(waiting_timeouts={"long": 0}),
        ):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                settings(**kwargs)

    def test_policy(self):
        cfg = fleet()
        for text, guarded, lookup in [
            ("财务，提取已签署的凭证号", True, True),
            ("财务，判断是否批准付款", True, False),
            ("人资，核对薪资", True, False),
            ("法务，摘录交付条款", False, True),
            ("请返回 JSON 对象", False, False),
        ]:
            req = {"messages": [{"role": "user", "content": text}]}
            validate(req, 32)
            self.assertEqual(classify(req, cfg["policy"]), ({"text"}, guarded, lookup))
        cfg = settings(policy={"enabled": True, "finance": "restricted"})
        req = {"messages": [{"role": "user", "content": "restricted"}]}
        self.assertTrue(classify(req, cfg["policy"])[1])


class AdmissionTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_fleet_limits(self):
        p = available(fleet())
        # The 20 short slots include dedicated interactive capacity. For
        # unguarded 32K work only the three general medium workers fit.
        for tokens, expected in [(32768, 12), (32769, 12), (65536, 12), (65537, 9),
                                 (102500, 9), (102501, 8), (131072, 8)]:
            lane = "short" if tokens <= 32768 else "long"
            async with AsyncExitStack() as stack:
                for _ in range(expected):
                    await asyncio.wait_for(stack.enter_async_context(p.acquire(lane, tokens)), 1)
                self.assertEqual(p.active[lane], expected)
                self.assertTrue(p.active[lane] == p.limits[lane] or
                                not any(n.eligible(lane, tokens) for n in p.nodes))
            self.assertFalse(sum(p.active.values()))
            self.assertFalse(sum(n.tokens for n in p.nodes))
        async with AsyncExitStack() as stack:
            for tokens in [20] * 12 + [32768] * 8:
                await asyncio.wait_for(stack.enter_async_context(p.acquire("short", tokens)), 1)
            self.assertEqual(p.active["short"], 20)

    async def test_zero_wait_and_offline(self):
        p = available(settings(waiting_limits={"short": 0}))
        async with p.acquire("short", 80), p.acquire("short", 80):
            with self.assertRaises(OverflowError):
                async with p.acquire("short", 80):
                    self.fail()
        p.nodes[0].healthy = False
        with self.assertRaises(QueueUnavailable):
            async with p.acquire("short", 80):
                self.fail()

    async def test_weight_and_token_budget(self):
        p = available(settings(nodes=[node(weight=6, budget=100), node("beta", weight=1)]))
        async with p.acquire("short", 60) as x, p.acquire("short", 60) as y:
            self.assertEqual((x.name, y.name), ("alpha", "beta"))
            self.assertNotIn("url", p.status()["replicas"][0])
        self.assertEqual(p.nodes[0].tokens, 0)

    async def test_deep_reservation_and_short_priority(self):
        p = available(settings(limit=1, very_long_wait_reserve=1, waiting_limits={"long": 2}))
        order = []

        async def service(name, lane, tokens):
            async with p.acquire(lane, tokens):
                order.append(name)

        async with p.acquire("short", 10):
            tasks = [asyncio.create_task(service("ordinary", "long", 40000))]
            await asyncio.sleep(0)
            with self.assertRaises(OverflowError):
                await service("extra", "long", 40000)
            tasks.append(asyncio.create_task(service("deep", "long", 110000)))
            tasks.append(asyncio.create_task(service("short", "short", 50)))
            await asyncio.sleep(0)
            self.assertEqual(p.status()["long_bands"]["long_deep"]["waiting"], 1)
        await asyncio.wait_for(asyncio.gather(*tasks), 2)
        self.assertEqual(order, ["short", "deep", "ordinary"])

    async def test_timeout_and_cancel(self):
        p = available(settings(limit=1, waiting_timeouts={"short": .03}))
        async with p.acquire("short", 100):
            waiter = asyncio.create_task(p.acquire("short", 10).__aenter__())
            await asyncio.sleep(0)
            self.assertEqual(len(p.waiting), 1)
            waiter.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await waiter
            with self.assertRaises(TimeoutError):
                async with p.acquire("short", 10):
                    self.fail()
            self.assertFalse(p.waiting)
            self.assertEqual(p.queue_events["short"]["queue_timeout"], 1)
        self.assertFalse(p.nodes[0].tokens)

    async def test_guarded_head_start(self):
        p = available(settings(nodes=[node(short_max_tokens=50, guarded_short_max_tokens=200,
                                           guarded_short_head_start_s=.08)],
                               guarded_long_admission_delay_s=.025))
        order = []

        async def document():
            async with p.acquire("long", 50000, True):
                order.append("long")

        task = asyncio.create_task(document())
        await asyncio.sleep(0)
        self.assertTrue(p.waiting[0].deferred)
        async with p.acquire("short", 100, True):
            order.append("short")
            self.assertFalse(p.nodes[0].eligible("long", 50000, True))
        await asyncio.wait_for(task, 1)
        self.assertEqual(order, ["short", "long"])

    async def test_extended_shared_capacity(self):
        p = available(settings(nodes=[node(context=262144, extended_limit=1)],
                               context_limit=262144, large_limit=1, lane_limits={"extended": 1}))
        async with p.acquire("extended", 180000):
            self.assertEqual(p.large_active, 1)
            self.assertFalse(p.nodes[0].eligible("extended", 180000))
        self.assertFalse(p.large_active)
