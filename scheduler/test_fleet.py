"""Role-based dispatch, bounded deferral and deployment checks."""

import argparse
import asyncio
from contextlib import AsyncExitStack
from pathlib import Path
import tempfile
import time
import unittest

from aiohttp.test_utils import TestClient, TestServer

from . import demo
from .__main__ import initialize
from .config import load
from .core import QueueUnavailable, Ticket
from .test_core import available, fleet, node, settings


def routed(nodes, **routing):
    return available(settings(nodes=nodes, scheduling={"enabled": True, **routing}))


class FleetSettingsTests(unittest.TestCase):
    def test_validation(self):
        for data in ({"unknown": True}, {"enabled": "yes"}, {"slow_retry_s": -1},
                     {"guarded_lead_s": float("nan")}, {"slow_after_s": 39},
                     {"interactive_cutoff": 32768}, {"tokenize_grace_bytes": False}):
            with self.subTest(data=data), self.assertRaises(ValueError):
                routed([node()], **data)
        for data in ({"fast_lookup": True}, {"interactive": True}, {"shared": True, "short_limit": 0},
                     {"shared": True, "lookup_only": True}, {"interactive": 1},
                     {"shared": True, "allow_guarded": False}):
            with self.subTest(data=data), self.assertRaises(ValueError):
                routed([node(**data)])
        with self.assertRaises(ValueError):
            routed([node(shared=True)], upper_mid_start=32769)
        self.assertFalse(settings()["scheduling"]["enabled"])

    def test_init_single_and_fleet(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            args = argparse.Namespace(directory=base / "single", fleet=False, replica=None,
                                      backend=None, url=None, upstream_model=None)
            initialize(args)
            self.assertFalse(load(args.directory / "scheduler.toml")["scheduling"]["enabled"])
            args.directory, args.fleet = base / "fleet", True
            args.replica = ["guarded=http://shared.invalid", "short-c=http://quick.invalid"]
            initialize(args)
            cfg = load(args.directory / "scheduler.toml")
            self.assertEqual([n["name"] for n in cfg["nodes"]], ["guarded", "short-c"])
            self.assertTrue(cfg["scheduling"]["enabled"])
            self.assertNotEqual(cfg["api_key"], (args.directory / "client.key").read_text().strip())
            gate = (args.directory / "gateway.yaml").read_text()
            self.assertEqual(gate.count("[" + cfg["model"] + "]"), 4)
            self.assertNotIn(cfg["api_key"], gate)
            with self.assertRaises(ValueError):
                initialize(args)
            args.directory = base / "incorrect"
            for bad in (["absent=http://bad.invalid"], args.replica * 2, ["short-c=http://bad.invalid/v1"]):
                args.replica = bad
                with self.assertRaises(ValueError):
                    initialize(args)
                self.assertFalse(args.directory.exists())


class FleetTests(unittest.IsolatedAsyncioTestCase):
    async def test_dedicated_queues_before_fallback(self):
        pool = available(fleet())
        pool.wait_limits["short"] = 0
        worker = next(n for n in pool.nodes if n.interactive and n.allow_guarded)
        async with AsyncExitStack() as stack:
            for _ in range(worker.limit):
                n = await stack.enter_async_context(pool.acquire("short", 2048, True))
                self.assertIs(n, worker)
            with self.assertRaises(OverflowError):
                await stack.enter_async_context(pool.acquire("short", 20, True))
            worker.healthy = False
            async with pool.acquire("short", 20, True) as other:
                self.assertTrue(other.allow_guarded and not other.interactive and not other.large_limit)
            worker.healthy = True
        async with pool.acquire("short", 2049, True) as shared:
            self.assertTrue(shared.shared)
        async with pool.acquire("short", 30000) as ordinary:
            self.assertFalse(ordinary.shared or ordinary.interactive)

    async def test_shared_boundaries_and_rename(self):
        cfg = fleet()
        for i, n in enumerate(cfg["nodes"]):
            n["name"] = f"replica-{i}"
        pool = available(cfg)
        for size, count in ((2049, 3), (24576, 3), (24577, 4), (32768, 4)):
            async with AsyncExitStack() as stack:
                assigned = [await stack.enter_async_context(pool.acquire("short", size, True))
                            for _ in range(6)]
                self.assertEqual(sum(n.shared for n in assigned), count)
                self.assertFalse(any(n.interactive or n.lookup_only for n in assigned))
                self.assertFalse(assigned[0].eligible("long", 41000, True))
                async with pool.acquire("short", 20) as tiny:
                    self.assertTrue(tiny.interactive)
        self.assertFalse(any(n.tokens for n in pool.nodes))

    async def test_waiting_exclusive_document_drains_shared_node(self):
        pool = available(fleet())
        pool.guarded_long_admission_delay_s = 0
        shared = next(n for n in pool.nodes if n.shared)

        async def exclusive():
            async with pool.acquire("long", 60000, True, lookup=False) as assigned:
                self.assertIs(assigned, shared)
                async with pool.acquire("short", 29000, True) as medium:
                    self.assertIsNot(medium, shared)

        async with pool.acquire("short", 30000, True):
            for cancel in (True, False):
                waiting = asyncio.create_task(exclusive())
                await asyncio.sleep(0)
                self.assertEqual(shared.pending_protected, 1)
                async with pool.acquire("short", 30000, True) as n:
                    self.assertIsNot(n, shared)
                if cancel:
                    waiting.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await waiting
                    self.assertTrue(shared.eligible("short", 30000, True))
        await asyncio.wait_for(waiting, 1)
        self.assertFalse(shared.pending_protected or pool.waiting or shared.tokens)
        shared.healthy = False
        with self.assertRaises(QueueUnavailable):
            await exclusive()

    async def test_guarded_lead_is_bounded_and_ages(self):
        pool = available(fleet())
        future = asyncio.get_running_loop().create_future()
        deep = Ticket("long", 100000, future, queued_at=1)
        ordinary = Ticket("long", 40000, future, True, queued_at=4)
        earlier = Ticket("long", 100000, future, queued_at=-1)
        self.assertLess(pool.priority(deep, 30), pool.priority(ordinary, 30))
        self.assertLess(pool.priority(ordinary, 35), pool.priority(deep, 35))
        self.assertLess(pool.priority(earlier, 35), pool.priority(ordinary, 35))
        self.assertLess(pool.priority(Ticket("short", 30, future), 35), pool.priority(earlier, 35))

    async def test_deep_lookup_and_exclusive_fallback(self):
        pool = available(fleet())
        async with pool.acquire("long", 100000, lookup=True) as n:
            self.assertTrue(n.fast_lookup)
        async with pool.acquire("long", 100000, True, lookup=False) as n:
            self.assertTrue(n.shared)

    async def test_deep_waiter_does_not_steal_shared_worker_after_batch(self):
        pool = routed([node("shared", shared=True), node("lookup", lookup_only=True, limit=1)])
        shared, replica = pool.nodes

        async def deep():
            async with pool.acquire("long", 100000, lookup=True) as n:
                return n

        async with pool.acquire("long", 100000, lookup=True):
            async with pool.acquire("short", 30000, True):
                task = asyncio.create_task(deep())
                await asyncio.sleep(0)
            self.assertEqual(len(pool.waiting), 1)
            self.assertFalse(shared.large_active)
            replica.healthy = False
            pool.dispatch()
            self.assertIs(await asyncio.wait_for(task, 1), shared)

    async def test_long_queue_reserves_four_and_returns_capacity(self):
        pool = available(fleet())
        pool.large_limit = 1

        async def wait_for_slot(tokens):
            async with pool.acquire("long", tokens, lookup=True):
                self.fail("waiting work should not start")

        async with pool.acquire("long", 110000):
            tasks = [asyncio.create_task(wait_for_slot(62000)) for _ in range(16)]
            await asyncio.sleep(0)
            with self.assertRaises(OverflowError):
                await wait_for_slot(62000)
            tasks.extend(asyncio.create_task(wait_for_slot(100000)) for _ in range(4))
            await asyncio.sleep(0)
            with self.assertRaises(OverflowError):
                await wait_for_slot(100000)
            self.assertEqual(len(pool.waiting), 20)
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        self.assertFalse(pool.waiting or pool.large_active)
        self.assertEqual(pool.queue_events["long"]["overflow"], 2)

    async def test_late_work_uses_fast_worker_or_wakes_up(self):
        for event in ("fast", "timer", "cancel", "health", "timeout"):
            with self.subTest(event=event):
                pool = routed([node("quick", fast_lookup=True, lookup_only=True, limit=1),
                               node("slow", lookup_only=True, limit=1)],
                              slow_after_s=0, slow_retry_s=.12)
                fast, slow = pool.nodes
                fast.tokens = fast.budget
                if event == "timeout":
                    pool.wait_timeouts["long"] = .03

                async def document():
                    async with pool.acquire("long", 60000, lookup=True) as assigned:
                        return assigned

                task = asyncio.create_task(document())
                await asyncio.sleep(.01)
                ticket = pool.waiting[0]
                handle = ticket.timer
                self.assertIsNotNone(handle)
                pool.dispatch()
                self.assertIs(ticket.timer, handle)
                if event == "fast":
                    fast.tokens = 0
                    pool.dispatch()
                    self.assertIs(await task, fast)
                elif event in ("cancel", "timeout"):
                    if event == "cancel":
                        task.cancel()
                    with self.assertRaises(asyncio.CancelledError if event == "cancel" else TimeoutError):
                        await task
                else:
                    if event == "health":
                        fast.healthy = False
                        pool.dispatch()
                    self.assertIs(await asyncio.wait_for(task, 1), slow)
                self.assertFalse(pool.waiting or slow.tokens or ticket.timer)
                if event != "timer":
                    self.assertTrue(handle.cancelled())

    async def test_second_prefill_only_yields_to_compatible_fast_worker(self):
        pool = routed([node("shared", shared=True, limit=2), node("fast", lookup_only=True,
                                                                 fast_lookup=True, limit=1)])
        shared, fast = pool.nodes
        async with pool.acquire("long", 41000, True, lookup=False):
            fast.tokens = fast.budget
            now = time.monotonic()
            t = Ticket("long", 41000, asyncio.get_running_loop().create_future(),
                       queued_at=now-37, allowed=frozenset(pool.nodes))
            self.assertEqual(pool.candidates(t, now), [shared])
            self.assertFalse(pool.candidates(t, now+2))
            t.cancel_timer()
            t.allowed = frozenset([shared])
            self.assertEqual(pool.candidates(t, now+2), [shared])

    async def test_end_to_end_demo(self):
        app = await demo.application(8000, fleet=True)
        async with TestClient(TestServer(app)) as client:
            state = await (await client.get("/status")).json()
            self.assertEqual(len(state["replicas"]), 14)
            self.assertEqual(state["queues"]["long"]["waiting_limit"], 20)
            self.assertEqual(state["long_bands"]["long_mid"]["waiting_limit"], 16)
            self.assertNotIn(".invalid", str(state))
            alias = (await (await client.get("/v1/models")).json())["data"][0]["id"]
            for message, name in (("Hi", "short-a"), ("人资" + "x"*30000, "guarded"),
                                  ("法务" + "x"*100000, "dual-mix")):
                data = {"model": alias, "stream": True, "max_tokens": 16,
                        "messages": [{"role": "user", "content": message}]}
                r = await client.post("/v1/chat/completions", json=data)
                self.assertEqual(r.status, 200)
                self.assertEqual(r.headers["X-Scheduler-Node"], name)
                self.assertIn("data: [DONE]", await r.text())

    async def test_mixed_demo_streams(self):
        app = await demo.application(8000, fleet=True)
        async with TestClient(TestServer(app)) as client:
            alias = (await (await client.get("/v1/models")).json())["data"][0]["id"]

            async def ask(text):
                data = {"model": alias, "stream": True, "max_tokens": 48,
                        "messages": [{"role": "user", "content": text}]}
                async with client.post("/v1/chat/completions", json=data) as r:
                    self.assertEqual(r.status, 200)
                    stream = await r.text()
                    self.assertIn(alias, stream)
                    self.assertTrue(stream.rstrip().endswith("data: [DONE]"))
                    return r.headers["X-Scheduler-Node"]

            mix = [("Hi", 9), ("人资" + "h" * 30000, 6),
                   ("财务" + "f" * 62000 + "找到最终核验码", 18), ("法务" + "l" * 103000, 12)]
            async with asyncio.timeout(30):
                names = await asyncio.gather(*(ask(text) for text, n in mix for _ in range(n)))
            self.assertEqual(len(names), 45)
            self.assertLessEqual(set(names[:9]), {"short-a", "short-c"})
            self.assertLessEqual(set(names[9:15]), {"guarded", "short-b", "short-d", "short-e"})
            self.assertTrue(set(names[15:]).isdisjoint({"short-a", "short-c"}))
            state = await (await client.get("/status")).json()
            self.assertFalse(state["waiting"] or state["overloads"] or sum(state["active"].values()))
            self.assertTrue(all(n["tokens"] == 0 for n in state["replicas"]))
