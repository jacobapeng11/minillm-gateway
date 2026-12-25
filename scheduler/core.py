"""Single-event-loop admission control for heterogeneous inference replicas."""

import asyncio
from collections import Counter, deque
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
import time

from .affinity import Affinity

LONG = ("long", "extended")


@dataclass(eq=False)
class Node:
    name: str
    url: str
    model: str
    context: int
    limit: int
    budget: int
    long_limit: int
    extended_limit: int
    weight: float = 1.0
    large_limit: int = 1
    large_weight: float | None = None
    min_request_tokens: int = 0
    allow_guarded: bool = True
    short_max_tokens: int | None = None
    short_limit: int | None = None
    guarded_short_max_tokens: int | None = None
    guarded_short_head_start_s: float = 0.0
    # Capabilities and eligibility are explicit; hostnames play no role.
    backend: str = "vllm"
    tokenizer_group: str = ""
    capabilities: tuple[str, ...] = ("text",)
    lookup_only: bool = False
    tool_allowlist: list = field(default_factory=list)
    tool_system_note: str = ""
    tool_max_tokens: int = 0
    interactive: bool = False
    shared: bool = False
    fast_lookup: bool = False
    upper_mid_start: int = 0
    pending_protected: int = 0
    guarded_weight: float | None = None
    effort_map: dict = field(default_factory=dict)
    disable_thinking: bool = False
    api_key: str = field(default="", repr=False)
    health_path: str = "/health"
    healthy: bool = False
    active: Counter = field(default_factory=Counter)
    admitted: Counter = field(default_factory=Counter)
    tokens: int = 0
    peak: int = 0
    large_active: int = 0
    large_peak: int = 0
    large_admitted: int = 0
    guarded_short_active: int = 0
    guarded_short_head_start_until: float = 0.0

    def headers(self):
        return {"Authorization": "Bearer " + self.api_key} if self.api_key else {}

    def supports(self, lane, tokens, guarded=False):
        lane_limit = {"long": self.long_limit, "extended": self.extended_limit,
                      "short": self.short_limit}.get(lane)
        if lane_limit is None:
            lane_limit = self.limit
        short_max = self.guarded_short_max_tokens if guarded and self.guarded_short_max_tokens else self.short_max_tokens
        return (self.healthy and self.min_request_tokens <= tokens <= min(self.context, self.budget) and lane_limit > 0
                and (not guarded or self.allow_guarded)
                and (lane != "short" or not self.shared or guarded)
                and (lane != "short" or short_max is None or tokens <= short_max)
                and (lane not in LONG or self.large_limit > 0))

    def uses_guarded_short_slot(self, lane, tokens):
        return (lane == "short" and self.guarded_short_max_tokens is not None
                and self.short_max_tokens is not None and tokens > self.short_max_tokens)

    def eligible(self, lane, tokens, guarded=False):
        if not self.supports(lane, tokens, guarded):
            return False
        if self.shared:
            if lane in LONG and self.active["short"]:
                return False
            if lane == "short":
                if self.large_active or self.pending_protected:
                    return False
                if self.active["short"] >= self.short_limit - 1 and tokens < self.upper_mid_start:
                    return False
        if sum(self.active.values()) >= self.limit or self.tokens + tokens > self.budget:
            return False
        if lane == "short" and self.short_limit is not None and self.active[lane] >= self.short_limit:
            return False
        if self.uses_guarded_short_slot(lane, tokens) and (self.guarded_short_active or self.large_active >= self.large_limit):
            return False
        if lane in LONG and time.monotonic() < self.guarded_short_head_start_until:
            return False
        if lane in LONG and self.large_active >= self.large_limit:
            return False
        if lane == "extended":
            return self.active[lane] < self.extended_limit
        if lane == "long":
            return self.active[lane] < self.long_limit
        return True


@dataclass(eq=False)
class Ticket:
    lane: str
    tokens: int
    ready: asyncio.Future
    guarded: bool = False
    queued_at: float = field(default_factory=time.monotonic)
    deferred: bool = False
    allowed: frozenset = field(default_factory=frozenset)
    prefer_lookup: bool = False
    claim: bytes | None = None
    preferred: Node | None = None
    revisit_at: float | None = None
    timer: asyncio.TimerHandle | None = None

    def cancel_timer(self):
        if self.timer is not None:
            self.timer.cancel()
            self.timer = None


class QueueUnavailable(Exception):
    pass


class Pool:
    def __init__(self, settings):
        self.nodes = [Node(**item) for item in settings["nodes"]]
        self.affinity = Affinity(settings.get("affinity", {}))
        self.scheduling = settings.get("scheduling", {"enabled": False})
        self.tuned = self.scheduling["enabled"]
        for n in self.nodes:
            if not self.tuned:
                n.interactive = n.shared = n.fast_lookup = False
            elif n.shared:
                n.upper_mid_start = self.scheduling["upper_mid_start"]
        self.limit = settings["limit"]
        self.limits = settings["lane_limits"]
        self.context_limit = settings["context_limit"]
        self.large_limit = settings.get("large_limit", 1)
        self.split_at = settings["split_at"]
        self.max_waiting = settings["max_waiting"]
        self.wait_limits = settings.get("waiting_limits", {})
        self.wait_timeouts = settings.get("waiting_timeouts", {})
        self.very_long_min_tokens = settings["very_long_min_tokens"]
        self.very_long_wait_reserve = settings.get("very_long_wait_reserve", 0)
        if not 0 <= self.very_long_wait_reserve <= self.wait_limits.get("long", 128):
            raise ValueError("The very long reservation must fit in the long waiting queue")
        self.prioritize_short = settings.get("prioritize_short", False)
        self.guarded_long_admission_delay_s = settings.get("guarded_long_admission_delay_s", 0.0)
        self.waiting = deque()
        self.active = Counter()
        self.peak_lanes = Counter()
        self.large_active = 0
        self.large_peak = 0
        self.peak = 0
        self.rejected = 0
        self.monitor_epoch = time.time_ns()
        self.queue_events = {lane: Counter() for lane in self.limits}
        self.long_events = {band: Counter() for band in ("long_mid", "long_deep")}
        self.long_active = Counter()

    def priority(self, ticket, now):
        if ticket.claim is not None and ticket.claim in self.affinity.holds and ticket.lane in LONG:
            return (0, float("inf"))
        if self.prioritize_short and ticket.lane == "short":
            return (0, ticket.tokens)
        deep = self.very_long(ticket.lane, ticket.tokens)
        if self.tuned and ticket.lane in LONG and (ticket.guarded or deep):
            # An older deep document retains its place beyond the bounded lead.
            aged = now - ticket.queued_at > self.scheduling["slow_after_s"]
            lead = self.scheduling["guarded_lead_s"] if aged and not deep else 0
            return (1, ticket.queued_at - lead)
        if self.very_long_wait_reserve and deep:
            return (1, 0)
        return (2, 0)

    def candidates(self, ticket, now):
        """Filter within the caller's capability and tokenization boundary."""
        lane, tokens, guarded = ticket.lane, ticket.tokens, ticket.guarded
        eligible = [n for n in self.nodes if n in ticket.allowed and n.eligible(lane, tokens, guarded)
                    and self.affinity.available(ticket.claim, n, lane, tokens)]
        if not self.tuned or not eligible:
            return eligible
        if lane == "short":
            if tokens <= self.scheduling["interactive_cutoff"] and any(n.interactive for n in self.nodes):
                # Saturated dedicated replicas queue. Only an outage or capability
                # mismatch permits fallback to another short-only replica.
                if any(n.interactive and n.supports(lane, tokens, guarded) for n in ticket.allowed):
                    return [n for n in eligible if n.interactive]
                return [n for n in eligible if not n.large_limit]
            return [n for n in eligible if not n.large_active]
        if lane not in LONG:
            return eligible
        if ticket.prefer_lookup and any(n.lookup_only and n.supports(lane, tokens, guarded)
                                        for n in ticket.allowed):
            # Don't grab the shared worker when its medium batch drains.
            # Relax the preference only if all matching lookup workers go down.
            eligible = [n for n in eligible if n.lookup_only]
            if not eligible:
                return []
        age = now - ticket.queued_at
        if age <= self.scheduling["slow_after_s"]:
            return eligible
        avoid_second = age > self.scheduling["avoid_second_after_s"]
        preferred = [n for n in eligible if n.fast_lookup or
                     (not n.lookup_only and not (avoid_second and n.large_active))]
        if preferred:
            return preferred
        # Never wait for an incompatible or offline worker. The deadline is
        # fixed on the first deferral, even across repeated health probes.
        delay = self.scheduling["slow_retry_s"]
        if delay and any(n.fast_lookup and n.supports(lane, tokens, guarded) for n in ticket.allowed):
            if ticket.revisit_at is None:
                ticket.revisit_at = now + delay
                ticket.timer = asyncio.get_running_loop().call_later(delay, self.finish_grace, ticket)
            if now < ticket.revisit_at:
                return []
        return eligible

    def dispatch(self):
        now = time.monotonic()
        for ticket in sorted(self.waiting, key=lambda t: self.priority(t, now)):
            if sum(self.active.values()) >= self.limit:
                return
            lane, tokens = ticket.lane, ticket.tokens
            if ticket.deferred:
                continue
            if self.active[lane] >= self.limits[lane]:
                continue
            large = lane in LONG
            if large and self.large_active >= self.large_limit:
                continue
            peers = self.candidates(ticket, now)
            if not peers:
                continue
            def load(entry):
                weight = (entry.large_weight or entry.weight) if large else entry.weight
                if ticket.guarded and entry.guarded_weight is not None:
                    weight = entry.guarded_weight
                return ((sum(entry.active.values()) + 1) / weight, (entry.tokens + tokens) / entry.budget)

            node = ticket.preferred if ticket.preferred in peers else min(peers, key=load)
            if ticket.preferred:
                matched = node is ticket.preferred
                self.affinity.events["same_replica" if matched else "fallback"] += 1
                if matched and ticket.claim in self.affinity.holds:
                    self.affinity.events["handoff_matched"] += 1
                elif not matched and ticket.claim in self.affinity.holds:
                    self.affinity.events["handoff_fallback"] += 1
            self.affinity.consume(ticket.claim)
            ticket.cancel_timer()
            self.waiting.remove(ticket)
            self.active[lane] += 1
            if band := self.long_band(lane, tokens):
                self.long_active[band] += 1
            if large:
                self.large_active += 1
                self.large_peak = max(self.large_peak, self.large_active)
                node.large_active += 1
                node.large_peak = max(node.large_peak, node.large_active)
                node.large_admitted += 1
            node.active[lane] += 1
            if node.uses_guarded_short_slot(lane, tokens):
                node.guarded_short_active += 1
                if node.guarded_short_head_start_s and not node.large_active:
                    node.guarded_short_head_start_until = time.monotonic() + node.guarded_short_head_start_s
                    asyncio.get_running_loop().call_later(
                        node.guarded_short_head_start_s, self.end_short_head_start,
                        node, node.guarded_short_head_start_until,
                    )
            node.admitted[lane] += 1
            node.tokens += tokens
            node.peak = max(node.peak, sum(node.active.values()))
            self.peak_lanes[lane] = max(self.peak_lanes[lane], self.active[lane])
            self.peak = max(self.peak, sum(self.active.values()))
            ticket.ready.set_result(node)

    def end_short_head_start(self, node, deadline):
        if node.guarded_short_head_start_until == deadline:
            node.guarded_short_head_start_until = 0.0
            self.dispatch()

    def resume_ticket(self, ticket):
        ticket.timer = None
        ticket.deferred = False
        self.dispatch()

    def finish_grace(self, ticket):
        ticket.timer = None
        ticket.revisit_at = 0.0
        self.dispatch()

    def very_long(self, lane, tokens):
        return lane == "long" and tokens >= self.very_long_min_tokens

    def long_band(self, lane, tokens):
        if lane == "long" and self.very_long_wait_reserve:
            return "long_deep" if self.very_long(lane, tokens) else "long_mid"
        return None

    def record_event(self, lane, tokens, event):
        self.queue_events[lane][event] += 1
        if band := self.long_band(lane, tokens):
            self.long_events[band][event] += 1

    @asynccontextmanager
    async def acquire(self, lane, tokens, guarded=False, allowed=None, *, lookup=None, session=None, tool_result=False):
        """Hold slots and KV budget until the response closes, including streaming."""
        allowed = frozenset(self.nodes if allowed is None else allowed)
        if lookup is None:
            lookup = not guarded
        if not lookup and self.tuned:
            allowed = frozenset(n for n in allowed if not n.lookup_only)
        capable = [n for n in self.nodes if n in allowed and n.supports(lane, tokens, guarded)]
        if not self.limits[lane] or (lane in LONG and not self.large_limit) or not capable:
            self.rejected += 1
            self.record_event(lane, tokens, "unavailable")
            raise QueueUnavailable

        preferred = self.affinity.lookup(session)
        claim = session if tool_result or not self.affinity.strict else None
        delay = 0.0
        fast = [n for n in capable if n.guarded_short_head_start_s or n.shared]
        if (guarded and lane == "long" and not self.very_long(lane, tokens)
                and claim not in self.affinity.holds
                and any(not n.large_active and not n.guarded_short_active for n in fast)):
            delay = self.guarded_long_admission_delay_s
        if delay:
            # Once enough documents are waiting for the head start, dispatch overflow
            # to eligible lookup replicas rather than stalling their idle accelerators.
            deferred = sum(t.lane == lane and t.guarded and t.deferred for t in self.waiting)
            free = [n for n in capable if n.lookup_only and n.eligible(lane, tokens, guarded)]
            if free and deferred >= sum(min(n.long_limit, n.large_limit) for n in fast):
                delay = 0.0
                allowed = frozenset(free)

        # Charge waiting capacity only if the request cannot be started now. This
        # also makes waiting_limit=0 a useful immediate-service-only policy.
        loop = asyncio.get_running_loop()
        ticket = Ticket(lane, tokens, loop.create_future(), guarded, allowed=allowed,
                        claim=claim, preferred=preferred)
        if self.tuned and lookup and self.very_long(lane, tokens):
            ticket.prefer_lookup = (
                any(n.shared and n.active["short"] for n in self.nodes)
                or any(n.lookup_only and n.eligible(lane, tokens, guarded) for n in capable)
            )
        waiters = [t for t in self.waiting if t.lane == lane]
        maximum = self.wait_limits[lane]
        full = len(self.waiting) >= self.max_waiting or len(waiters) >= maximum
        if lane == "long" and not self.very_long(lane, tokens):
            regular = sum(not self.very_long(lane, t.tokens) for t in waiters)
            full = full or regular >= maximum - self.very_long_wait_reserve
        if full and (delay or sum(self.active.values()) >= self.limit
                     or self.active[lane] >= self.limits[lane]
                     or (lane in LONG and self.large_active >= self.large_limit)
                     or not self.candidates(ticket, ticket.queued_at)):
            self.rejected += 1
            self.record_event(lane, tokens, "overflow")
            raise OverflowError
        # Only drain shared workers that may actually serve this document.
        drain = [n for n in capable if n.shared and lane in LONG and not lookup]
        for n in drain:
            n.pending_protected += 1
        if delay:
            ticket.deferred = True
            ticket.timer = loop.call_later(delay, self.resume_ticket, ticket)
        self.waiting.append(ticket)
        try:
            self.dispatch()
            try:
                node = await asyncio.wait_for(asyncio.shield(ticket.ready), self.wait_timeouts.get(lane, 180))
            except TimeoutError:
                self.record_event(lane, tokens, "queue_timeout")
                raise
            yield node
        finally:
            ticket.cancel_timer()
            for n in drain:
                n.pending_protected -= 1
            if ticket.ready.done():
                node = ticket.ready.result()
                self.active[lane] -= 1
                if band := self.long_band(lane, tokens):
                    self.long_active[band] -= 1
                if lane in LONG:
                    self.large_active -= 1
                    node.large_active -= 1
                node.active[lane] -= 1
                if node.uses_guarded_short_slot(lane, tokens):
                    node.guarded_short_active -= 1
                    node.guarded_short_head_start_until = 0.0
                node.tokens -= tokens
            else:
                self.waiting.remove(ticket)
                ticket.ready.cancel()
            self.dispatch()

    def status(self):
        now = time.monotonic()
        queues = {}
        for lane, limit in self.limits.items():
            if limit < 1:
                continue
            waiting = [ticket.queued_at for ticket in self.waiting if ticket.lane == lane]
            queues[lane] = {"active": self.active[lane], "active_limit": limit, "waiting": len(waiting),
                            "waiting_limit": self.wait_limits.get(lane, 128),
                            "oldest_wait_s": round(now - min(waiting), 2) if waiting else 0,
                            "wait_timeout_s": self.wait_timeouts.get(lane, 180), "events": dict(self.queue_events[lane])}
        long_bands = {}
        if self.very_long_wait_reserve and "long" in queues:
            queue = queues["long"]
            for band, events in self.long_events.items():
                waiting = [ticket.queued_at for ticket in self.waiting
                           if self.long_band(ticket.lane, ticket.tokens) == band]
                reserved = self.very_long_wait_reserve if band == "long_deep" else 0
                waiting_limit = queue["waiting_limit"] if reserved else queue["waiting_limit"] - self.very_long_wait_reserve
                long_bands[band] = {
                    "active": self.long_active[band], "active_limit": queue["active_limit"],
                    "waiting": len(waiting), "waiting_limit": waiting_limit, "reserved": reserved,
                    "oldest_wait_s": round(now - min(waiting), 2) if waiting else 0,
                    "wait_timeout_s": queue["wait_timeout_s"], "events": dict(events),
                }
        return {
            "scheduling": dict(self.scheduling),
            "monitor_epoch": self.monitor_epoch, "queues": queues, "long_bands": long_bands,
            "very_long_min_tokens": self.very_long_min_tokens, "very_long_wait_reserve": self.very_long_wait_reserve,
            "very_long_waiting": sum(self.very_long(ticket.lane, ticket.tokens) for ticket in self.waiting),
            "limit": self.limit, "context_limit": self.context_limit, "lane_limits": self.limits,
            "split_at": self.split_at, "waiting_limits": self.wait_limits, "waiting_timeouts": self.wait_timeouts,
            "active": dict(self.active),
            "peak": self.peak, "peak_lanes": dict(self.peak_lanes), "waiting": len(self.waiting),
            "large_threshold": self.split_at, "large_limit": self.large_limit,
            "affinity": self.affinity.status(),
            "large_active": self.large_active, "large_peak": self.large_peak,
            "rejected": self.rejected,
            "replicas": [{"name": node.name, "healthy": node.healthy, "active": dict(node.active),
                          "admitted": dict(node.admitted), "tokens": node.tokens, "peak": node.peak,
                          "limit": node.limit, "budget": node.budget, "context": node.context,
                          "weight": node.weight, "large_weight": node.large_weight,
                          "backend": node.backend, "capabilities": node.capabilities,
                          "lookup_only": node.lookup_only,
                          "interactive": node.interactive, "shared": node.shared,
                          "fast_lookup": node.fast_lookup, "pending_protected": node.pending_protected,
                          "short_limit": node.short_limit, "short_max_tokens": node.short_max_tokens,
                          "large_limit": node.large_limit, "large_active": node.large_active,
                          "large_peak": node.large_peak, "large_admitted": node.large_admitted,
                          "long_limit": node.long_limit, "extended_limit": node.extended_limit}
                         for node in self.nodes],
        }
