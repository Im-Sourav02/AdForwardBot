"""Adaptive token-bucket limiters, global limiter, pin coalescer, userbot limiters, and lane scheduler."""

from __future__ import annotations

import asyncio
import logging
import math
import time
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from bot.config import Config
from bot.db import Database
from bot.utils.flood import format_rpc_error, with_flood_wait

log = logging.getLogger(__name__)


class LaneCoolingDown(Exception):
    """Raised immediately when a lane is in FloodWait cooldown so bots switch lanes without sleeping."""

    def __init__(self, chat_id: int, remaining_seconds: float) -> None:
        self.chat_id = int(chat_id)
        self.remaining_seconds = max(0.0, float(remaining_seconds))
        super().__init__(f"Lane {chat_id} cooling down for {self.remaining_seconds:.1f}s")


@dataclass(slots=True)
class LaneDemand:
    """Snapshot of one active lane used by the worker assignment scheduler."""

    lane_id: int
    lane_group: str  # "main" | "clone"
    mode: str        # "fast" | "ordered"
    chat_type: str   # "channel" | "group" | "supergroup"
    backlog_chunks: int
    busy_bots: set[int] = field(default_factory=set)
    cooling_down: bool = False
    job_id: str = ""


class GlobalTokenBucket:
    """Thread-safe async token bucket enforcing global cap (default 25 sends/s across all lanes)."""

    def __init__(self, rate: float = 25.0, capacity: float | None = None) -> None:
        self.rate = max(1.0, float(rate))
        self.capacity = max(1.0, float(capacity if capacity is not None else self.rate))
        self._tokens = self.capacity
        self._last = time.monotonic()
        self._lock = asyncio.Lock()

    async def acquire(self, count: int = 1) -> None:
        """Wait asynchronously until `count` global send tokens are available."""
        need_n = max(1, int(count))
        while True:
            sleep_for = 0.0
            async with self._lock:
                now = time.monotonic()
                elapsed = max(0.0, now - self._last)
                self._tokens = min(self.capacity, self._tokens + elapsed * self.rate)
                self._last = now
                if self._tokens >= need_n:
                    self._tokens -= need_n
                    return
                deficit = need_n - self._tokens
                sleep_for = deficit / self.rate
            await asyncio.sleep(min(sleep_for, 0.5))


@dataclass(slots=True)
class _AdaptiveLaneState:
    chat_id: int
    chat_type: str
    rate: float
    tokens: float
    last_refill: float
    last_bump_or_flood: float
    cooldown_until: float = 0.0
    flood_times: deque[float] = field(default_factory=deque)


class LaneRateLimiter:
    """Per-lane adaptive AIMD token bucket (burst=2, persisted in Mongo chat_rates)."""

    def __init__(self, config: Config, db: Database) -> None:
        self.config = config
        self.db = db
        self._states: dict[int, _AdaptiveLaneState] = {}
        self._locks: dict[int, asyncio.Lock] = {}
        self._init_lock = asyncio.Lock()

    def cap_for_chat_type(self, chat_type: str) -> float:
        t = str(chat_type or "channel").lower()
        if t in ("group", "supergroup"):
            return float(self.config.lane_max_rate_group)
        return float(self.config.lane_max_rate_channel)

    async def _get_or_create_state(self, chat_id: int, chat_type: str = "channel") -> _AdaptiveLaneState:
        cid = int(chat_id)
        if cid in self._states:
            st = self._states[cid]
            if chat_type and st.chat_type != chat_type:
                st.chat_type = chat_type
            return st
        async with self._init_lock:
            if cid in self._states:
                return self._states[cid]
            cap = self.cap_for_chat_type(chat_type)
            floor = float(self.config.lane_min_rate)
            learned = await self.db.get_chat_rate(cid)
            init_rate = learned if learned is not None else float(self.config.lane_start_rate)
            init_rate = max(floor, min(cap, init_rate))
            now = time.monotonic()
            st = _AdaptiveLaneState(
                chat_id=cid,
                chat_type=chat_type or "channel",
                rate=init_rate,
                tokens=2.0,  # Burst = 2
                last_refill=now,
                last_bump_or_flood=now,
            )
            self._states[cid] = st
            self._locks.setdefault(cid, asyncio.Lock())
            return st

    def is_cooling_down(self, chat_id: int) -> bool:
        st = self._states.get(int(chat_id))
        return bool(st is not None and time.monotonic() < st.cooldown_until)

    def cooldown_remaining(self, chat_id: int) -> float:
        st = self._states.get(int(chat_id))
        if st is None:
            return 0.0
        return max(0.0, st.cooldown_until - time.monotonic())

    def current_rate(self, chat_id: int) -> float:
        st = self._states.get(int(chat_id))
        return st.rate if st is not None else float(self.config.lane_start_rate)

    def floods_5m(self, chat_id: int) -> int:
        st = self._states.get(int(chat_id))
        if st is None:
            return 0
        cutoff = time.monotonic() - 300.0
        while st.flood_times and st.flood_times[0] < cutoff:
            st.flood_times.popleft()
        return len(st.flood_times)

    async def acquire(self, chat_id: int, *, chat_type: str = "channel", count: int = 1) -> float:
        """Consume `count` tokens for chat_id (burst 2), or raise LaneCoolingDown immediately."""
        cid = int(chat_id)
        st = await self._get_or_create_state(cid, chat_type)
        lock = self._locks.setdefault(cid, asyncio.Lock())
        need = float(max(1, int(count)))
        # Clamp need to burst capacity so albums of e.g. 5 items don't deadlock on burst=2
        max_burst = 2.0
        step_need = min(need, max_burst)

        extra_tokens = max(0.0, need - step_need)
        total_needed = step_need + extra_tokens
        while total_needed > 0:
            async with lock:
                now = time.monotonic()
                if now < st.cooldown_until:
                    raise LaneCoolingDown(cid, st.cooldown_until - now)

                # Every 60s without a FloodWait: rate += 0.05 up to cap
                if now - st.last_bump_or_flood >= 60.0:
                    cap = self.cap_for_chat_type(st.chat_type)
                    if st.rate < cap:
                        new_r = min(cap, round(st.rate + 0.05, 4))
                        st.rate = new_r
                        await self.db.set_chat_rate(cid, new_r)
                    st.last_bump_or_flood = now

                elapsed = max(0.0, now - st.last_refill)
                st.tokens = min(max_burst, st.tokens + elapsed * st.rate)
                st.last_refill = now

                take = min(total_needed, max_burst)
                if st.tokens >= take:
                    st.tokens -= take
                    total_needed -= take
                    if total_needed <= 1e-6:
                        return st.rate
                    continue
                sleep_for = (take - st.tokens) / max(0.05, st.rate)
            await asyncio.sleep(min(sleep_for, 0.5))
        return st.rate

    async def record_flood_wait(
        self,
        chat_id: int,
        wait_seconds: int,
        *,
        chat_type: str = "channel",
    ) -> tuple[float, float]:
        """Halve/multiply rate by 0.7 (floor 0.2), set cooldown wait+1s, and persist in chat_rates."""
        cid = int(chat_id)
        st = await self._get_or_create_state(cid, chat_type)
        lock = self._locks.setdefault(cid, asyncio.Lock())
        async with lock:
            before = st.rate
            floor = float(self.config.lane_min_rate)
            after = max(floor, round(before * 0.7, 4))
            now = time.monotonic()
            st.rate = after
            st.tokens = 0.0
            st.last_refill = now
            st.last_bump_or_flood = now
            st.cooldown_until = now + max(1.0, float(wait_seconds) + 1.0)
            st.flood_times.append(now)
        await self.db.set_chat_rate(cid, after)
        return before, after


@dataclass(slots=True)
class _UserbotState:
    last_plain_ts: float | None = None
    restricted_times: deque[float] = field(default_factory=deque)
    cooldown_until: float = 0.0
    half_rate_until: float = 0.0


class UserbotAccountLimiter:
    """Enforces USERBOT_PLAIN_INTERVAL (10s) and USERBOT_RESTRICTED_PER_MIN (10/min), halving for 10m on FloodWait."""

    def __init__(self, plain_interval: float = 10.0, restricted_per_min: float = 10.0) -> None:
        self.plain_interval = max(0.0, float(plain_interval))
        self.restricted_per_min = max(1.0, float(restricted_per_min))
        self._states: dict[int, _UserbotState] = {}
        self._locks: dict[int, asyncio.Lock] = {}

    def record_flood_wait(self, account_id: int, wait_seconds: int) -> None:
        """Apply FloodWait sleep deadline and cut userbot send rate in half for 10 minutes."""
        aid = int(account_id)
        st = self._states.setdefault(aid, _UserbotState())
        now = time.monotonic()
        st.cooldown_until = max(st.cooldown_until, now + max(1.0, float(wait_seconds) + 1.0))
        st.half_rate_until = max(st.half_rate_until, now + 600.0)
        log.warning(
            "Userbot %s hit FloodWait (%ss); halving send rate for 10 minutes",
            aid,
            wait_seconds,
        )

    def is_half_rate(self, account_id: int) -> bool:
        st = self._states.get(int(account_id))
        return bool(st is not None and time.monotonic() < st.half_rate_until)

    async def wait_plain(self, account_id: int) -> None:
        """Wait for plain channel->channel userbot spacing (10s default; 20s for 10m after FloodWait)."""
        aid = int(account_id)
        lock = self._locks.setdefault(aid, asyncio.Lock())
        st = self._states.setdefault(aid, _UserbotState())
        async with lock:
            now = time.monotonic()
            if now < st.cooldown_until:
                await asyncio.sleep(st.cooldown_until - now)
                now = time.monotonic()
            interval = self.plain_interval * (2.0 if now < st.half_rate_until else 1.0)
            if interval > 0.0 and st.last_plain_ts is not None:
                rem = interval - (now - st.last_plain_ts)
                if rem > 0.0:
                    await asyncio.sleep(rem)
            st.last_plain_ts = time.monotonic()

    async def wait_restricted(self, account_id: int) -> None:
        """Wait for restricted userbot cap (<=10 sends/min; <=5 sends/min for 10m after FloodWait)."""
        aid = int(account_id)
        lock = self._locks.setdefault(aid, asyncio.Lock())
        st = self._states.setdefault(aid, _UserbotState())
        async with lock:
            while True:
                now = time.monotonic()
                if now < st.cooldown_until:
                    await asyncio.sleep(st.cooldown_until - now)
                    now = time.monotonic()
                cap = (
                    max(1, int(self.restricted_per_min * 0.5))
                    if now < st.half_rate_until
                    else max(1, int(self.restricted_per_min))
                )
                cutoff = now - 60.0
                while st.restricted_times and st.restricted_times[0] <= cutoff:
                    st.restricted_times.popleft()
                if len(st.restricted_times) < cap:
                    st.restricted_times.append(now)
                    return
                wait_for = max(0.05, (st.restricted_times[0] + 60.0) - now)
                await asyncio.sleep(wait_for)


@dataclass(slots=True)
class _QueuedPin:
    client: Any
    chat_id: int
    msg_id: int
    actor_name: str
    on_done: Callable[[bool, str | None], Awaitable[None]] | None = None


class PinManager:
    """Async per-chat low-priority pin queue (<= 1 pin/6s per chat, coalescing >3 to newest)."""

    def __init__(
        self,
        *,
        min_interval_seconds: float = 6.0,
        coalesce: bool = True,
    ) -> None:
        self.min_interval_seconds = max(0.0, float(min_interval_seconds))
        self.coalesce = bool(coalesce)
        self._queues: dict[int, list[_QueuedPin]] = {}
        self._tasks: dict[int, asyncio.Task[None]] = {}
        self._last_pin: dict[int, float] = {}
        self._active_copies = 0

    def notify_copy_start(self) -> None:
        self._active_copies += 1

    def notify_copy_end(self) -> None:
        self._active_copies = max(0, self._active_copies - 1)

    def enqueue(
        self,
        client: Any,
        chat_id: int,
        msg_id: int,
        *,
        actor_name: str = "-",
        on_done: Callable[[bool, str | None], Awaitable[None]] | None = None,
    ) -> None:
        """Queue a non-blocking pin request; >3 queued pins coalesce to newest inside _drain_chat."""
        cid = int(chat_id)
        q = self._queues.setdefault(cid, [])
        q.append(_QueuedPin(client=client, chat_id=cid, msg_id=int(msg_id), actor_name=actor_name, on_done=on_done))
        if self.coalesce and len(q) > 200:
            # Keep newest >3 elements while bounding unbounded burst growth before drain runs
            del q[:-4]

        existing = self._tasks.get(cid)
        if existing is None or existing.done():
            try:
                loop = asyncio.get_running_loop()
                self._tasks[cid] = loop.create_task(self._drain_chat(cid), name=f"pin_q_{cid}")
            except RuntimeError:
                pass

    async def drain_all(self, timeout: float = 15.0) -> None:
        """Best-effort wait for queued pin tasks to finish (bounded timeout so shutdown never hangs)."""
        tasks = [t for t in self._tasks.values() if not t.done()]
        if tasks:
            try:
                await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=timeout)
            except asyncio.TimeoutError:
                pass

    async def stop_all(self) -> None:
        for t in list(self._tasks.values()):
            if not t.done():
                t.cancel()
        self._tasks.clear()
        self._queues.clear()

    async def _drain_chat(self, chat_id: int) -> None:
        while True:
            q = self._queues.get(chat_id)
            if not q:
                self._tasks.pop(chat_id, None)
                return

            # Yield briefly while copy requests are actively running (lower priority than copies)
            if self._active_copies > 0:
                await asyncio.sleep(0.05)

            last_ts = self._last_pin.get(chat_id)
            if last_ts is not None and self.min_interval_seconds > 0.0:
                rem = self.min_interval_seconds - (time.monotonic() - last_ts)
                if rem > 0:
                    await asyncio.sleep(rem)

            if self.coalesce and len(q) > 3:
                item = q[-1]
                q.clear()
            else:
                item = q.pop(0)

            ok = False
            err_msg: str | None = None
            try:
                await with_flood_wait(
                    lambda c=item.client, mid=item.msg_id: c.pin_chat_message(
                        chat_id=chat_id,
                        message_id=mid,
                        disable_notification=True,
                    ),
                    method="pin_chat_message",
                    chat_id=chat_id,
                    bot_name=item.actor_name,
                )
                ok = True
            except Exception as exc:
                err_id = str(getattr(exc, "ID", None) or exc.__class__.__name__)
                reason = format_rpc_error(exc)
                if "CHAT_ADMIN_REQUIRED" in err_id.upper() or "CHAT_ADMIN_REQUIRED" in reason.upper():
                    reason = f"{err_id}: Re-run Settings > Config Workers"
                err_msg = reason
                logging.getLogger("bot.utils.flood").warning(
                    "Pin failed [%s] on chat=%s msg=%s actor=%s: %s",
                    err_id,
                    chat_id,
                    item.msg_id,
                    item.actor_name,
                    reason,
                )
            self._last_pin[chat_id] = time.monotonic()
            if item.on_done is not None:
                try:
                    await item.on_done(ok, err_msg)
                except Exception:
                    pass


def compute_lane_assignments(
    healthy_bot_ids: list[int],
    lanes: list[LaneDemand],
    *,
    last_bot_lane: dict[int, tuple[str, int]] | None = None,
    max_bots_per_lane: int = 2,
) -> dict[int, tuple[str, int]]:
    """Assign healthy idle bots across MAIN and CLONE lanes following quota, backlog & stickiness rules.

    Busy bots already mid-chunk keep their current lane cleanly and count toward each lane's quota.
    Returns {idle_bot_id: (lane_group, lane_id)}.
    """
    if not healthy_bot_ids or not lanes:
        return {}

    healthy_set = set(healthy_bot_ids)
    # Determine demand per active lane
    demands: dict[tuple[str, int], int] = {}
    lane_by_key: dict[tuple[str, int], LaneDemand] = {}
    busy_all: set[int] = set()

    for ln in lanes:
        key = (ln.lane_group, ln.lane_id)
        lane_by_key[key] = ln
        busy_in_healthy = ln.busy_bots & healthy_set
        busy_all.update(busy_in_healthy)
        if ln.cooling_down or ln.backlog_chunks <= 0:
            demands[key] = 0
        elif ln.mode == "ordered":
            demands[key] = 1
        else:
            demands[key] = min(max_bots_per_lane, 2 if ln.backlog_chunks >= 2 else 1)

    total_h = len(healthy_bot_ids)
    main_lanes = [k for k in demands if k[0] == "main" and demands[k] > 0]
    clone_lanes = [k for k in demands if k[0] == "clone" and demands[k] > 0]
    d_main = sum(demands[k] for k in main_lanes)
    d_clone = sum(demands[k] for k in clone_lanes)

    if d_main == 0 and d_clone == 0:
        return {}

    # Rule 4b: Group quota = ceil(|H|/2) when both groups have demand; lend unused quota cleanly
    if d_main > 0 and d_clone > 0:
        half_cap = math.ceil(total_h / 2)
        q_main = min(d_main, half_cap)
        q_clone = min(d_clone, total_h - q_main)
        rem_bots = total_h - q_main - q_clone
        if rem_bots > 0:
            if d_main > q_main:
                add_m = min(rem_bots, d_main - q_main)
                q_main += add_m
                rem_bots -= add_m
            if rem_bots > 0 and d_clone > q_clone:
                q_clone += min(rem_bots, d_clone - q_clone)
    elif d_main > 0:
        q_main = min(d_main, total_h)
        q_clone = 0
    else:
        q_main = 0
        q_clone = min(d_clone, total_h)

    target_slots: dict[tuple[str, int], int] = {k: 0 for k in demands}

    def _allocate_group(group_keys: list[tuple[str, int]], quota: int) -> None:
        if quota <= 0 or not group_keys:
            return
        ordered_keys = sorted(
            group_keys,
            key=lambda k: (-lane_by_key[k].backlog_chunks, k[1]),
        )
        rem = quota
        # First bot to each active lane (largest backlog first)
        for k in ordered_keys:
            if rem <= 0:
                break
            if demands[k] > target_slots[k]:
                target_slots[k] += 1
                rem -= 1
        # Additional bots up to lane demand, largest backlog first
        while rem > 0:
            progressed = False
            for k in ordered_keys:
                if rem <= 0:
                    break
                if demands[k] > target_slots[k]:
                    target_slots[k] += 1
                    rem -= 1
                    progressed = True
            if not progressed:
                break

    _allocate_group(main_lanes, q_main)
    _allocate_group(clone_lanes, q_clone)

    # Subtract already busy bots on each lane to get needed idle slots
    needed: dict[tuple[str, int], int] = {}
    for k, targ in target_slots.items():
        busy_cnt = len(lane_by_key[k].busy_bots & healthy_set)
        rem_need = max(0, targ - busy_cnt)
        if rem_need > 0:
            needed[k] = rem_need

    idle_bots = [bid for bid in healthy_bot_ids if bid not in busy_all]
    assignments: dict[int, tuple[str, int]] = {}
    pref = last_bot_lane or {}

    # Rule 4d: Stickiness - prefer keeping idle bots on the lane they served last
    unassigned_bots: list[int] = []
    for bid in idle_bots:
        prev_key = pref.get(bid)
        if prev_key is not None and needed.get(prev_key, 0) > 0:
            assignments[bid] = prev_key
            needed[prev_key] -= 1
        else:
            unassigned_bots.append(bid)

    # Fill remaining open slots sorted by largest backlog first
    open_keys = sorted(needed.keys(), key=lambda k: (-lane_by_key[k].backlog_chunks, k[1]))
    for k in open_keys:
        while needed[k] > 0 and unassigned_bots:
            bid = unassigned_bots.pop(0)
            assignments[bid] = k
            needed[k] -= 1

    return assignments
