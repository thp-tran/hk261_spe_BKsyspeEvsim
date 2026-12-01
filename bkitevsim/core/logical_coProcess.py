# Copyright (C) 2026 pdnguyen of HCMC University of Technology VNU-HCM
#
# BkitTEvSim release
# Source Code License Grant: The authors hereby grant to Licensee
# personal permission to use and modify the Licensed Source Code
# for the sole purpose of studying while attending the course CO3007.
#
"""Coroutine logical processes and conservative discrete-event scheduling."""
from __future__ import annotations

import asyncio
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from dataclasses import replace
from enum import Enum
import math
from threading import local
import time
import typing as tp

from .event import Event
from .logical_process import BkSysLogicalProcess, BkSysLogicalProcessState
from bkitevsim.queues import PriorityQueue

class BkSysFuture(asyncio.Future):
    """Future completed by the simulation scheduler."""


FIRST_COMPLETED = asyncio.FIRST_COMPLETED
FIRST_EXCEPTION = asyncio.FIRST_EXCEPTION
ALL_COMPLETED = asyncio.ALL_COMPLETED
CANCELLED_ERROR = asyncio.CancelledError
TIMEOUT_ERROR = asyncio.TimeoutError


class CommunicationError(RuntimeError):
    """An event addresses a logical process that is not registered."""


class CausalityError(RuntimeError):
    """An event violates a simulation clock or a declared lookahead."""


class BkSysCoLPStatus(Enum):
    """Status of a coroutine-based logical process."""

    READY = "ready"
    WAITING_EVENT = "waiting_event"
    WAITING_TIME = "waiting_time"
    SUSPENDED = "suspended"
    TERMINATED = "terminated"


class BkSysCoEventLoop:
    """Schedule LP coroutines and dispatch events in virtual time.

    The coordinator owns the queue, futures and simulation clock. When workers
    are enabled, it can dispatch a prefix of events at the same time and
    priority to distinct LPs whose handlers guarantee positive lookahead.
    """

    def __init__(
        self, end_time: float = math.inf, bucket_width: float = 1.0, *, workers: int = 1
    ):
        if workers < 1:
            raise ValueError("workers must be positive")
        if math.isnan(end_time) or end_time < 0:
            raise ValueError("end_time must be non-negative")
        self.end_time = end_time
        self.workers = workers
        self._current_time = 0.0
        self._running = False
        self._changed = asyncio.Event()
        self._handler = local()

        self._event_queue = PriorityQueue[Event](bucket_width=bucket_width)
        self._time_waiters = PriorityQueue[tuple[int, BkSysFuture]]()
        self._deadlines = PriorityQueue[tuple[int, BkSysFuture]]()
        self._event_waiters: dict[int, dict[BkSysFuture, frozenset[str]]] = defaultdict(dict)
        self._lp_waits: dict[int, dict[BkSysFuture, BkSysCoLPStatus]] = defaultdict(dict)
        self._lp_instances: dict[int, BkSysCoLogicalProcess] = {}
        self._lp_coroutines: dict[int, asyncio.Task] = {}
        self._lp_status: dict[int, BkSysCoLPStatus] = {}

        self.stats = {
            "events_processed": 0,
            "coroutines_scheduled": 0,
            "context_switches": 0,
            "wall_time": 0.0,
        }
        self._on_event: tp.Callable[[Event], None] | None = None
        self._on_lp_complete: tp.Callable[[int], None] | None = None

    @property
    def current_time(self) -> float:
        """Return the coordinator's current simulation time."""
        return self._current_time

    def register_lp(self, lp: BkSysCoLogicalProcess) -> None:
        """Register an LP and attach it to this event loop."""
        if self._running:
            raise RuntimeError("Cannot register an LP during simulation")
        if lp.lp_id in self._lp_instances:
            raise ValueError(f"LP {lp.lp_id} already registered")
        self._lp_instances[lp.lp_id] = lp
        self._lp_status[lp.lp_id] = BkSysCoLPStatus.READY
        lp.set_event_loop(self)

    def schedule_event(self, event: Event) -> None:
        """Schedule an event for delivery at its timestamp."""
        self.schedule_event_at(event.timestamp, event)

    def schedule_event_at(self, timestamp: float, event: Event) -> None:
        """Schedule a copy of the event envelope at the given time."""
        if not math.isfinite(timestamp):
            raise ValueError("Event timestamp must be finite")
        event = replace(event, timestamp=timestamp)
        outbox = getattr(self._handler, "outbox", None)
        earliest = self._current_time if outbox is None else self._handler.earliest
        if timestamp < earliest:
            raise CausalityError(f"{event} precedes its earliest allowed time {earliest}")
        if self._running and event.receiver_id not in self._lp_instances:
            raise CommunicationError(f"No LP registered for receiver {event.receiver_id}")
        if outbox is None:
            self._event_queue.push(event)
        else:
            outbox.append(event)

    def create_future(self) -> BkSysFuture:
        return BkSysFuture()

    def _update_wait_status(self, lp_id: int) -> None:
        waits = self._lp_waits.get(lp_id)
        if not waits or any(future.done() for future in waits):
            status = BkSysCoLPStatus.READY
        elif BkSysCoLPStatus.WAITING_EVENT in waits.values():
            status = BkSysCoLPStatus.WAITING_EVENT
        else:
            status = BkSysCoLPStatus.WAITING_TIME
        self._lp_status[lp_id] = status
        self._changed.set()

    async def _await_future(self, lp_id: int, future: BkSysFuture, status: BkSysCoLPStatus):
        self._lp_waits[lp_id][future] = status
        self._update_wait_status(lp_id)
        try:
            return await future
        finally:
            del self._lp_waits[lp_id][future]
            if not self._lp_waits[lp_id]:
                del self._lp_waits[lp_id]
            self._update_wait_status(lp_id)

    def _resume_wait(
        self, lp_id: int, future: BkSysFuture, result=None, *, error: Exception | None = None
    ) -> None:
        if error is None:
            future.set_result(result)
        else:
            future.set_exception(error)
        self.stats["context_switches"] += 1
        self._update_wait_status(lp_id)

    async def wait_for_event(self, lp_id: int, event_type: str, timeout: float | None = None) -> Event:
        """Wait for a matching event, with an optional virtual-time timeout."""
        return await self.wait_for_events(lp_id, (event_type,), timeout)

    async def wait_for_events(
        self, lp_id: int, event_types: tp.Iterable[str], timeout: float | None = None
    ) -> Event:
        """Consume the first matching buffered or incoming event."""
        types = frozenset(event_types)
        if not types:
            raise ValueError("At least one event type is required")
        if timeout is not None and (not math.isfinite(timeout) or timeout < 0):
            raise ValueError("timeout must be finite and non-negative")

        pending = self._lp_instances[lp_id]._pending_events
        for index, event in enumerate(pending):
            if event.event_type in types:
                return pending.pop(index)
        if timeout == 0:
            raise TIMEOUT_ERROR("No matching event buffered")

        future = self.create_future()
        self._event_waiters[lp_id][future] = types
        if timeout is not None:
            self._deadlines.push((lp_id, future), priority=self.current_time + timeout)
        try:
            return await self._await_future(lp_id, future, BkSysCoLPStatus.WAITING_EVENT)
        finally:
            del self._event_waiters[lp_id][future]
            if not self._event_waiters[lp_id]:
                del self._event_waiters[lp_id]

    async def wait_until_time(self, lp_id: int, target_time: float) -> float:
        """Wait until virtual time reaches target_time."""
        if math.isnan(target_time):
            raise ValueError("target_time cannot be NaN")
        if target_time <= self.current_time:
            return self.current_time
        future = self.create_future()
        self._time_waiters.push((lp_id, future), priority=target_time)
        return await self._await_future(lp_id, future, BkSysCoLPStatus.WAITING_TIME)

    async def advance_time(self, lp_id: int, delta: float) -> float:
        return await self.wait_until_time(lp_id, self.current_time + delta)

    @staticmethod
    def _next_timer(queue: PriorityQueue[tuple[int, BkSysFuture]]) -> float:
        while (waiter := queue.peek()) is not None:
            if not waiter[1].done():
                return queue.peek_priority()
            queue.pop()
        return math.inf

    def _wake_timers(self, queue: PriorityQueue[tuple[int, BkSysFuture]], *, timeout: bool) -> bool:
        woke = False
        while self._next_timer(queue) <= self.current_time:
            lp_id, future = queue.pop()
            lp = self._lp_instances[lp_id]
            lp.set_local_virt_time(max(lp.local_virt_time, self.current_time))
            if timeout:
                self._resume_wait(
                    lp_id, future, error=TIMEOUT_ERROR(f"Event wait expired at t={self.current_time}")
                )
            else:
                self._resume_wait(lp_id, future, self.current_time)
            woke = True
        return woke

    def _matching_waiter(self, event: Event) -> BkSysFuture | None:
        for future, types in self._event_waiters.get(event.receiver_id, {}).items():
            if not future.done() and event.event_type in types:
                return future
        return None

    def _get_receiver(self, event: Event) -> BkSysCoLogicalProcess:
        lp = self._lp_instances.get(event.receiver_id)
        if lp is None:
            raise CommunicationError(f"No LP registered for receiver {event.receiver_id}")
        if event.timestamp < lp.local_virt_time:
            raise CausalityError(f"{event} precedes receiver LP {lp.lp_id}'s clock {lp.local_virt_time}")
        return lp

    def _run_handler(self, event: Event) -> list[Event]:
        lp = self._get_receiver(event)
        lp.set_local_virt_time(event.timestamp)
        outbox = []
        self._handler.outbox = outbox
        self._handler.earliest = event.timestamp + lp._lookahead
        try:
            lp.handle_event(event)
        finally:
            del self._handler.outbox
        return outbox

    def _can_batch(self, event: Event) -> bool:
        lp = self._lp_instances.get(event.receiver_id)
        return (
            lp is not None
            and event.timestamp >= lp.local_virt_time
            and event.timestamp + lp._lookahead > event.timestamp
            and self._matching_waiter(event) is None
        )

    async def _dispatch_next(self, executor: ThreadPoolExecutor | None) -> None:
        event = self._event_queue.pop()
        if event.timestamp != self.current_time:
            raise CausalityError(f"{event} does not match the scheduler clock {self.current_time}")
        lp = self._get_receiver(event)
        if self._on_event:
            self._on_event(event)

        waiter = self._matching_waiter(event)
        if waiter is not None:
            lp.set_local_virt_time(event.timestamp)
            self._resume_wait(lp.lp_id, waiter, event)
            self.stats["events_processed"] += 1
            return

        batch = [event]
        if executor is not None and self._on_event is None and self._can_batch(event):
            receivers = {event.receiver_id}
            while (candidate := self._event_queue.peek()) is not None:
                if (
                    (candidate.timestamp, candidate.priority) != (event.timestamp, event.priority)
                    or candidate.receiver_id in receivers
                    or not self._can_batch(candidate)
                ):
                    break
                receivers.add(candidate.receiver_id)
                batch.append(self._event_queue.pop())

        if len(batch) == 1:
            outboxes = [self._run_handler(event)]
        else:
            # Distinct LPs with positive lookahead cannot generate dependencies
            # at this timestamp. Join every handler before publishing its sends.
            coordinator = asyncio.get_running_loop()
            outboxes = await asyncio.gather(
                *(coordinator.run_in_executor(executor, self._run_handler, item) for item in batch),
                return_exceptions=True,
            )

        for outbox in outboxes:
            if isinstance(outbox, BaseException):
                raise outbox
        for outbox in outboxes:
            for outgoing in outbox:
                self._event_queue.push(outgoing)
        self.stats["events_processed"] += len(batch)

    def _check_completed_lps(self) -> None:
        for lp_id, task in self._lp_coroutines.items():
            if task.done() and self._lp_status[lp_id] != BkSysCoLPStatus.TERMINATED:
                self._lp_status[lp_id] = BkSysCoLPStatus.TERMINATED
                if not task.cancelled():
                    task.result()
                if self._on_lp_complete:
                    self._on_lp_complete(lp_id)

    def cancel_lp(self, lp_id: int) -> bool:
        """Request cancellation of an LP's coroutine."""
        task = self._lp_coroutines.get(lp_id)
        return task is not None and task.cancel()

    def run(self, max_iterations: int | None = None) -> dict:
        """Run until the horizon, quiescence or the time-advance limit."""
        return asyncio.run(self._run_async(max_iterations))

    async def _run_async(self, max_iterations: int | None = None) -> dict:
        self._changed = asyncio.Event()
        self._running = True
        start_wall = time.perf_counter()
        advances = 0
        try:
            for lp_id, lp in self._lp_instances.items():
                task = asyncio.create_task(lp.coroutine_run())
                task.add_done_callback(lambda _: self._changed.set())
                self._lp_coroutines[lp_id] = task
                self._lp_status[lp_id] = BkSysCoLPStatus.READY
                self.stats["coroutines_scheduled"] += 1

            pool = ThreadPoolExecutor(max_workers=self.workers) if self.workers > 1 else nullcontext()
            with pool as executor:
                while self._running:
                    self._changed.clear()
                    self._check_completed_lps()
                    if BkSysCoLPStatus.READY in self._lp_status.values():
                        # Allow runnable coroutines to finish their work at this timestamp.
                        await self._changed.wait()
                        continue
                    if self._wake_timers(self._time_waiters, timeout=False):
                        continue
                    next_event = self._event_queue.peek_priority()
                    if next_event == self.current_time:
                        await self._dispatch_next(executor)
                        continue
                    if self._wake_timers(self._deadlines, timeout=True):
                        continue

                    next_time = min(
                        math.inf if next_event is None else next_event,
                        self._next_timer(self._time_waiters),
                        self._next_timer(self._deadlines),
                    )
                    if not math.isfinite(next_time) or next_time > self.end_time:
                        break
                    if max_iterations is not None and advances >= max_iterations:
                        break
                    self._current_time = next_time
                    advances += 1
            self._check_completed_lps()
        finally:
            self._running = False
            for task in self._lp_coroutines.values():
                if not task.done():
                    task.cancel()
            try:
                await asyncio.gather(*self._lp_coroutines.values(), return_exceptions=True)
            finally:
                self._lp_status.update(dict.fromkeys(self._lp_coroutines, BkSysCoLPStatus.TERMINATED))
                self._time_waiters.clear()
                self._deadlines.clear()
                self.stats["wall_time"] = time.perf_counter() - start_wall
        return self.get_stats()

    def get_stats(self) -> dict:
        return dict(self.stats)

    def stop(self) -> None:
        """Stop the event loop and cancel pending LP coroutines."""
        self._running = False
        self._changed.set()


class BkSysCoLogicalProcess(BkSysLogicalProcess):
    """Logical process with virtual-time waits and optional event handlers."""

    def __init__(
        self, lp_id: int, initial_state: BkSysLogicalProcessState | None = None, **kwargs
    ):
        super().__init__(lp_id, initial_state)
        self._event_loop: BkSysCoEventLoop | None = None
        self._lookahead = kwargs.get("lookahead", 0.0)
        if not math.isfinite(self._lookahead) or self._lookahead < 0:
            raise ValueError("lookahead must be finite and non-negative")
        self._pending_events: list[Event] = []

    def set_event_loop(self, event_loop: BkSysCoEventLoop) -> None:
        self._event_loop = event_loop

    def send_event(self, event: Event) -> None:
        """Send an event through the event loop."""
        if self._event_loop is None:
            super().send_event(event)
            return
        if event.timestamp < self.local_virt_time:
            raise CausalityError(f"{event} precedes sender LP {self.lp_id}'s clock {self.local_virt_time}")
        self._event_loop.schedule_event(event)

    def _create_future(self) -> BkSysFuture:
        if self._event_loop is None:
            raise RuntimeError("Event loop not set")
        return self._event_loop.create_future()

    async def advance_time(self, delta: float) -> float:
        """Wait for a relative amount of simulation time."""
        if self._event_loop is None:
            raise RuntimeError("Event loop not set")
        return await self._event_loop.advance_time(self.lp_id, delta)

    def handle_event(self, event: Event) -> None:
        """Buffer an event that arrived without a matching waiter."""
        self._pending_events.append(event)

    async def wait_for(self, event_type: str, timeout: float | None = None) -> Event:
        """Wait for one event type, with an optional virtual-time timeout."""
        if self._event_loop is None:
            raise RuntimeError("Event loop not set")
        return await self._event_loop.wait_for_event(self.lp_id, event_type, timeout)

    async def wait_until(self, target_time: float) -> float:
        """Wait until the given simulation time."""
        if self._event_loop is None:
            raise RuntimeError("Event loop not set")
        return await self._event_loop.wait_until_time(self.lp_id, target_time)

    async def wait_for_multiple(self, event_types: tp.Iterable[str], timeout: float | None = None) -> Event:
        """Wait for the first event matching any of the requested types."""
        if self._event_loop is None:
            raise RuntimeError("Event loop not set")
        return await self._event_loop.wait_for_events(self.lp_id, event_types, timeout)

    def initialize(self) -> None:
        """Initialization is handled by coroutine_run."""

    async def coroutine_run(self) -> None:
        """Main coroutine, implemented by subclasses."""
        raise NotImplementedError


__all__ = [
    "BkSysCoLPStatus",
    "BkSysCoEventLoop",
    "BkSysCoLogicalProcess",
    "BkSysFuture",
    "CommunicationError",
    "CausalityError",
    "CANCELLED_ERROR",
    "TIMEOUT_ERROR",
    "FIRST_COMPLETED",
    "FIRST_EXCEPTION",
    "ALL_COMPLETED",
]
