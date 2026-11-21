"""Poisson arrivals and FCFS service for standalone queues and networks."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
import random
from statistics import mean
from typing import Any, Protocol

from bkitevsim.core import BkSysCoLogicalProcess, Event


SERVICE_COMPLETION_PRIORITY = -1


class QueueRunConfig(Protocol):
    @property
    def arrival_rate(self) -> float: ...

    @property
    def duration(self) -> float: ...

    @property
    def warmup(self) -> float: ...

    @property
    def seed(self) -> int: ...


@dataclass
class Request:
    request_id: int
    created_at: float
    arrivals: dict[int, float] = field(default_factory=dict)
    starts: dict[int, float] = field(default_factory=dict)
    total_wait: float = 0.0


class QueueingLP(BkSysCoLogicalProcess):
    """Base for LPs that can forward requests at the current timestamp."""

    async def coroutine_run(self) -> None:
        await self.wait_until(self._event_loop.end_time)

    def emit(self, when: float, receiver: int, kind: str, payload: Any = None) -> None:
        priority = SERVICE_COMPLETION_PRIORITY if kind == "SERVICE_DONE" else 0
        self.send_event(Event(when, self.lp_id, receiver, kind, payload, priority=priority))


class PoissonSource(QueueingLP):
    def __init__(self, lp_id: int, target: int, config: QueueRunConfig):
        super().__init__(lp_id)
        self.target = target
        self.config = config
        self.rng = random.Random(config.seed)
        self.next_id = 0
        self.observed_arrivals = 0

    def _schedule_arrival(self, now: float) -> bool:
        next_time = now + self.rng.expovariate(self.config.arrival_rate)
        if next_time > self.config.duration:
            return False
        self.emit(next_time, self.lp_id, "GENERATE")
        return True

    def _send_arrival(self, now: float) -> None:
        self.next_id += 1
        if now >= self.config.warmup:
            self.observed_arrivals += 1
        self.emit(now, self.target, "ARRIVAL", Request(self.next_id, now))

    async def coroutine_run(self) -> None:
        now = 0.0
        while self._schedule_arrival(now):
            event = await self.wait_for("GENERATE")
            now = event.timestamp
            self._send_arrival(now)


class QueueStation(QueueingLP):
    """A service station with configurable servers and total capacity."""

    def __init__(
        self,
        lp_id: int,
        servers: int | None,
        capacity: int | None,
        service_rate: float,
        next_lp: int,
        config: QueueRunConfig,
        *,
        result_lp: int,
    ):
        super().__init__(lp_id)
        self.servers = servers  # None means infinitely many servers.
        self.capacity = capacity  # Includes both service and waiting places.
        self.service_rate = service_rate
        self.next_lp = next_lp
        self.result_lp = result_lp
        self.config = config
        self.rng = random.Random(config.seed + 1009 * lp_id)
        self.waiting: deque[Request] = deque()
        self.active: dict[int, Request] = {}
        self.arrivals = 0
        self.blocked = 0
        self.completed = 0
        self.response_samples: list[float] = []
        self.wait_samples: list[float] = []
        self.area_q = 0.0
        self.area_b = 0.0
        self.last_event_time = 0.0

    def _integrate(self, now: float) -> None:
        start = max(self.last_event_time, self.config.warmup)
        elapsed = max(0.0, min(now, self.config.duration) - start)
        self.area_q += len(self.waiting) * elapsed
        self.area_b += len(self.active) * elapsed
        self.last_event_time = now

    def _start(self, request: Request, now: float) -> None:
        request.starts[self.lp_id] = now
        request.total_wait += now - request.arrivals[self.lp_id]
        self.active[request.request_id] = request
        self.emit(
            now + self.rng.expovariate(self.service_rate),
            self.lp_id,
            "SERVICE_DONE",
            request,
        )

    def handle_event(self, event: Event) -> None:
        now = event.timestamp
        self._integrate(now)
        request: Request = event.payload
        if event.event_type == "ARRIVAL":
            request.arrivals[self.lp_id] = now
            if now >= self.config.warmup:
                self.arrivals += 1
            if self.capacity is not None and len(self.active) + len(self.waiting) >= self.capacity:
                if now >= self.config.warmup:
                    self.blocked += 1
                self.emit(now, self.result_lp, "REJECT", (request, self.lp_id))
            elif self.servers is None or len(self.active) < self.servers:
                self._start(request, now)
            else:
                self.waiting.append(request)
        elif event.event_type == "SERVICE_DONE":
            if self.active.pop(request.request_id, None) is None:
                raise RuntimeError(f"Request {request.request_id} is not in service at {self.lp_id}")
            if now >= self.config.warmup:
                self.completed += 1
                if request.arrivals[self.lp_id] >= self.config.warmup:
                    self.response_samples.append(now - request.arrivals[self.lp_id])
                    self.wait_samples.append(request.starts[self.lp_id] - request.arrivals[self.lp_id])
            if self.waiting:
                self._start(self.waiting.popleft(), now)
            kind = "RESPONSE" if self.next_lp == self.result_lp else "ARRIVAL"
            self.emit(now, self.next_lp, kind, request)
        else:
            raise ValueError(f"Unexpected event type: {event.event_type}")

    def metrics(self) -> dict[str, float | int | None]:
        self._integrate(self.config.duration)
        observed = self.config.duration - self.config.warmup
        b_mean = self.area_b / observed
        return {
            "L": (self.area_q + self.area_b) / observed,
            "Lq": self.area_q / observed,
            "W": mean(self.response_samples) if self.response_samples else None,
            "Wq": mean(self.wait_samples) if self.wait_samples else None,
            "X": self.completed / observed,
            "P_block": self.blocked / self.arrivals if self.arrivals else None,
            "U": b_mean / self.servers if self.servers is not None else None,
            "B_mean": b_mean,
            "arrivals": self.arrivals,
            "completed": self.completed,
            "blocked": self.blocked,
            "unfinished": len(self.active) + len(self.waiting),
        }
