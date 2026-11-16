"""Six-station course registration queueing network.

Run with ``python -m scenarios.course_registration_network``. All times are
simulation-time units; no wall-clock sleeping models service.
"""

from __future__ import annotations

import argparse
from collections import deque
from dataclasses import dataclass, field, replace
import json
import math
import random
from statistics import mean, stdev
from typing import Any

from bkitevsim.core import Event, BkSysCoLogicalProcess, BkSysCoEventLoop


SOURCE, NETWORK, GATEWAY, ROUTER, MAIN, FALLBACK, DATABASE, AUDIT, SINK = range(9)
STATIONS = (NETWORK, GATEWAY, MAIN, FALLBACK, DATABASE, AUDIT)
NAMES = {
    NETWORK: "S1 Network (M/M/inf)",
    GATEWAY: "S2 Gateway (M/M/n/n)",
    MAIN: "S3 Main pool (M/M/c/K)",
    FALLBACK: "S4 Fallback (M/M/1/K)",
    DATABASE: "S5 Database (M/M/c)",
    AUDIT: "S6 Audit logger (M/M/1)",
}


@dataclass(frozen=True)
class NetworkConfig:
    arrival_rate: float = 8.0
    service_rate: float = 10.0
    c: int = 1
    capacity: int = 10
    gateway_servers: int = 4
    main_probability: float = 0.8
    duration: float = 1000.0
    warmup: float = 100.0
    seed: int = 42

    def __post_init__(self) -> None:
        if self.arrival_rate <= 0 or self.service_rate <= 0:
            raise ValueError("Arrival and service rates must be positive")
        if self.c < 1 or self.gateway_servers < 1 or self.capacity < self.c:
            raise ValueError("Require c >= 1, n >= 1, and K >= c")
        if not 0 <= self.main_probability <= 1:
            raise ValueError("Main routing probability must be in [0, 1]")
        if not 0 <= self.warmup < self.duration:
            raise ValueError("Require 0 <= warmup < duration")


@dataclass
class Request:
    request_id: int
    created_at: float
    arrivals: dict[int, float] = field(default_factory=dict)
    starts: dict[int, float] = field(default_factory=dict)
    total_wait: float = 0.0


class NetworkLP(BkSysCoLogicalProcess):
    """Event-driven LP; the coroutine only keeps the LP alive until the horizon."""

    async def coroutine_run(self) -> None:
        await self.wait_until(self._event_loop.end_time)

    def emit(self, when: float, receiver: int, kind: str, payload: Any = None) -> None:
        self.send_event(Event(when, self.lp_id, receiver, kind, payload))


class RequestSource(NetworkLP):
    def __init__(self, config: NetworkConfig):
        super().__init__(SOURCE)
        self.config = config
        self.rng = random.Random(config.seed)
        self.next_id = 0
        self.observed_arrivals = 0

    async def coroutine_run(self) -> None:
        first = self.rng.expovariate(self.config.arrival_rate)
        if first <= self.config.duration:
            self.emit(first, SOURCE, "GENERATE")
        await super().coroutine_run()

    def handle_event(self, event: Event) -> None:
        now = event.timestamp
        self.next_id += 1
        request = Request(self.next_id, now)
        if now >= self.config.warmup:
            self.observed_arrivals += 1
        self.emit(now, NETWORK, "ARRIVAL", request)
        next_time = now + self.rng.expovariate(self.config.arrival_rate)
        if next_time <= self.config.duration:
            self.emit(next_time, SOURCE, "GENERATE")


class QueueStation(NetworkLP):
    def __init__(
        self,
        lp_id: int,
        servers: int | None,
        capacity: int | None,
        service_rate: float,
        next_lp: int,
        config: NetworkConfig,
    ):
        super().__init__(lp_id)
        self.servers = servers  # None means infinitely many servers.
        self.capacity = capacity  # Includes both service and waiting places.
        self.service_rate = service_rate
        self.next_lp = next_lp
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
                self.emit(now, SINK, "REJECT", (request, self.lp_id))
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
            self.emit(now, self.next_lp, "ARRIVAL" if self.next_lp != SINK else "RESPONSE", request)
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


class Router(NetworkLP):
    def __init__(self, config: NetworkConfig):
        super().__init__(ROUTER)
        self.config = config
        self.rng = random.Random(config.seed + 1009 * ROUTER)

    def handle_event(self, event: Event) -> None:
        target = MAIN if self.rng.random() < self.config.main_probability else FALLBACK
        self.emit(event.timestamp, target, "ARRIVAL", event.payload)


class ResultSink(NetworkLP):
    def __init__(self, config: NetworkConfig):
        super().__init__(SINK)
        self.config = config
        self.completed = 0
        self.blocked = 0
        self.response_samples: list[float] = []
        self.wait_samples: list[float] = []
        self.blocked_by_station: dict[int, int] = {}

    def handle_event(self, event: Event) -> None:
        if event.event_type == "REJECT":
            request, station = event.payload
            if request.created_at >= self.config.warmup:
                self.blocked += 1
                self.blocked_by_station[station] = self.blocked_by_station.get(station, 0) + 1
        elif event.event_type == "RESPONSE":
            request = event.payload
            if event.timestamp >= self.config.warmup:
                self.completed += 1
                if request.created_at >= self.config.warmup:
                    self.response_samples.append(event.timestamp - request.created_at)
                    self.wait_samples.append(request.total_wait)
        else:
            raise ValueError(f"Unexpected result event: {event.event_type}")


def run_once(config: NetworkConfig) -> dict[str, Any]:
    """Run one replication and return stage and end-to-end metrics."""
    loop = BkSysCoEventLoop(end_time=config.duration, bucket_width=0.1)
    source = RequestSource(config)
    sink = ResultSink(config)
    stations = {
        NETWORK: QueueStation(NETWORK, None, None, config.service_rate, GATEWAY, config),
        GATEWAY: QueueStation(GATEWAY, config.gateway_servers, config.gateway_servers, config.service_rate, ROUTER, config),
        MAIN: QueueStation(MAIN, config.c, config.capacity, config.service_rate, DATABASE, config),
        FALLBACK: QueueStation(FALLBACK, 1, config.capacity, config.service_rate, DATABASE, config),
        DATABASE: QueueStation(DATABASE, config.c, None, config.service_rate, AUDIT, config),
        AUDIT: QueueStation(AUDIT, 1, None, config.service_rate, SINK, config),
    }
    for lp in (source, *stations.values(), Router(config), sink):
        loop.register_lp(lp)
        lp.set_event_loop(loop)
    event_stats = loop.run()
    stage_results = {NAMES[k]: station.metrics() for k, station in stations.items()}
    observed = config.duration - config.warmup
    finite_servers = config.gateway_servers + config.c + 1 + config.c + 1
    finite_busy = sum(stations[k].area_b for k in STATIONS if k != NETWORK)
    total_l = sum(value["L"] for value in stage_results.values())
    total_lq = sum(value["Lq"] for value in stage_results.values())
    total_b = sum(value["B_mean"] for value in stage_results.values())
    network = {
        "L": total_l,
        "Lq": total_lq,
        "W": mean(sink.response_samples) if sink.response_samples else None,
        "Wq": mean(sink.wait_samples) if sink.wait_samples else None,
        "X": sink.completed / observed,
        "P_block": sink.blocked / source.observed_arrivals if source.observed_arrivals else None,
        "U": finite_busy / (observed * finite_servers),
        "B_mean": total_b,
        "arrivals": source.observed_arrivals,
        "completed": sink.completed,
        "blocked": sink.blocked,
        "unfinished": sum(len(s.active) + len(s.waiting) for s in stations.values()),
    }
    return {
        "config": vars(config),
        "network": network,
        "stages": stage_results,
        "blocked_by_station": {NAMES[k]: v for k, v in sink.blocked_by_station.items()},
        "events_processed": event_stats["events_processed"],
    }


def run_replications(config: NetworkConfig, count: int) -> dict[str, Any]:
    """Report mean metrics and 95% normal-approximation intervals across seeds."""
    if count < 1:
        raise ValueError("replications must be positive")
    runs = [run_once(replace(config, seed=config.seed + i)) for i in range(count)]
    keys = ("L", "Lq", "W", "Wq", "X", "P_block", "U", "B_mean")

    def aggregate(rows: list[dict[str, Any]]) -> dict[str, float | None]:
        return {
            key: mean(values) if (values := [row[key] for row in rows if row[key] is not None]) else None
            for key in keys
        }

    network = aggregate([run["network"] for run in runs])
    stages = {name: aggregate([run["stages"][name] for run in runs]) for name in runs[0]["stages"]}
    intervals = {}
    for key in ("W", "X", "P_block"):
        values = [run["network"][key] for run in runs if run["network"][key] is not None]
        intervals[key] = 1.96 * stdev(values) / math.sqrt(len(values)) if len(values) > 1 else None
    return {"config": vars(config), "replications": count, "network": network, "stages": stages, "network_95pct_halfwidth": intervals}


def _format_metric(value: float | None) -> str:
    return "n/a" if value is None else f"{value:.4f}"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lambda-rate", type=float, default=8.0)
    parser.add_argument("--mu", type=float, default=10.0)
    parser.add_argument("--c", type=int, default=1)
    parser.add_argument("--K", type=int, default=10)
    parser.add_argument("--n", type=int, default=4, help="Gateway servers (assumption)")
    parser.add_argument("--p", type=float, default=0.8, help="Probability of main-pool route (assumption)")
    parser.add_argument("--duration", type=float, default=1000.0)
    parser.add_argument("--warmup", type=float, default=100.0)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--replications", type=int, default=1)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    config = NetworkConfig(args.lambda_rate, args.mu, args.c, args.K, args.n, args.p, args.duration, args.warmup, args.seed)
    result = run_once(config) if args.replications == 1 else run_replications(config, args.replications)
    if args.json:
        print(json.dumps(result, indent=2))
        return
    print(f"Configuration: c={config.c}, K={config.capacity}, lambda={config.arrival_rate}, mu={config.service_rate}; "
          f"assumptions n={config.gateway_servers}, p={config.main_probability}")
    print(f"Observation: [{config.warmup}, {config.duration}], replications={args.replications}")
    print(f"{'Scope':31} {'L':>8} {'Lq':>8} {'W':>8} {'Wq':>8} {'X':>8} {'P_block':>9} {'U':>8} {'B_mean':>8}")
    for name, row in (("Network", result["network"]), *result["stages"].items()):
        print(f"{name:31} " + " ".join(f"{_format_metric(row[key]):>8}" for key in ("L", "Lq", "W", "Wq", "X", "P_block", "U", "B_mean")))
    if args.replications > 1:
        print("Network 95% CI half-widths: " + ", ".join(
            f"{key}={_format_metric(value)}" for key, value in result["network_95pct_halfwidth"].items()
        ))
    print("U for Network is finite-worker utilization (S2-S6); B_mean includes S1-S6.")


if __name__ == "__main__":
    main()
