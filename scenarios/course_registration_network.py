"""Six-station course registration queueing network.

Run with ``python -m scenarios.course_registration_network``. All times are
simulation-time units; no wall-clock sleeping models service.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, replace
import json
import math
from pathlib import Path
import random
from statistics import mean, stdev
from typing import Any, TypedDict

from bkitevsim.core import BkSysCoEventLoop, BkSysFuture, Event
from models.queueing import (
    PoissonSource,
    QueueingLP as NetworkLP,
    QueueStation as FCFSQueueStation,
    Request as Request,
    SERVICE_COMPLETION_PRIORITY as SERVICE_COMPLETION_PRIORITY,
    in_observation_window,
)


SOURCE, NETWORK, GATEWAY, ROUTER, MAIN, FALLBACK, DATABASE, AUDIT, SINK = range(9)
STATIONS = (NETWORK, GATEWAY, MAIN, FALLBACK, DATABASE, AUDIT)
FALLBACK_CAPACITY = 10
NAMES = {
    NETWORK: "S1 Network (M/M/inf)",
    GATEWAY: "S2 Gateway (M/M/n/n)",
    MAIN: "S3 Main pool (M/M/c/K)",
    FALLBACK: "S4 Fallback (M/M/1/K)",
    DATABASE: "S5 Database (M/M/1)",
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
    unlimited_buffers: bool = False

    def __post_init__(self) -> None:
        if self.arrival_rate <= 0 or self.service_rate <= 0:
            raise ValueError("Arrival and service rates must be positive")
        if self.c < 1 or self.gateway_servers < 1 or self.capacity < self.c:
            raise ValueError("Require c >= 1, n >= 1, and K >= c")
        if not 0 <= self.main_probability <= 1:
            raise ValueError("Main routing probability must be in [0, 1]")
        if not 0 <= self.warmup < self.duration:
            raise ValueError("Require 0 <= warmup < duration")


class TraceEntry(TypedDict):
    timestamp: float
    request_id: int
    event: str
    lp_id: int


class RequestSource(PoissonSource):
    def __init__(self, config: NetworkConfig, client: ResultSink):
        super().__init__(SOURCE, NETWORK, config)
        self.client = client

    def _send_arrival(self, now: float) -> Request:
        request = super()._send_arrival(now)
        self.client.register_request(request)
        return request


class QueueStation(FCFSQueueStation):
    def __init__(
        self,
        lp_id: int,
        servers: int | None,
        capacity: int | None,
        service_rate: float,
        next_lp: int,
        config: NetworkConfig,
        *,
        event_log: list[TraceEntry] | None = None,
    ):
        super().__init__(lp_id, servers, capacity, service_rate, next_lp, config, result_lp=SINK)
        self.event_log = event_log

    def handle_event(self, event: Event) -> None:
        if self.event_log is not None:
            self.event_log.append(TraceEntry(timestamp=event.timestamp, request_id=event.payload.request_id,
                                             event=event.event_type, lp_id=self.lp_id))
        super().handle_event(event)

    def _start(self, request: Request, now: float) -> None:
        if self.event_log is not None:
            self.event_log.append(TraceEntry(timestamp=now, request_id=request.request_id,
                                             event="SERVICE_START", lp_id=self.lp_id))
        super()._start(request, now)


class Router(NetworkLP):
    def __init__(self, config: NetworkConfig):
        super().__init__(ROUTER)
        self.config = config
        self.rng = random.Random(config.seed + 1009 * ROUTER)

    def handle_event(self, event: Event) -> None:
        target = MAIN if self.rng.random() < self.config.main_probability else FALLBACK
        self.emit(event.timestamp, target, "ARRIVAL", event.payload)


class ResultSink(NetworkLP):
    def __init__(
        self, config: NetworkConfig, *, collect_response_trace: bool = False, event_log: list[TraceEntry] | None = None,
    ):
        super().__init__(SINK)
        self.config = config
        self.completed = 0
        self.blocked = 0
        self.response_samples: list[float] = []
        self.response_trace: list[tuple[float, float]] | None = [] if collect_response_trace else None
        self.wait_samples: list[float] = []
        self.blocked_by_station: dict[int, int] = {}
        self.event_log = event_log
        self._pending: dict[int, BkSysFuture] = {}
        self._last_registered_id = -1
        self.warmup_population = 0
        self.unfinished = 0

    def register_request(self, request: Request) -> BkSysFuture:
        request_id = request.request_id
        if request_id <= self._last_registered_id:
            raise RuntimeError(f"Duplicate or out-of-order request ID {request_id}")
        future = self._create_future()
        self._pending[request_id] = future
        self._last_registered_id = request_id
        if not in_observation_window(request.created_at, self.config):
            self.warmup_population += 1
        if self.event_log is not None:
            self.event_log.append(TraceEntry(timestamp=request.created_at, request_id=request_id, event="ENTRY", lp_id=SOURCE))
        return future

    async def coroutine_run(self) -> None:
        try:
            await self.wait_until(math.inf)
        finally:
            # The scheduler cancels this task after processing all events at the horizon.
            self.unfinished = len(self._pending)
            for future in self._pending.values():
                future.cancel()
            self._pending.clear()

    def handle_event(self, event: Event) -> None:
        if event.event_type == "REJECT":
            request, station = event.payload
        elif event.event_type == "RESPONSE":
            request, station = event.payload, AUDIT
        else:
            raise ValueError(f"Unexpected result event: {event.event_type}")

        future = self._pending.pop(request.request_id, None)
        if future is None or future.done():
            raise RuntimeError(f"Unexpected or duplicate outcome for request {request.request_id}")
        future.set_result(event)
        if self.event_log is not None:
            self.event_log.append(TraceEntry(timestamp=event.timestamp, request_id=request.request_id,
                                             event=event.event_type, lp_id=station))
        if not in_observation_window(event.timestamp, self.config):
            self.warmup_population -= 1
        elif event.event_type == "REJECT":
            self.blocked += 1
            self.blocked_by_station[station] = self.blocked_by_station.get(station, 0) + 1
        else:
            self.completed += 1
            if in_observation_window(request.created_at, self.config):
                response_time = event.timestamp - request.created_at
                self.response_samples.append(response_time)
                if self.response_trace is not None:
                    self.response_trace.append((request.created_at, response_time))
                self.wait_samples.append(request.total_wait)


def verify_event_log(event_log: list[TraceEntry]) -> dict[str, int]:
    """Check timestamp order and the legal sequence of events for every request."""
    next_stations = {NETWORK: (GATEWAY,), GATEWAY: (MAIN, FALLBACK), MAIN: (DATABASE,),
                     FALLBACK: (DATABASE,), DATABASE: (AUDIT,)}
    latest: dict[int, tuple[str, int]] = {}
    previous_time = 0.0
    completed = rejected = 0
    for entry in event_log:
        now, request_id, kind, lp_id = entry["timestamp"], entry["request_id"], entry["event"], entry["lp_id"]
        if now < previous_time:
            raise RuntimeError(f"Event log timestamp moved backwards at request {request_id}")
        previous_time = now
        previous = latest.get(request_id)
        if kind == "ENTRY":
            valid = previous is None and lp_id == SOURCE
        elif kind == "ARRIVAL":
            if previous == ("ENTRY", SOURCE):
                valid = lp_id == NETWORK
            else:
                valid = (previous is not None and previous[0] == "SERVICE_DONE"
                         and lp_id in next_stations.get(previous[1], ()))
        elif kind == "SERVICE_START":
            valid = previous == ("ARRIVAL", lp_id)
        elif kind == "SERVICE_DONE":
            valid = previous == ("SERVICE_START", lp_id)
        elif kind == "REJECT":
            valid = lp_id in (GATEWAY, MAIN, FALLBACK) and previous == ("ARRIVAL", lp_id)
            rejected += 1
        elif kind == "RESPONSE":
            valid = lp_id == AUDIT and previous == ("SERVICE_DONE", AUDIT)
            completed += 1
        else:
            valid = False
        if not valid:
            raise RuntimeError(f"Invalid event sequence for request {request_id}: {previous} -> {(kind, lp_id)}")
        latest[request_id] = (kind, lp_id)
    return {"requests": len(latest), "completed": completed, "rejected": rejected,
            "unfinished": len(latest) - completed - rejected}


def run_once(
    config: NetworkConfig, *, workers: int = 1, collect_response_trace: bool = False, collect_event_log: bool = False,
) -> dict[str, Any]:
    """Run one replication and return stage and end-to-end metrics."""
    loop = BkSysCoEventLoop(end_time=config.duration, bucket_width=0.1, workers=workers)
    event_log = [] if collect_event_log else None
    sink = ResultSink(config, collect_response_trace=collect_response_trace, event_log=event_log)
    source = RequestSource(config, sink)
    gateway_capacity = None if config.unlimited_buffers else config.gateway_servers
    main_capacity = None if config.unlimited_buffers else config.capacity
    fallback_capacity = None if config.unlimited_buffers else FALLBACK_CAPACITY
    stations = {
        NETWORK: QueueStation(NETWORK, None, None, config.service_rate, GATEWAY, config, event_log=event_log),
        GATEWAY: QueueStation(GATEWAY, config.gateway_servers, gateway_capacity, config.service_rate, ROUTER, config, event_log=event_log),
        MAIN: QueueStation(MAIN, config.c, main_capacity, config.service_rate, DATABASE, config, event_log=event_log),
        FALLBACK: QueueStation(FALLBACK, 1, fallback_capacity, config.service_rate, DATABASE, config, event_log=event_log),
        DATABASE: QueueStation(DATABASE, 1, None, config.service_rate, AUDIT, config, event_log=event_log),
        AUDIT: QueueStation(AUDIT, 1, None, config.service_rate, SINK, config, event_log=event_log),
    }
    for lp in (source, *stations.values(), Router(config), sink):
        loop.register_lp(lp)
    event_stats = loop.run()
    return _build_run_result(
        config, stations, source, sink, events_processed=event_stats["events_processed"], event_log=event_log,
    )


def _build_run_result(
    config: NetworkConfig,
    stations: dict[int, QueueStation],
    source: RequestSource,
    sink: ResultSink,
    *,
    events_processed: int,
    event_log: list[TraceEntry] | None,
) -> dict[str, Any]:
    """Collect replication metrics and verify request counts and any event log."""
    names = NAMES
    if config.unlimited_buffers:
        names = {
            **NAMES,
            GATEWAY: "S2 Gateway (M/M/n)",
            MAIN: "S3 Main pool (M/M/c)",
            FALLBACK: "S4 Fallback (M/M/1)",
        }
    stage_results = {names[k]: station.metrics() for k, station in stations.items()}
    warmup_population = sum(row["warmup_population"] for row in stage_results.values())
    unfinished = sum(row["unfinished"] for row in stage_results.values())
    if (
        warmup_population != sink.warmup_population
        or unfinished != sink.unfinished
        or source.observed_arrivals + warmup_population != sink.completed + sink.blocked + unfinished
    ):
        raise RuntimeError("Network request conservation failed across the observation window")
    observed = config.duration - config.warmup
    finite_servers = sum(station.servers for station in stations.values() if station.servers is not None)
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
        "warmup_population": warmup_population,
        "unfinished": unfinished,
    }
    result = {
        "config": vars(config),
        "network": network,
        "stages": stage_results,
        "blocked_by_station": {NAMES[k]: v for k, v in sink.blocked_by_station.items()},
        "events_processed": events_processed,
    }
    if sink.response_trace is not None:
        result["response_trace"] = sink.response_trace
    if event_log is not None:
        verification = verify_event_log(event_log)
        if verification["requests"] != source.next_id or verification["unfinished"] != unfinished:
            raise RuntimeError("Event log does not match the network request counts")
        result.update(event_log=event_log, trace_verification=verification)
    return result


def run_replications(config: NetworkConfig, count: int, *, workers: int = 1) -> dict[str, Any]:
    """Report mean metrics and 95% normal-approximation intervals across seeds."""
    if count < 1:
        raise ValueError("replications must be positive")
    runs = [run_once(replace(config, seed=config.seed + i), workers=workers) for i in range(count)]
    return summarize_replications(config, runs)


def summarize_replications(config: NetworkConfig, runs: list[dict[str, Any]]) -> dict[str, Any]:
    """Aggregate recorded runs with mean metrics and normal-approximation intervals."""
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
    return {"config": vars(config), "replications": len(runs), "network": network, "stages": stages, "network_95pct_halfwidth": intervals}


def _format_metric(value: float | None) -> str:
    return "n/a" if value is None else f"{value:.4f}"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lambda-rate", type=float, default=8.0)
    parser.add_argument("--mu", type=float, default=10.0)
    parser.add_argument("--c", type=int, default=1, help="Number of servers at S3")
    parser.add_argument("--K", type=int, default=10, help="Total capacity at S3")
    parser.add_argument("--n", type=int, default=4, help="Gateway servers (assumption)")
    parser.add_argument("--p", type=float, default=0.8, help="Probability of main-pool route (assumption)")
    parser.add_argument("--duration", type=float, default=1000.0)
    parser.add_argument("--warmup", type=float, default=100.0)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--replications", type=int, default=1)
    parser.add_argument("--workers", type=int, default=1, help="Workers for causally independent event handlers")
    parser.add_argument("--jackson", action="store_true", help="Use unlimited buffers at S2, S3, and S4")
    parser.add_argument("--event-log", type=Path, help="Write the verified request event log for one run")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    if args.event_log is not None and args.replications != 1:
        parser.error("--event-log requires one replication")
    config = NetworkConfig(args.lambda_rate, args.mu, args.c, args.K, args.n, args.p, args.duration, args.warmup, args.seed,
                           unlimited_buffers=args.jackson)
    if args.replications == 1:
        result = run_once(config, workers=args.workers, collect_event_log=args.event_log is not None)
    else:
        result = run_replications(config, args.replications, workers=args.workers)
    if args.event_log is not None:
        args.event_log.parent.mkdir(parents=True, exist_ok=True)
        processes = {SOURCE: "Source", **{lp_id: name.split(" (")[0] for lp_id, name in NAMES.items()}, SINK: "Client"}
        payload = {"config": vars(config), "logical_processes": processes, "network": result["network"],
                   "verification": result["trace_verification"], "events": result.pop("event_log")}
        args.event_log.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    if args.json:
        print(json.dumps(result, indent=2))
        return
    print(f"Configuration: c={config.c}, K={config.capacity}, lambda={config.arrival_rate}, mu={config.service_rate}; "
          f"assumptions n={config.gateway_servers}, p={config.main_probability}")
    left_bound = "[" if config.warmup == 0 else "("
    print(f"Observation: {left_bound}{config.warmup}, {config.duration}], replications={args.replications}")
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
