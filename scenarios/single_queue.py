"""Run the six standalone M/M queueing models on the coroutine event loop."""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
import json
import math
from typing import Any

from bkitevsim.core import BkSysCoEventLoop
from models.queueing import PoissonSource, QueueRunConfig, QueueStation, in_observation_window


CLIENT, STATION = range(2)
MODEL_NAMES = {
    "mm1": "M/M/1",
    "mm1k": "M/M/1/K",
    "mminf": "M/M/inf",
    "mmnn": "M/M/n/n",
    "mmc": "M/M/c",
    "mmck": "M/M/c/K",
}
METRIC_KEYS = ("L", "Lq", "W", "Wq", "X", "P_block", "U", "B_mean")


@dataclass(frozen=True)
class QueueConfig:
    model: str = "mm1"
    arrival_rate: float = 8.0
    service_rate: float = 10.0
    c: int = 2
    n: int = 2
    capacity: int = 10
    duration: float = 1000.0
    warmup: float = 100.0
    seed: int = 42

    def __post_init__(self) -> None:
        if self.model not in MODEL_NAMES:
            raise ValueError(f"Unknown queue model: {self.model!r}")
        if any(not math.isfinite(rate) or rate <= 0 for rate in (self.arrival_rate, self.service_rate)):
            raise ValueError("Arrival and service rates must be finite and positive")
        if min(self.c, self.n, self.capacity) < 1:
            raise ValueError("c, n, and K must be positive")
        if self.model == "mmck" and self.capacity < self.c:
            raise ValueError("M/M/c/K requires K >= c")
        if not math.isfinite(self.duration) or not 0 <= self.warmup < self.duration:
            raise ValueError("Require a finite duration and 0 <= warmup < duration")

    @property
    def limits(self) -> tuple[int | None, int | None]:
        """Return the server count and total capacity for the selected model."""
        return {
            "mm1": (1, None),
            "mm1k": (1, self.capacity),
            "mminf": (None, None),
            "mmnn": (self.n, self.n),
            "mmc": (self.c, None),
            "mmck": (self.c, self.capacity),
        }[self.model]


class QueueClient(PoissonSource):
    """Submit requests and consume completion and rejection notifications."""

    def __init__(self, config: QueueRunConfig):
        super().__init__(CLIENT, STATION, config)
        self.outcomes = {"RESPONSE": 0, "REJECT": 0}

    async def coroutine_run(self) -> None:
        self._schedule_arrival(0.0)
        while True:
            event = await self.wait_for_multiple(("GENERATE", "RESPONSE", "REJECT"))
            if event.event_type == "GENERATE":
                self._send_arrival(event.timestamp)
                self._schedule_arrival(event.timestamp)
            elif in_observation_window(event.timestamp, self.config):
                self.outcomes[event.event_type] += 1


def run_queue(config: QueueConfig) -> dict[str, Any]:
    """Run one queue with a seeded workload and return observation-window metrics."""
    servers, capacity = config.limits
    loop = BkSysCoEventLoop(end_time=config.duration, bucket_width=0.1)
    client = QueueClient(config)
    station = QueueStation(STATION, servers, capacity, config.service_rate, CLIENT, config, result_lp=CLIENT)
    loop.register_lp(client)
    loop.register_lp(station)

    stats = loop.run()

    if (client.observed_arrivals, client.outcomes["RESPONSE"], client.outcomes["REJECT"]) != (
        station.arrivals, station.completed, station.blocked
    ):
        raise RuntimeError("Client and queue disagree on arrivals or request outcomes")
    return {
        "model": MODEL_NAMES[config.model],
        "config": asdict(config),
        "servers": servers,
        "capacity": capacity,
        "metrics": station.metrics(),
        "events_processed": stats["events_processed"],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model", choices=("all", *MODEL_NAMES), default="all")
    parser.add_argument("--lambda-rate", type=float, default=8.0)
    parser.add_argument("--mu", type=float, default=10.0)
    parser.add_argument("--c", type=int, default=2, help="Servers for M/M/c and M/M/c/K")
    parser.add_argument("--n", type=int, default=2, help="Servers and total capacity for M/M/n/n")
    parser.add_argument("--K", type=int, default=10, help="Total capacity for M/M/1/K and M/M/c/K")
    parser.add_argument("--duration", type=float, default=1000.0)
    parser.add_argument("--warmup", type=float, default=100.0)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()

    models = MODEL_NAMES if args.model == "all" else (args.model,)
    try:
        configs = [
            QueueConfig(
                model=model, arrival_rate=args.lambda_rate, service_rate=args.mu, c=args.c, n=args.n,
                capacity=args.K, duration=args.duration, warmup=args.warmup, seed=args.seed,
            )
            for model in models
        ]
    except ValueError as exc:
        parser.error(str(exc))

    results = {config.model: run_queue(config) for config in configs}
    if args.json:
        print(json.dumps(results if args.model == "all" else results[args.model], indent=2))
        return

    left_bound = "[" if args.warmup == 0 else "("
    print(f"Observation window {left_bound}{args.warmup}, {args.duration}] with lambda={args.lambda_rate}, mu={args.mu}")
    print(f"{'Model':12}" + "".join(f"{key:>10}" for key in METRIC_KEYS))
    for result in results.values():
        metrics = (result["metrics"][key] for key in METRIC_KEYS)
        fields = ["n/a" if value is None else f"{value:.4f}" for value in metrics]
        print(f"{result['model']:12}" + "".join(f"{value:>10}" for value in fields))


if __name__ == "__main__":
    main()
