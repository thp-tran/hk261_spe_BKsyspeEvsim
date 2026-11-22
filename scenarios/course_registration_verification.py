"""Compare the simulation results with Tables 3, 8, and 9 of Phase 1."""

from __future__ import annotations

import argparse
from concurrent.futures import ProcessPoolExecutor
from contextlib import nullcontext
from dataclasses import replace
import json
import math
from pathlib import Path
import random
from statistics import mean, stdev
from typing import Any

from models.queue_theory import queue_theory
from scenarios.course_registration_network import FALLBACK_CAPACITY, NetworkConfig, run_once
from scenarios.course_registration_study import write_results
from scenarios.single_queue import QueueConfig, run_queue


REFERENCES = {
    "M/M/1": QueueConfig(model="mm1"),
    "M/M/1/10": QueueConfig(model="mm1k", capacity=10),
    "M/M/inf": QueueConfig(model="mminf"),
    "M/M/4/4": QueueConfig(model="mmnn", n=4),
    "M/M/2": QueueConfig(model="mmc", c=2),
    "M/M/2/10": QueueConfig(model="mmck", c=2, capacity=10),
}


def network_theory(config: NetworkConfig) -> tuple[list[dict], dict]:
    """Pass theoretical admitted rates through the network in routing order."""
    gamma, mu, n = config.arrival_rate, config.service_rate, config.gateway_servers
    unlimited = config.unlimited_buffers
    s1 = queue_theory(gamma, mu, None, None)
    s2 = queue_theory(s1["X"], mu, n, None if unlimited else n)
    s3 = queue_theory(config.main_probability * s2["X"], mu, config.c, None if unlimited else config.capacity)
    s4 = queue_theory((1 - config.main_probability) * s2["X"], mu, 1, None if unlimited else FALLBACK_CAPACITY)
    s5 = queue_theory(s3["X"] + s4["X"], mu, 1, None)
    s6 = queue_theory(s5["X"], mu, 1, None)
    stations = [s1, s2, s3, s4, s5, s6]
    worker_delay = (s3["X"] * s3["W"] + s4["X"] * s4["W"]) / s5["X"]
    network = {"L": sum(row["L"] for row in stations),
               "W": s1["W"] + s2["W"] + worker_delay + s5["W"] + s6["W"],
               "X": s6["X"], "P_block": 1 - s6["X"] / gamma}
    return stations, network


def compare(case: str, reference: dict, samples: list[dict], metrics: tuple[str, ...], method: str) -> list[dict]:
    rows = []
    for key in metrics:
        expected = reference[key]
        if expected is None:
            continue
        values = [sample[key] for sample in samples if sample[key] is not None]
        estimate = mean(values) if values else None
        if len(values) > 1:
            width = 1.96 * stdev(values) / math.sqrt(len(values))
            interval = [estimate - width, estimate + width]
        else:
            interval = None
        rows.append({
            "case": case, "method": method, "metric": key, "theory": expected, "mean": estimate,
            "ci95": interval, "samples": len(values),
            "in_interval": interval[0] <= expected <= interval[1] if interval else None,
            "relative_error": (estimate - expected) / expected if expected and estimate is not None else None,
        })
    return rows


def compare_network(config: NetworkConfig, runs: list[dict]) -> list[dict]:
    references, total = network_theory(config)
    rows = []
    for index, (station, theory) in enumerate(zip(sorted(runs[0]["stages"]), references)):
        exact = config.unlimited_buffers or index < 2
        keys = ("arrival_rate", "L", "W", "U") if config.unlimited_buffers else (
            "arrival_rate", "L", "W", "X", "P_block", "U",
        )
        samples = []
        for run in runs:
            metrics = run["stages"][station]
            observed = run["config"]["duration"] - run["config"]["warmup"]
            samples.append({**metrics, "arrival_rate": metrics["arrivals"] / observed})
        rows.extend(compare(station, theory, samples, keys, "exact" if exact else "decomposition"))
    keys = ("L", "W", "X", "P_block") if config.unlimited_buffers else ("W", "X", "P_block")
    rows.extend(compare("Network", total, [r["network"] for r in runs], keys,
                        "exact" if config.unlimited_buffers else "decomposition"))
    return rows


def baseline_runs(path: Path) -> list[dict[str, Any]]:
    study = json.loads(path.read_text(encoding="utf-8"))
    if not study["complete"]:
        raise ValueError("The baseline study file must be complete")
    for case in study["configurations"]:
        c = case["summary"]["config"]
        if (c["c"], c["capacity"], c["main_probability"], c["arrival_rate"], c["service_rate"], c["gateway_servers"]) == (
            1, 10, 0.8, 8, 10, 4,
        ) and not c.get("unlimited_buffers", False):
            return case["runs"]
    raise ValueError("The study file does not contain the Phase 1 baseline")


def run_reference(config: QueueConfig | NetworkConfig) -> dict[str, Any]:
    return run_queue(config) if isinstance(config, QueueConfig) else run_once(config)


def run_reference_groups(
    references: dict[str, QueueConfig | NetworkConfig], duration: float, warmup: float,
    replications: int, seed: int, jobs: int,
) -> dict[str, list[dict]]:
    count = len(references) * replications
    seeds = iter(random.Random(seed).sample(range(2**52), count))
    tasks = [(name, replace(config, duration=duration, warmup=warmup, seed=next(seeds)))
             for _ in range(replications) for name, config in references.items()]
    groups = {name: [] for name in references}
    pool = ProcessPoolExecutor(max_workers=min(jobs, count, 61)) if jobs > 1 else nullcontext()
    print(f"Running {count} reference replications", flush=True)
    with pool as executor:
        configs = (config for _, config in tasks)
        completed = executor.map(run_reference, configs) if executor else map(run_reference, configs)
        for index, ((name, _), run) in enumerate(zip(tasks, completed), 1):
            groups[name].append(run)
            if index % replications == 0:
                print(f"Completed {index}/{count} reference replications", flush=True)
    return groups


def compare_standalone(groups: dict[str, list[dict]]) -> list[dict]:
    rows = []
    for name, config in REFERENCES.items():
        if name not in groups:
            continue
        servers, capacity = config.limits
        theory = queue_theory(config.arrival_rate, config.service_rate, servers, capacity)
        keys = ("L", "W", "X", "P_block") if capacity is not None else ("L", "W", "X")
        rows.extend(compare(name, theory, [r["metrics"] for r in groups[name]], keys, "exact"))
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duration", type=float, default=1000)
    parser.add_argument("--warmup", type=float, default=100)
    parser.add_argument("--replications", type=int, default=30)
    parser.add_argument("--seed", type=int, default=2026)
    parser.add_argument("--jobs", type=int, default=1)
    parser.add_argument("--study-results", type=Path, default=Path("results/course_registration_study.json"))
    parser.add_argument("--output", type=Path, default=Path("results/course_registration_verification.json"))
    parser.add_argument("--follow-up-duration", type=float,
                        help="Extend the saved verification with longer runs for Table 8 cases outside their intervals")
    args = parser.parse_args()
    duration = args.duration if args.follow_up_duration is None else args.follow_up_duration
    if not math.isfinite(duration) or not 0 <= args.warmup < duration:
        parser.error("Require a finite duration and 0 <= warmup < duration")
    if args.replications < 2 or args.jobs < 1:
        parser.error("Use at least two replications and one job")

    settings = {"duration": duration, "warmup": args.warmup, "replications": args.replications,
                "seed": args.seed, "ci_method": "normal approximation"}
    if args.follow_up_duration is not None:
        if not args.output.is_file():
            parser.error("Run the initial verification before requesting a follow-up")
        results = json.loads(args.output.read_text(encoding="utf-8"))
        original = results["reference_settings"]
        if duration <= original["duration"] or abs(args.seed) == abs(original["seed"]):
            parser.error("Use a longer duration and a different seed for the follow-up")
        missed = {row["case"] for row in results["tables"]["8"] if row["in_interval"] is False}
        selected = {name: config for name, config in REFERENCES.items() if name in missed}
        if not selected:
            print("All Table 8 reference values are already within their intervals")
            return
        groups = run_reference_groups(selected, duration, args.warmup, args.replications, args.seed, args.jobs)
        rows = compare_standalone(groups)
        results["follow_up"] = {"settings": settings, "rows": rows, "runs": groups}
        write_results(args.output, results)
        print(f"Follow-up: {sum(row['in_interval'] is True for row in rows)}/{len(rows)} values in 95% intervals")
        return

    baseline = baseline_runs(args.study_results)
    jackson = NetworkConfig(unlimited_buffers=True)
    groups = run_reference_groups({**REFERENCES, "Jackson": jackson}, duration, args.warmup,
                                  args.replications, args.seed, args.jobs)
    tables = {"3": compare_network(NetworkConfig(), baseline), "8": compare_standalone(groups),
              "9": compare_network(jackson, groups["Jackson"])}
    write_results(args.output, {
        "reference_settings": {**settings, "baseline_source": str(args.study_results)},
        "tables": tables, "reference_runs": groups,
    })
    for number, rows in tables.items():
        exact = [row for row in rows if row["method"] == "exact"]
        print(f"Table {number}: {sum(row['in_interval'] is True for row in exact)}/{len(exact)} exact values in 95% intervals")
    print(f"Results saved to {args.output}")


if __name__ == "__main__":
    main()
