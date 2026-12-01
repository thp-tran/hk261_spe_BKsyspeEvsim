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
from models.queueing import normalize_metrics
from scenarios.course_registration_network import FALLBACK_CAPACITY, NetworkConfig, run_once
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
    alpha, mu, c2 = config.arrival_rate, config.service_rate, config.gateway_servers
    p23 = config.main_probability
    unlimited = config.unlimited_buffers
    s1 = queue_theory(alpha, mu, None, None)
    s2 = queue_theory(s1["X"], mu, c2, None if unlimited else c2)
    s3 = queue_theory(p23 * s2["X"], mu, config.c, None if unlimited else config.capacity)
    s4 = queue_theory((1 - p23) * s2["X"], mu, 1, None if unlimited else FALLBACK_CAPACITY)
    s5 = queue_theory(s3["X"] + s4["X"], mu, 1, None)
    s6 = queue_theory(s5["X"], mu, 1, None)
    stations = [s1, s2, s3, s4, s5, s6]
    network = {key: sum(row[key] for row in stations) for key in ("E[n]", "E[n_q]", "E[n_s]")}
    network["E[r_all]"] = network["E[n]"] / alpha
    for key in ("E[r]", "E[w]"):
        worker_mean = sum(row["X"] * row[key] for row in (s3, s4) if row["X"] > 0) / s5["X"]
        network[key] = s1[key] + s2[key] + worker_mean + s5[key] + s6[key]
    network.update(X=s6["X"], P_loss=1 - s6["X"] / alpha)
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
        keys = ("lambda_i", "E[n]", "E[r]", "U") if config.unlimited_buffers else (
            "lambda_i", "E[n]", "E[r]", "X", "P_block", "U",
        )
        samples = []
        for run in runs:
            metrics = normalize_metrics(run["stages"][station], station=True)
            observed = run["config"]["duration"] - run["config"]["warmup"]
            samples.append({**metrics, "lambda_i": metrics["arrivals"] / observed})
        rows.extend(compare(station, theory, samples, keys, "exact" if exact else "decomposition"))
    keys = ("E[n]", "E[r]", "X", "P_loss") if config.unlimited_buffers else ("E[r]", "X", "P_loss")
    network_samples = [normalize_metrics(run["network"]) for run in runs]
    rows.extend(compare("Network", total, network_samples, keys,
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
        keys = ("E[n]", "E[r]", "X", "P_block") if capacity is not None else ("E[n]", "E[r]", "X")
        samples = [normalize_metrics(run["metrics"], station=True) for run in groups[name]]
        rows.extend(compare(name, theory, samples, keys, "exact"))
    return rows


def _print_comparison(title: str, rows: list[dict]) -> None:
    print(f"\n{title}")
    print(f"{'Case':30} {'Metric':>12} {'Theory':>10} {'Mean':>10} {'95% confidence interval':>25}")
    for row in rows:
        estimate = f"{row['mean']:.6g}" if row["mean"] is not None else "n/a"
        interval = row["ci95"]
        interval_text = f"[{interval[0]:.6g}, {interval[1]:.6g}]" if interval else "n/a"
        print(f"{row['case']:30} {row['metric']:>12} {row['theory']:>10.6g} {estimate:>10} {interval_text:>25}")
    exact = [row for row in rows if row["method"] == "exact"]
    within_interval = sum(row["in_interval"] is True for row in exact)
    print(f"{within_interval}/{len(exact)} exact reference values within the 95% intervals")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duration", type=float, default=1000)
    parser.add_argument("--warmup", type=float, default=100)
    parser.add_argument("--replications", type=int, default=30)
    parser.add_argument("--seed", type=int, default=2026)
    parser.add_argument("--jobs", type=int, default=1)
    parser.add_argument("--study-results", type=Path, default=Path("results/course_registration_study.json"))
    parser.add_argument("--follow-up-duration", type=float,
                        help="Run Table 8 cases outside their intervals again for this duration")
    args = parser.parse_args()
    if not math.isfinite(args.duration) or not 0 <= args.warmup < args.duration:
        parser.error("Require a finite duration and 0 <= warmup < duration")
    if args.replications < 2 or args.jobs < 1:
        parser.error("Use at least two replications and one job")
    follow_up_duration = args.follow_up_duration
    if follow_up_duration is not None and (not math.isfinite(follow_up_duration) or follow_up_duration <= args.duration):
        parser.error("The follow-up duration must be finite and greater than the initial duration")

    baseline = baseline_runs(args.study_results)
    jackson = NetworkConfig(unlimited_buffers=True)
    groups = run_reference_groups({**REFERENCES, "Jackson": jackson}, args.duration, args.warmup,
                                  args.replications, args.seed, args.jobs)
    standalone_rows = compare_standalone(groups)
    _print_comparison("Table 3 (baseline network)", compare_network(NetworkConfig(), baseline))
    _print_comparison("Table 8 (standalone queues)", standalone_rows)
    _print_comparison("Table 9 (Jackson network)", compare_network(jackson, groups["Jackson"]))

    if follow_up_duration is not None:
        missed = {row["case"] for row in standalone_rows if row["in_interval"] is False}
        selected = {name: config for name, config in REFERENCES.items() if name in missed}
        if selected:
            follow_up = run_reference_groups(selected, follow_up_duration, args.warmup,
                                             args.replications, args.seed + 1, args.jobs)
            _print_comparison("Table 8 follow-up", compare_standalone(follow_up))
        else:
            print("All Table 8 reference values are already within their intervals")


if __name__ == "__main__":
    main()
