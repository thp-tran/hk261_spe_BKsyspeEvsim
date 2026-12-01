"""Run and record the Phase 1 factorial study of the registration network."""

from __future__ import annotations

import argparse
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import dataclass, replace
from functools import partial
from itertools import product
import json
import math
from pathlib import Path
import random
from statistics import fmean
from tempfile import NamedTemporaryFile
from typing import Any, Iterator

from models.queueing import normalize_metrics
from scenarios.course_registration_network import NetworkConfig, run_once, summarize_replications


FACTORS = {"c": (1, 2), "K": (5, 10, 20), "p": (0.5, 0.7, 0.8, 0.9)}
TARGETS = {"E[r]_max": 1.35, "X_min": 7.6, "P_loss_max": 0.01}
DEFAULT_WARMUP_FRACTIONS = (0, 0.025, 0.05, 0.1, 0.2)


@dataclass(frozen=True)
class StudyCase:
    config: NetworkConfig
    pilot_seeds: tuple[int, ...]
    replication_seeds: tuple[int, ...]


def study_cases(duration: float, pilot_count: int, replications: int, seed: int) -> list[StudyCase]:
    combinations = list(product(FACTORS["c"], FACTORS["K"], FACTORS["p"]))
    # Give every pilot and measured replication its own reproducible seed.
    seeds = iter(random.Random(seed).sample(range(2**52), len(combinations) * (pilot_count + replications)))
    return [
        StudyCase(
            NetworkConfig(c=c, capacity=capacity, main_probability=p, duration=duration, warmup=0),
            tuple(next(seeds) for _ in range(pilot_count)),
            tuple(next(seeds) for _ in range(replications)),
        )
        for c, capacity, p in combinations
    ]


def select_warmup(
    candidates: tuple[float, ...], means: list[float | None], tolerance: float,
) -> tuple[float, bool]:
    """Choose the earliest cutoff whose later estimates stay near the last usable estimate."""
    available = [(index, value) for index, value in enumerate(means) if value is not None]
    if not available:
        raise ValueError("Pilot estimates require completed requests in every pilot. Increase --duration.")
    last, reference = available[-1]
    for index in range(last):
        if all(value is not None and abs(value - reference) <= tolerance * abs(reference)
               for value in means[index:last + 1]):
            return candidates[index], True
    return candidates[last], False


def evaluate_targets(metrics: dict[str, float | None]) -> dict[str, bool | None]:
    metrics = normalize_metrics(metrics)
    mean_r, x, loss = (metrics[key] for key in ("E[r]", "X", "P_loss"))
    return {
        "E[r]": None if mean_r is None else mean_r <= TARGETS["E[r]_max"],
        "X": None if x is None else x >= TARGETS["X_min"],
        "P_loss": None if loss is None else loss <= TARGETS["P_loss_max"],
    }


def run_case(case: StudyCase, *, candidates: tuple[float, ...], tolerance: float) -> dict[str, Any]:
    estimates = [{"warmup": warmup, "pilots": []} for warmup in candidates]
    for seed in case.pilot_seeds:
        # Reuse each pilot's trace across cutoffs so stability is measured on paired workloads.
        trace = run_once(replace(case.config, seed=seed), collect_response_trace=True)["response_trace"]
        for estimate in estimates:
            cutoff = estimate["warmup"]
            samples = [delay for arrival, delay in trace if cutoff == 0 or arrival > cutoff]
            estimate["pilots"].append({"seed": seed, "samples": len(samples), "E[r]": fmean(samples) if samples else None})

    means = []
    for estimate in estimates:
        values = [pilot["E[r]"] for pilot in estimate["pilots"] if pilot["E[r]"] is not None]
        estimate["E[r]"] = fmean(values) if len(values) == len(case.pilot_seeds) else None
        means.append(estimate["E[r]"])

    warmup, stable = select_warmup(candidates, means, tolerance)
    config = replace(case.config, warmup=warmup, seed=case.replication_seeds[0])
    runs = [run_once(replace(config, seed=seed)) for seed in case.replication_seeds]
    summary = summarize_replications(config, runs)
    grades = evaluate_targets(summary["network"])
    summary["targets_met"] = grades
    summary["all_targets_met"] = None if None in grades.values() else all(grades.values())

    return {
        "warmup_selection": {"chosen": warmup, "stability_met": stable, "candidates": estimates},
        "summary": summary,
        "runs": runs,
    }


def completed_cases(
    cases: list[StudyCase], candidates: tuple[float, ...], tolerance: float, jobs: int,
) -> Iterator[dict[str, Any]]:
    run = partial(run_case, candidates=candidates, tolerance=tolerance)
    if jobs == 1:
        yield from map(run, cases)
        return
    with ProcessPoolExecutor(max_workers=min(jobs, len(cases))) as executor:
        for future in as_completed([executor.submit(run, case) for case in cases]):
            yield future.result()


def write_results(output: Path, results: dict[str, Any]) -> None:
    """Replace the last checkpoint only after the new report has been written."""
    output.parent.mkdir(parents=True, exist_ok=True)
    stream = NamedTemporaryFile(mode="w", encoding="utf-8", dir=output.parent, delete=False)
    temporary_path = Path(stream.name)
    try:
        with stream:
            json.dump(results, stream, indent=2, allow_nan=False)
            stream.write("\n")
        temporary_path.replace(output)
    finally:
        temporary_path.unlink(missing_ok=True)


def _case_order(result: dict[str, Any]) -> tuple[int, int, float]:
    config = result["summary"]["config"]
    return config["c"], config["capacity"], config["main_probability"]


def print_simulation_table(results: list[dict[str, Any]], replications: int) -> None:
    """Print one row of simulated network means per factorial configuration."""
    print(f"\nSimulation results ({replications} runs per configuration)")
    print(f"{'c':>2} {'K':>3} {'p':>4} {'E[r]':>10} {'X':>10} {'P_loss':>10}")
    for result in sorted(results, key=_case_order):
        c, capacity, p = _case_order(result)
        network = result["summary"]["network"]
        mean_r, x, loss = (network[key] for key in ("E[r]", "X", "P_loss"))
        response_text = "n/a" if mean_r is None else f"{mean_r:.4f}"
        loss_text = "n/a" if loss is None else f"{loss:.3%}"
        print(f"{c:>2} {capacity:>3} {p:>4.1f} {response_text:>10} {x:>10.4f} {loss_text:>10}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duration", type=float, default=1000.0)
    parser.add_argument("--replications", type=int, default=30)
    parser.add_argument("--pilot-replications", type=int, default=3)
    parser.add_argument("--warmup-candidates", nargs="+", type=float, help="Candidate warm-ups in simulation time units")
    parser.add_argument("--warmup-tolerance", type=float, default=0.02, help="Relative tolerance for pilot means")
    parser.add_argument("--seed", type=int, default=42, help="Seed used to generate the seed of each run")
    parser.add_argument("--jobs", type=int, default=1, help="Configurations to run in parallel processes")
    parser.add_argument("--output", type=Path, default=Path("results/course_registration_study.json"))
    args = parser.parse_args()

    if not math.isfinite(args.duration) or args.duration <= 0:
        parser.error("--duration must be finite and positive")
    if min(args.replications, args.pilot_replications, args.jobs) < 1:
        parser.error("Replication counts and --jobs must be positive")
    if not math.isfinite(args.warmup_tolerance) or args.warmup_tolerance < 0:
        parser.error("--warmup-tolerance must be finite and non-negative")
    candidates = tuple(sorted(set(args.warmup_candidates))) if args.warmup_candidates else tuple(
        args.duration * fraction for fraction in DEFAULT_WARMUP_FRACTIONS
    )
    if len(candidates) < 2 or any(not 0 <= time < args.duration for time in candidates):
        parser.error("Use at least two distinct warm-up candidates in [0, duration)")

    cases = study_cases(args.duration, args.pilot_replications, args.replications, args.seed)
    configs = []
    results = {
        "design": {
            "factors": FACTORS,
            "configurations_expected": len(cases),
            "replications_per_configuration": args.replications,
            "pilot_replications_per_configuration": args.pilot_replications,
            "duration": args.duration,
            "warmup_candidates": candidates,
            "warmup_relative_tolerance": args.warmup_tolerance,
            "seed": args.seed,
            "targets": TARGETS,
        },
        "complete": False,
        "configurations": configs,
    }
    print(f"Configurations: {len(cases)}, measured runs: {len(cases) * args.replications}", flush=True)
    for result in completed_cases(cases, candidates, args.warmup_tolerance, args.jobs):
        configs.append(result)
        configs.sort(key=_case_order)
        results["complete"] = len(configs) == len(cases)
        write_results(args.output, results)

        c, capacity, p = _case_order(result)
        summary = result["summary"]
        network = summary["network"]
        mean_r, x, loss = (network[key] for key in ("E[r]", "X", "P_loss"))
        response_text = "n/a" if mean_r is None else f"{mean_r:.4f}"
        loss_text = "n/a" if loss is None else f"{loss:.3%}"
        status = {True: "PASS", False: "FAIL", None: "n/a"}[summary["all_targets_met"]]
        print(
            f"[{len(configs):2}/{len(cases)}] c={c}, K={capacity}, p={p:.1f}, "
            f"warmup={summary['config']['warmup']:g}, E[r]={response_text}, X={x:.4f}, P_loss={loss_text}, {status}",
            flush=True,
        )
    print_simulation_table(configs, args.replications)
    print(f"Results saved to {args.output}", flush=True)


if __name__ == "__main__":
    main()
