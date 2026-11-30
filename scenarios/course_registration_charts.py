"""Draw the factorial study results with error bars and target lines."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from models.queueing import normalize_metrics


def plot_study(study_path: Path, output: Path) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.lines import Line2D
    from matplotlib.ticker import FixedLocator, FormatStrFormatter, NullFormatter

    study = json.loads(study_path.read_text(encoding="utf-8"))
    if not study["complete"]:
        raise ValueError("Use a completed factorial study file")
    design = study["design"]
    factors, targets = design["factors"], design["targets"]
    results = {}
    for item in study["configurations"]:
        summary = item["summary"]
        c = summary["config"]
        results[c["c"], c["capacity"], c["main_probability"]] = {
            section: normalize_metrics(summary[section])
            for section in ("network", "network_95pct_halfwidth")
        }

    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "svg.fonttype": "none",
                         "axes.spines.top": False, "axes.spines.right": False})
    colors = ("#006A71", "#B24D12", "#6B4491")
    markers = ("o", "s", "^")
    response_limit = targets["E[r]_max"] if "E[r]_max" in targets else targets["W_max"]
    metrics = (
        ("E[r]", "Mean response time E[r]\n(time units)", response_limit, 1),
        ("X", "Throughput\n(requests per time unit)", targets["X_min"], 1),
        ("P_loss", "Network loss (%)", targets["P_loss_max"], 100),
    )
    figure, axes = plt.subplots(3, 2, figsize=(10.2, 8.15), sharex=True, sharey="row")
    figure.subplots_adjust(left=0.11, right=0.97, bottom=0.10, top=0.83, hspace=0.30, wspace=0.13)
    figure.suptitle("Course registration network performance", fontsize=20, fontweight="bold", y=0.975, x=0.51)
    figure.text(0.51, 0.924, f"Factorial study means with approximate 95% confidence intervals over {design['replications_per_configuration']} runs per setting",
                ha="center", color="#425466")

    probabilities = factors["p"]
    for row, (key, label, target, scale) in enumerate(metrics):
        for column, servers in enumerate(factors["c"]):
            axis = axes[row, column]
            if row == 0:
                axis.set_title(f"S3 servers c = {servers}", fontsize=12, fontweight="bold", pad=9)
            axis.set_axisbelow(True)
            axis.grid(axis="y", color="#DFE5EA", linewidth=0.65)
            axis.axhline(target * scale, color="#424C55", linestyle="--", linewidth=1.25, zorder=2)
            for capacity, color, marker in zip(factors["K"], colors, markers):
                summaries = [results[servers, capacity, p] for p in probabilities]
                means = [summary["network"][key] * scale for summary in summaries]
                widths = [summary["network_95pct_halfwidth"][key] * scale for summary in summaries]
                axis.errorbar(probabilities, means, yerr=widths, color=color, marker=marker, markersize=5,
                              linewidth=1.45, elinewidth=1, capsize=3, zorder=3)
            if key == "P_loss":
                axis.set_yscale("log")
                axis.yaxis.set_major_locator(FixedLocator([0.5, 1, 2, 4, 8]))
                axis.yaxis.set_major_formatter(FormatStrFormatter("%g"))
                axis.yaxis.set_minor_formatter(NullFormatter())
            axis.set_xticks(probabilities, [f"{value:.1f}" for value in probabilities])
            if column == 0:
                axis.set_ylabel(label)
            if row == len(metrics) - 1:
                axis.set_xlabel("Main-pool routing probability p")

    legend = [Line2D([0], [0], color=color, marker=marker, label=f"K = {capacity}")
              for capacity, color, marker in zip(factors["K"], colors, markers)]
    legend.append(Line2D([0], [0], color="#424C55", linestyle="--", label="Target"))
    figure.legend(handles=legend, loc="upper center", bbox_to_anchor=(0.51, 0.897), ncol=4, frameon=False)
    figure.text(0.11, 0.025, "Loss uses a logarithmic scale. K is the total capacity of the main pool.",
                fontsize=9, color="#425466")
    output.parent.mkdir(parents=True, exist_ok=True)
    figure.savefig(output, dpi=145, facecolor="white")
    plt.close(figure)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--study-results", type=Path, default=Path("results/course_registration_study.json"))
    parser.add_argument("--output", type=Path, default=Path("results/course_registration_study.svg"))
    args = parser.parse_args()
    plot_study(args.study_results, args.output)


if __name__ == "__main__":
    main()
