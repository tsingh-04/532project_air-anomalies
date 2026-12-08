#!/usr/bin/env python3
"""
Turns the three producer runs in analysis/results/ into:
  - send_rate.png      actual vs target send rate, one line per preset
  - results_table.md   the numbers for the results slide

    python3 analysis/make_results.py analysis/results   (run_experiments.sh does this)
"""
import csv
import json
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")                     # save to a file, don't open a window
import matplotlib.pyplot as plt           # noqa: E402

PRESETS = ["low", "medium", "high"]


def read_rate_log(path):
    """(seconds, messages per second). The last second is only partly filled, so drop it."""
    with open(path, newline="") as f:
        rows = [(int(r["second"]), int(r["messages_sent"])) for r in csv.DictReader(f)]
    rows = rows[:-1] if len(rows) > 1 else rows
    return [s for s, _ in rows], [n for _, n in rows]


def main(out_dir):
    out = Path(out_dir)
    fig, ax = plt.subplots(figsize=(8, 5))
    table = ["| Preset | Target (msg/s) | Actual (msg/s) | Error | Messages sent | Failed | Partitions used | Order / drop check |",
             "|---|---|---|---|---|---|---|---|"]

    for preset in PRESETS:
        stats = json.loads((out / f"{preset}.json").read_text())
        check = (out / f"{preset}_check.txt").read_text()
        target, actual = stats["target_rate"], stats["actual_rate"]
        partitions = next((line.split(",")[2].split()[0] for line in check.splitlines()
                           if "partitions used" in line), "?")
        result = "PASS" if "PASS" in check else "FAIL"
        table.append(f"| {preset} | {target:,.0f} | {actual:,.1f} | {100 * (actual - target) / target:+.2f}% "
                     f"| {stats['sent']:,} | {stats['failed']} | {partitions} of 4 | {result} |")

        seconds, rates = read_rate_log(out / f"{preset}.csv")
        ax.plot(seconds, rates, marker="o", markersize=3, label=f"{preset}: actual")
        ax.axhline(target, linestyle="--", linewidth=1, color="gray")

    ax.set_xlabel("Time into run (seconds)")
    ax.set_ylabel("Messages sent per second (log scale)")
    ax.set_title("Replay producer: actual vs target send rate (real PurpleAir data)")
    ax.set_yscale("log")                  # the presets are 4x apart
    ax.set_ylim(250, 50000)               # room above the lines for the legend
    ax.grid(True, which="both", alpha=0.3)
    ax.legend(title="Dashed lines = targets (500 / 2,000 / 8,000)", loc="upper right")
    fig.tight_layout()
    fig.savefig(out / "send_rate.png", dpi=200)

    (out / "results_table.md").write_text("\n".join(table) + "\n")
    print("\n".join(table))
    print(f"\nWrote {out / 'send_rate.png'} and {out / 'results_table.md'}")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "analysis/results")
