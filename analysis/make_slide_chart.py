"""Two-panel figure for the results slide: latency and throughput, pass-through vs anomaly job.

Usage: python analysis/make_slide_chart.py analysis/results/summary analysis/results/summary/slide5_results.png
"""
import csv
import statistics
import sys
from collections import defaultdict

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

SUMMARY, OUT = sys.argv[1], sys.argv[2]
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"
COLOR = {"passthrough": "#257de0", "maria": "#f47230"}
NAME = {"passthrough": "Pass-through (no computation)", "maria": "Anomaly job (sliding windows)"}


def load(path):
    with open(path) as f:
        return list(csv.DictReader(f))


lat = defaultdict(list)   # (job, rate) -> p50 per repeat, parallelism 1
for r in load(f"{SUMMARY}/latency_runs.csv"):
    if r["parallelism"] == "1":
        lat[(r["job"], int(r["rate"]))].append(float(r["p50"]))

thr = defaultdict(list)   # (job, rate) -> output rate, parallelism 4, throughput experiments
for r in load(f"{SUMMARY}/throughput_runs.csv"):
    if r["mode"] == "throughput" and r["parallelism"] == "4":
        thr[(r["job"], int(r["rate"]))].append(float(r["out_rate"]))

plt.rcParams.update({"font.family": "Arial", "font.size": 13, "text.color": INK,
                     "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2})
fig, (a1, a2) = plt.subplots(1, 2, figsize=(13, 5.2), dpi=200)

for ax in (a1, a2):
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    for s in ("left", "bottom"):
        ax.spines[s].set_color("#bbbbbb")
    ax.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)

# Left: median latency against input rate (log y: the two jobs differ ~35x)
rates = [500, 2000, 8000]
for job in ("passthrough", "maria"):
    ys = [statistics.median(lat[(job, x)]) for x in rates]
    a1.plot(rates, ys, color=COLOR[job], linewidth=2.2, marker="o", markersize=8,
            markeredgecolor="white", markeredgewidth=2)
    for x, y in zip(rates, ys):
        a1.annotate(f"{y:.0f} ms" if y >= 10 else f"{y:.1f} ms", (x, y), textcoords="offset points",
                    xytext=(0, 11), ha="center", fontsize=11.5, color=INK)
a1.set_xscale("log")
a1.set_yscale("log")
a1.set_xticks(rates, ["500", "2,000", "8,000"])
a1.set_yticks([2, 5, 10, 20, 50, 100, 200, 500], ["2", "5", "10", "20", "50", "100", "200", "500"])
a1.minorticks_off()
a1.set_ylim(2, 600)
a1.set_xlim(350, 11500)
a1.set_xlabel("Input rate (messages/second)")
a1.set_ylabel("Median end-to-end latency (ms, log scale)")
a1.set_title("Latency (parallelism 1, warm-up dropped)", loc="left", fontsize=14, color=INK)
a1.text(8000, 2.9, NAME["passthrough"], color=INK, ha="right", fontsize=11.5)
a1.text(8000, 340, NAME["maria"], color=INK, ha="right", fontsize=11.5)

# Right: output rate achieved against target input rate
a2.plot([0, 210000], [0, 210000], linestyle="--", color="#b5b5b5", linewidth=1.2)
a2.text(100000, 68000, "output = input", color=INK2, fontsize=11)
for job in ("passthrough", "maria"):
    xs = sorted(x for (j, x) in thr if j == job)
    ys = [statistics.median(thr[(job, x)]) for x in xs]
    a2.plot(xs, ys, color=COLOR[job], linewidth=2.2, marker="o", markersize=8,
            markeredgecolor="white", markeredgewidth=2)
    end_y = ys[-1]
    a2.annotate(f"{end_y/1000:.0f}k", (xs[-1], end_y), textcoords="offset points",
                xytext=(10, -4), fontsize=11.5, color=INK)
a2.text(95000, 12000, "Anomaly job caps at ~50k msg/s\n(same at parallelism 1, 2 and 4)",
        fontsize=11.5, color=INK)
a2.text(12000, 180000, "Pass-through keeps up\nat 200k msg/s", fontsize=11.5, color=INK)
a2.set_xlim(0, 225000)
a2.set_ylim(0, 225000)
ticks = [0, 50000, 100000, 150000, 200000]
a2.set_xticks(ticks, ["0", "50k", "100k", "150k", "200k"])
a2.set_yticks(ticks, ["0", "50k", "100k", "150k", "200k"])
a2.set_xlabel("Target input rate (messages/second)")
a2.set_ylabel("Output rate achieved (messages/second)")
a2.set_title("Throughput (parallelism 4)", loc="left", fontsize=14, color=INK)

handles = [plt.Line2D([], [], color=COLOR[j], linewidth=2.2, marker="o", markersize=8,
                      markeredgecolor="white", markeredgewidth=2) for j in ("passthrough", "maria")]
fig.legend(handles, [NAME["passthrough"], NAME["maria"]], loc="lower center", ncol=2,
           frameon=False, fontsize=12.5, bbox_to_anchor=(0.5, -0.01))
fig.tight_layout(rect=(0, 0.07, 1, 1), w_pad=4)
fig.savefig(OUT, facecolor="white")
print("wrote", OUT)
