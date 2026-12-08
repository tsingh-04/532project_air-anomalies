"""
Turns the raw grid results from run_grid.py into a summary table and charts.

    python analysis/analyze_results.py                       # reads analysis/results/raw/
    python analysis/analyze_results.py --warmup 10 --out analysis/results/summary

Reads every <raw>/<experiment>/<run>/settings.json and the CSVs next to it, then writes:
  latency_runs.csv, throughput_runs.csv   one row per run
  summary.md                              the tables for the write-up (median and range over repeats)
  latency_vs_rate.png                     p50 and p99 latency against input rate, one line per parallelism
  latency_cdf.png                         latency distribution at the highest latency-grid rate
  throughput.png                          output rate achieved against target rate, one line per parallelism

Definitions (also printed at the top of summary.md):
  - Warm-up: the first --warmup seconds of each run are dropped (JVM warm-up and connection
    set-up make the first ~5 s about 400x slower; see PLAN.md).
  - Latency of a message = time the latency consumer received it - produce_ts_ms.
  - A rate is sustainable for a run if, over the steady part of the run, the output rate is at
    least 98% of the input rate and the backlog grows by less than 1 s worth of input.
  - Maximum sustainable throughput for a parallelism = the highest target rate at which most
    repeats were sustainable.
"""

import argparse, csv, glob, json, os, statistics as st

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# Reference palette, categorical slots 1-3 (validated for any chart form with up to 3 series).
SERIES = {1: "#257de0", 2: "#f47230", 4: "#00b894"}
TEXT, TEXT_2, GRID = "#191919", "#666666", "#e5e5e5"


def parse_args():
    p = argparse.ArgumentParser(description="Summarize run_grid.py results")
    p.add_argument("--raw", default=os.path.join(ROOT, "analysis", "results", "raw"))
    p.add_argument("--out", default=os.path.join(ROOT, "analysis", "results", "summary"))
    p.add_argument("--warmup", type=float, default=10.0, help="Seconds dropped at the start of each run")
    return p.parse_args()


def pct(values, q):
    """q-th percentile (0-100), linear interpolation."""
    v = sorted(values)
    if not v:
        return float("nan")
    k = (len(v) - 1) * q / 100
    lo, hi = int(k), min(int(k) + 1, len(v) - 1)
    return v[lo] + (v[hi] - v[lo]) * (k - lo)


def load_runs(raw):
    runs = []
    for path in sorted(glob.glob(os.path.join(raw, "*", "*", "settings.json"))):
        with open(path) as f:
            s = json.load(f)
        s["dir"] = os.path.dirname(path)
        runs.append(s)
    return runs


# ---------- per-run metrics ----------

def latency_metrics(run, warmup):
    path = os.path.join(run["dir"], "latency.csv")
    if not os.path.exists(path):
        return None
    with open(path, newline="") as f:
        rows = [(float(r["consume_ts_ms"]), float(r["latency_ms"])) for r in csv.DictReader(f)]
    if not rows:
        return None
    start = min(t for t, _ in rows)
    lat = [l for t, l in rows if t - start >= warmup * 1000]
    return {"received": len(rows), "kept": len(lat), "p50": pct(lat, 50), "p95": pct(lat, 95),
            "p99": pct(lat, 99), "max": max(lat) if lat else float("nan"), "latencies": lat}


def throughput_metrics(run, warmup):
    path = os.path.join(run["dir"], "throughput.csv")
    if not os.path.exists(path):
        return None
    with open(path, newline="") as f:
        rows = [r for r in csv.DictReader(f)]
    if len(rows) < 3:
        return None
    t = [int(r["timestamp_ms"]) / 1000 for r in rows]
    in_tot = [int(r["input_total_messages"]) for r in rows]
    backlog = [int(r["backlog"]) for r in rows]
    in_rate = [float(r["input_throughput"]) if r["input_throughput"] else None for r in rows]
    out_rate = [float(r["output_throughput"]) if r["output_throughput"] else None for r in rows]
    busy = [float(r["flink_busy_time"]) for r in rows
            if r["flink_busy_time"] not in ("", "nan") and float(r["flink_busy_time"]) == float(r["flink_busy_time"])]

    # The producer's active period: from the first sample where input grew to the last one.
    grew = [i for i in range(1, len(rows)) if in_tot[i] > in_tot[i - 1]]
    if not grew:
        return None
    first, last = grew[0], grew[-1]
    t0 = t[first - 1]
    # Steady part: after the warm-up, and not the last (partial) second of production.
    steady = [i for i in range(first, last) if t[i] - t0 >= warmup and in_rate[i] is not None]
    if len(steady) < 3:
        return None
    rate = run["rate"]
    med_in = st.median(in_rate[i] for i in steady)
    med_out = st.median(out_rate[i] for i in steady)
    growth = backlog[steady[-1]] - backlog[steady[0]]
    span = t[steady[-1]] - t[steady[0]]
    sustainable = med_out >= 0.98 * med_in and growth < med_in   # < 1 s of input over the window
    # How long after the producer stopped the backlog was back near zero (None = never in this run).
    drain = next((t[i] - t[last] for i in range(last, len(rows)) if abs(backlog[i]) <= 2000), None)
    return {"in_rate": med_in, "out_rate": med_out, "backlog_growth": growth,
            "backlog_growth_per_s": growth / span if span else 0, "max_backlog": max(backlog),
            "sustainable": sustainable, "producer_ok": med_in >= 0.95 * rate,
            "drain_s": drain, "busy_max": max(busy) if busy else None}


# ---------- aggregation ----------

def group(rows, keys):
    out = {}
    for r in rows:
        out.setdefault(tuple(r[k] for k in keys), []).append(r)
    return out


def med_range(values, fmt="{:,.1f}"):
    v = [x for x in values if x == x]
    if not v:
        return "n/a"
    if len(v) == 1:
        return fmt.format(v[0])
    return f"{fmt.format(st.median(v))} ({fmt.format(min(v))}–{fmt.format(max(v))})"


def style(ax):
    ax.grid(True, which="major", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color("#bbbbbb")
    ax.tick_params(colors=TEXT_2, labelsize=9)
    ax.xaxis.label.set_color(TEXT_2)
    ax.yaxis.label.set_color(TEXT_2)


def label_line_end(ax, x, y, text):
    ax.annotate(text, (x, y), xytext=(6, 0), textcoords="offset points", va="center",
                fontsize=9, color=TEXT)


def main():
    args = parse_args()
    os.makedirs(args.out, exist_ok=True)
    runs = load_runs(args.raw)
    lat_rows, tp_rows = [], []

    for run in runs:
        base = {k: run[k] for k in ("experiment", "job", "mode", "rate", "parallelism", "partitions", "repeat")}
        base["verify"] = run.get("verify")
        if run["mode"] == "latency":
            m = latency_metrics(run, args.warmup)
            if m:
                lat_rows.append({**base, **m})
        m = throughput_metrics(run, args.warmup)
        if m:
            tp_rows.append({**base, **m})

    # ---------- per-run CSVs ----------
    lat_fields = ["experiment", "job", "rate", "parallelism", "partitions", "repeat", "verify",
                  "received", "kept", "p50", "p95", "p99", "max"]
    with open(os.path.join(args.out, "latency_runs.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=lat_fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(sorted(lat_rows, key=lambda r: (r["experiment"], r["parallelism"], r["rate"], r["repeat"])))
    tp_fields = ["experiment", "job", "mode", "rate", "parallelism", "partitions", "repeat", "in_rate",
                 "out_rate", "backlog_growth", "backlog_growth_per_s", "max_backlog", "sustainable",
                 "producer_ok", "drain_s", "busy_max"]
    with open(os.path.join(args.out, "throughput_runs.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=tp_fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(sorted(tp_rows, key=lambda r: (r["experiment"], r["parallelism"], r["rate"], r["repeat"])))

    md = ["# Results summary", "",
          f"Warm-up dropped: first {args.warmup:g} s of every run. Values are the median over repeats,",
          "with the range (min–max) in brackets. Latency in ms; rates in messages/second.", ""]

    # ---------- latency table + charts ----------
    lat_groups = group(lat_rows, ["experiment", "parallelism", "rate"])
    for exp in sorted({r["experiment"] for r in lat_rows}):
        md += [f"## Latency: {exp}", "",
               "| Parallelism | Rate | Repeats | p50 | p95 | p99 | max | Drop/order check |",
               "|---|---|---|---|---|---|---|---|"]
        for (e, p, rate), rs in sorted(lat_groups.items()):
            if e != exp:
                continue
            checks = [r["verify"] for r in rs]
            check = "PASS" if all(c == "PASS" for c in checks) else ", ".join(str(c) for c in checks)
            md.append(f"| {p} | {rate:,} | {len(rs)} | {med_range([r['p50'] for r in rs])} | "
                      f"{med_range([r['p95'] for r in rs])} | {med_range([r['p99'] for r in rs])} | "
                      f"{med_range([r['max'] for r in rs])} | {check} |")
        md.append("")

        rates = sorted({r["rate"] for r in lat_rows if r["experiment"] == exp})
        pars = sorted({r["parallelism"] for r in lat_rows if r["experiment"] == exp})
        fig, axes = plt.subplots(1, 2, figsize=(10, 4.2), sharey=False)
        for ax, q, title in ((axes[0], "p50", "Median (p50)"), (axes[1], "p99", "Tail (p99)")):
            for p in pars:
                xs, ys, lo, hi = [], [], [], []
                for rate in rates:
                    rs = lat_groups.get((exp, p, rate), [])
                    if not rs:
                        continue
                    v = [r[q] for r in rs]
                    xs.append(rate); ys.append(st.median(v)); lo.append(st.median(v) - min(v)); hi.append(max(v) - st.median(v))
                ax.errorbar(xs, ys, yerr=[lo, hi], color=SERIES.get(p, TEXT), linewidth=2, marker="o",
                            markersize=6, capsize=3, label=f"parallelism {p}")
                if xs:
                    label_line_end(ax, xs[-1], ys[-1], f"p={p}")
            ax.set_xscale("log")
            ax.set_xticks(rates)
            ax.set_xticklabels([f"{r:,}" for r in rates])
            ax.minorticks_off()
            ax.set_xlim(min(rates) / 1.5, max(rates) * 2.2)
            ax.set_ylim(0, ax.get_ylim()[1] * 1.15)
            ax.set_xlabel("Input rate (messages/second, log scale)")
            ax.set_ylabel("End-to-end latency (ms)")
            ax.set_title(title, loc="left", fontsize=11, color=TEXT)
            style(ax)
        handles, labels = axes[0].get_legend_handles_labels()
        if len(pars) > 1:
            fig.legend(handles, labels, frameon=False, fontsize=9, loc="lower center", ncol=len(pars))
        fig.suptitle(f"End-to-end latency, {exp} (warm-up dropped; bars = range over repeats)",
                     x=0.01, ha="left", fontsize=12, color=TEXT)
        fig.tight_layout(rect=(0, 0.07 if len(pars) > 1 else 0, 1, 1))
        fig.savefig(os.path.join(args.out, f"latency_vs_rate_{exp}.png"), dpi=200)
        plt.close(fig)

        # CDF at the highest rate, first repeat of each parallelism
        top = max(rates)
        fig, ax = plt.subplots(figsize=(7, 4.2))
        for p in pars:
            rs = sorted(lat_groups.get((exp, p, top), []), key=lambda r: r["repeat"])
            if not rs:
                continue
            v = sorted(rs[0]["latencies"])
            n = len(v)
            ax.plot(v, [(i + 1) / n for i in range(n)], color=SERIES.get(p, TEXT), linewidth=2,
                    label=f"parallelism {p}")
        ax.set_xscale("log")
        ax.set_xlabel("End-to-end latency (ms, log scale)")
        ax.set_ylabel("Fraction of messages")
        ax.set_ylim(0, 1.02)
        ax.set_title(f"Latency distribution at {top:,} msg/s, {exp} (repeat 1, warm-up dropped)",
                     loc="left", fontsize=11, color=TEXT)
        ax.legend(frameon=False, fontsize=9, loc="lower right")
        style(ax)
        fig.tight_layout()
        fig.savefig(os.path.join(args.out, f"latency_cdf_{exp}.png"), dpi=200)
        plt.close(fig)

    # ---------- throughput table + chart ----------
    tp_groups = group([r for r in tp_rows if r["mode"] == "throughput"], ["experiment", "parallelism", "rate"])
    for exp in sorted({k[0] for k in tp_groups}):
        md += [f"## Throughput: {exp}", "",
               "| Parallelism | Target rate | Repeats | Input achieved | Output achieved | Backlog growth (msg/s) | Sustainable | Busy max (ms/s) |",
               "|---|---|---|---|---|---|---|---|"]
        best = {}
        for (e, p, rate), rs in sorted(tp_groups.items()):
            if e != exp:
                continue
            ok = sum(r["sustainable"] for r in rs)
            if ok * 2 > len(rs):
                best[p] = max(best.get(p, 0), rate)
            busy = [r["busy_max"] for r in rs if r["busy_max"] is not None]
            prod = "" if all(r["producer_ok"] for r in rs) else " (producer below target)"
            md.append(f"| {p} | {rate:,} | {len(rs)} | {med_range([r['in_rate'] for r in rs], '{:,.0f}')} | "
                      f"{med_range([r['out_rate'] for r in rs], '{:,.0f}')} | "
                      f"{med_range([r['backlog_growth_per_s'] for r in rs], '{:,.0f}')} | "
                      f"{ok}/{len(rs)}{prod} | {med_range(busy, '{:,.0f}') if busy else 'n/a'} |")
        md += ["", "**Maximum sustainable throughput** (highest target rate where most repeats were sustainable):", ""]
        pars = sorted({k[1] for k in tp_groups if k[0] == exp})
        all_rates = sorted({k[2] for k in tp_groups if k[0] == exp})
        for p in pars:
            b = best.get(p)
            if b is None:
                md.append(f"- parallelism {p}: below {min(all_rates):,} msg/s")
            elif b == max(all_rates):
                md.append(f"- parallelism {p}: at least {b:,} msg/s (the highest rate tested)")
            else:
                md.append(f"- parallelism {p}: {b:,} msg/s")
        md.append("")

        fig, ax = plt.subplots(figsize=(7.5, 4.6))
        ax.plot(all_rates, all_rates, color="#bbbbbb", linewidth=1, linestyle="--")
        ax.annotate("output = input", (all_rates[-1], all_rates[-1]), xytext=(-4, 6),
                    textcoords="offset points", ha="right", fontsize=8, color=TEXT_2)
        for p in pars:
            xs = [r for r in all_rates if (exp, p, r) in tp_groups]
            ys = [st.median(x["out_rate"] for x in tp_groups[(exp, p, r)]) for r in xs]
            ax.plot(xs, ys, color=SERIES.get(p, TEXT), linewidth=2, marker="o", markersize=6,
                    label=f"parallelism {p}")
            if xs:
                label_line_end(ax, xs[-1], ys[-1], f"p={p}")
        ax.set_xlabel("Target input rate (messages/second)")
        ax.set_ylabel("Output rate achieved (messages/second)")
        ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v / 1000:,.0f}k"))
        ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v / 1000:,.0f}k"))
        ax.set_xlim(0, max(all_rates) * 1.12)
        ax.set_ylim(0, max(all_rates) * 1.08)
        ax.set_title(f"Throughput, {exp} (median of repeats, steady part of each run)",
                     loc="left", fontsize=11, color=TEXT)
        ax.legend(frameon=False, fontsize=9, loc="upper left")
        style(ax)
        fig.tight_layout()
        fig.savefig(os.path.join(args.out, f"throughput_{exp}.png"), dpi=200)
        plt.close(fig)

    with open(os.path.join(args.out, "summary.md"), "w") as f:
        f.write("\n".join(md) + "\n")
    print("\n".join(md))
    print(f"\nWrote {args.out}")


if __name__ == "__main__":
    main()
