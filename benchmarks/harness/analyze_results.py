#!/usr/bin/env python3
"""
Reads benchmarks/results/E{1..6}.csv, drops warm-ups/failures, and emits:
  results/summary.csv                       mean, sample std-dev, CV%, throughput, 2 speedups
  <fig-dir>/runtime_bars.png                mean runtime per dataset, error bars = std-dev
  <fig-dir>/speedup_bars.png                speedup vs E1 and vs E2
  <fig-dir>/cpu_timeseries_<ds>.png         per-run cluster CPU time-series (E3-E6)

    python analyze_results.py --results ../results --fig-dir ../../../report/figures/phase9
"""
import argparse
import csv
import glob
import os
import statistics as st
from collections import defaultdict

EXPS = ["E1", "E2", "E3", "E4", "E5", "E6"]
DSS = ["1x", "2x", "4x", "8x", "16x", "32x"]
LABEL = {"E1": "E1 sequential Python", "E2": "E2 Spark local", "E3": "E3 K3s 1 node",
         "E4": "E4 K3s 2 nodes", "E5": "E5 K3s 3 nodes static", "E6": "E6 K3s 3 nodes + DA"}


def load(results):
    data = defaultdict(list)
    recs = {}
    fails = defaultdict(int)
    for e in EXPS:
        p = os.path.join(results, e + ".csv")
        if not os.path.exists(p):
            continue
        with open(p) as fh:
            for r in csv.DictReader(fh):
                key = (e, r["dataset"])
                if int(r["run_idx"]) == 0:
                    continue
                if r["status"] == "ok":
                    data[key].append(float(r["elapsed_sec"]))
                    recs[r["dataset"]] = int(r["records"])
                else:
                    fails[key] += 1
    return data, recs, fails


def summarize(data, recs, fails):
    rows = []
    mean = {k: st.mean(v) for k, v in data.items()}
    for e in EXPS:
        for d in DSS:
            k = (e, d)
            v = data.get(k)
            if not v:
                if fails.get(k):
                    rows.append(dict(experiment=e, dataset=d, n=0, failed=fails[k]))
                continue
            m = mean[k]
            sd = st.stdev(v) if len(v) > 1 else 0.0
            rows.append(dict(
                experiment=e, dataset=d, n=len(v), failed=fails.get(k, 0),
                mean_sec=round(m, 3), sd_sec=round(sd, 3), cv_pct=round(100 * sd / m, 1),
                min_sec=min(v), max_sec=max(v),
                records=recs.get(d, ""),
                throughput_rec_per_sec=round(recs[d] / m) if d in recs else "",
                speedup_vs_E1=round(mean[("E1", d)] / m, 3) if ("E1", d) in mean else "",
                speedup_vs_E2=round(mean[("E2", d)] / m, 3) if ("E2", d) in mean else ""))
    return rows


def write_csv(rows, path):
    cols = ["experiment", "dataset", "n", "failed", "mean_sec", "sd_sec", "cv_pct", "min_sec",
            "max_sec", "records", "throughput_rec_per_sec", "speedup_vs_E1", "speedup_vs_E2"]
    with open(path, "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=cols)
        w.writeheader()
        for r in rows:
            w.writerow(r)


def charts(rows, results, fig_dir):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    os.makedirs(fig_dir, exist_ok=True)
    by = {(r["experiment"], r["dataset"]): r for r in rows if r.get("mean_sec") is not None}
    exps = [e for e in EXPS if any((e, d) in by for d in DSS)]
    colors = {"E1": "#8c8c8c", "E2": "#4c78a8", "E3": "#f58518", "E4": "#e45756",
              "E5": "#54a24b", "E6": "#b279a2"}
    w = 0.8 / max(len(exps), 1)

    def grouped(ax, field, ylabel, err=None, log=False):
        for i, e in enumerate(exps):
            xs, ys, es = [], [], []
            for j, d in enumerate(DSS):
                r = by.get((e, d))
                if r and r.get(field) not in (None, ""):
                    xs.append(j + i * w - 0.4 + w / 2)
                    ys.append(r[field])
                    es.append(r[err] if err else 0)
            ax.bar(xs, ys, w, yerr=es if err else None, capsize=2, label=LABEL[e], color=colors[e])
        ax.set_xticks(range(len(DSS)))
        ax.set_xticklabels(["1x\n(3.46M)", "2x", "4x", "8x\n(27.7M)", "16x\n(55.4M)", "32x\n(110.8M)"])
        ax.set_xlabel("dataset size")
        ax.set_ylabel(ylabel)
        if log:
            ax.set_yscale("log")
        ax.grid(axis="y", alpha=0.3)

    fig, ax = plt.subplots(figsize=(9, 5))
    grouped(ax, "mean_sec", "mean runtime (s), 5 runs, error bar = sample std-dev", "sd_sec")
    ax.set_title("popular_urls analysis: runtime by environment and dataset size")
    ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(os.path.join(fig_dir, "runtime_bars.png"), dpi=160)
    plt.close(fig)

    fig, axs = plt.subplots(1, 2, figsize=(13, 5))
    for ax, field, ttl in ((axs[0], "speedup_vs_E1", "speedup vs E1 (sequential Python)"),
                           (axs[1], "speedup_vs_E2", "speedup vs E2 (Spark local)")):
        grouped(ax, field, "speedup (x)")
        ax.axhline(1.0, color="k", lw=0.8, ls="--")
        ax.set_title(ttl)
    axs[0].legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(os.path.join(fig_dir, "speedup_bars.png"), dpi=160)
    plt.close(fig)

    # CPU time-series: cluster-wide executor+driver CPU for run3 of the biggest dataset available.
    for d in ("8x", "4x"):
        files = {e: os.path.join(results, "metrics", "%s_%s_run3.csv" % (e, d)) for e in ("E3", "E4", "E5", "E6")}
        files = {e: p for e, p in files.items() if os.path.exists(p)}
        if not files:
            continue
        fig, axs = plt.subplots(len(files), 1, figsize=(9, 2.6 * len(files)), sharex=False)
        if len(files) == 1:
            axs = [axs]
        for ax, (e, p) in zip(axs, sorted(files.items())):
            series = defaultdict(lambda: defaultdict(float))
            with open(p) as fh:
                for r in csv.DictReader(fh):
                    if r["cpu_m"] and r["role"] in ("driver", "executor"):
                        series[r["role"]][r["ts"]] += float(r["cpu_m"])
            ts = sorted({t for s in series.values() for t in s})
            if not ts:
                continue
            for role, c in (("executor", "#54a24b"), ("driver", "#4c78a8")):
                ax.plot(range(len(ts)), [series[role].get(t, 0) for t in ts], label=role + " CPU (m, summed)", color=c)
            ax.set_title("%s - %s run 3 (kubectl top, ~5 s samples)" % (LABEL[e], d), fontsize=9)
            ax.set_ylabel("millicores")
            ax.grid(alpha=0.3)
            ax.legend(fontsize=7)
        fig.tight_layout()
        fig.savefig(os.path.join(fig_dir, "cpu_timeseries_%s.png" % d), dpi=150)
        plt.close(fig)
        break


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "results"))
    ap.add_argument("--fig-dir")
    ap.add_argument("--no-charts", action="store_true")
    a = ap.parse_args()
    data, recs, fails = load(a.results)
    rows = summarize(data, recs, fails)
    write_csv(rows, os.path.join(a.results, "summary.csv"))
    print("%-4s %-3s %2s %9s %8s %6s %12s %8s %8s" % ("exp", "ds", "n", "mean_s", "sd_s", "cv%", "rec/s", "xE1", "xE2"))
    for r in rows:
        if r.get("mean_sec") is None:
            print("%-4s %-3s  no successful runs (failed=%s)" % (r["experiment"], r["dataset"], r["failed"]))
            continue
        print("%-4s %-3s %2d %9.2f %8.2f %6.1f %12s %8s %8s" % (
            r["experiment"], r["dataset"], r["n"], r["mean_sec"], r["sd_sec"], r["cv_pct"],
            r["throughput_rec_per_sec"], r["speedup_vs_E1"], r["speedup_vs_E2"]))
    if a.fig_dir and not a.no_charts:
        charts(rows, a.results, a.fig_dir)


if __name__ == "__main__":
    main()
