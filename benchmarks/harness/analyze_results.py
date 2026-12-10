#!/usr/bin/env python3
"""
Reads benchmarks/results/E{1..6}.csv (or E{7..12}.csv with --workload
log_analytics), drops warm-ups/failures, and emits:
  results/summary[_log_analytics].csv       mean, sample std-dev, CV%, throughput, 2 speedups
  <fig-dir>/runtime_bars[_log_analytics].png        mean runtime per dataset, error bars = std-dev
  <fig-dir>/speedup_bars[_log_analytics].png        speedup vs E1/E7 and vs E2/E8
  <fig-dir>/cpu_timeseries_<ds>[_log_analytics].png per-run cluster CPU time-series

    python analyze_results.py --results ../results --fig-dir ../../../report/figures/phase9
    python analyze_results.py --workload log_analytics --results ../results --fig-dir ../../../report/figures/phase9
"""
import argparse
import csv
import glob
import os
import statistics as st
from collections import defaultdict

WORKLOAD_EXPS = {
    "popular_urls": ["E1", "E2", "E3", "E4", "E5", "E6"],
    "log_analytics": ["E7", "E8", "E9", "E10", "E11", "E12"],
    "session_analytics": ["E7", "E8", "E9", "E10", "E11", "E12"],
}
WORKLOAD_LABEL = {
    "popular_urls": {"E1": "E1 sequential Python", "E2": "E2 Spark local", "E3": "E3 K3s 1 node",
                      "E4": "E4 K3s 2 nodes", "E5": "E5 K3s 3 nodes static", "E6": "E6 K3s 3 nodes + DA"},
    "log_analytics": {"E7": "E7 sequential Python", "E8": "E8 Spark local", "E9": "E9 K3s 1 node",
                       "E10": "E10 K3s 2 nodes", "E11": "E11 K3s 3 nodes static", "E12": "E12 K3s 3 nodes + DA"},
}
WORKLOAD_LABEL["session_analytics"] = WORKLOAD_LABEL["log_analytics"]
DSS = ["1x", "2x", "4x", "8x", "16x", "32x"]
# Set by main() per --workload; module-level so summarize()/charts() stay unchanged.
EXPS = WORKLOAD_EXPS["popular_urls"]
LABEL = WORKLOAD_LABEL["popular_urls"]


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
    base1, base2 = EXPS[0], EXPS[1]  # sequential Python, Spark local - whichever set is active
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
                speedup_vs_base1=round(mean[(base1, d)] / m, 3) if (base1, d) in mean else "",
                speedup_vs_base2=round(mean[(base2, d)] / m, 3) if (base2, d) in mean else ""))
    return rows


def write_csv(rows, path):
    cols = ["experiment", "dataset", "n", "failed", "mean_sec", "sd_sec", "cv_pct", "min_sec",
            "max_sec", "records", "throughput_rec_per_sec", "speedup_vs_base1", "speedup_vs_base2"]
    with open(path, "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=cols)
        w.writeheader()
        for r in rows:
            w.writerow(r)


def charts(rows, results, fig_dir, suffix="", workload_name="popular_urls"):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    os.makedirs(fig_dir, exist_ok=True)
    by = {(r["experiment"], r["dataset"]): r for r in rows if r.get("mean_sec") is not None}
    exps = [e for e in EXPS if any((e, d) in by for d in DSS)]
    # Colors by position (seq-Python, Spark-local, 1/2/4-node, 4-node+DA) so both
    # workload sets (E1-E6 and E7-E12) get the same visual encoding.
    palette = ["#8c8c8c", "#4c78a8", "#f58518", "#e45756", "#54a24b", "#b279a2"]
    colors = {e: palette[i % len(palette)] for i, e in enumerate(EXPS)}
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

    base1, base2 = EXPS[0], EXPS[1]

    fig, ax = plt.subplots(figsize=(9, 5))
    grouped(ax, "mean_sec", "mean runtime (s), 5 runs, error bar = sample std-dev", "sd_sec")
    ax.set_title("%s analysis: runtime by environment and dataset size" % workload_name)
    ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(os.path.join(fig_dir, "runtime_bars%s.png" % suffix), dpi=160)
    plt.close(fig)

    fig, axs = plt.subplots(1, 2, figsize=(13, 5))
    for ax, field, ttl in ((axs[0], "speedup_vs_base1", "speedup vs %s (sequential Python)" % base1),
                           (axs[1], "speedup_vs_base2", "speedup vs %s (Spark local)" % base2)):
        grouped(ax, field, "speedup (x)")
        ax.axhline(1.0, color="k", lw=0.8, ls="--")
        ax.set_title(ttl)
    axs[0].legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(os.path.join(fig_dir, "speedup_bars%s.png" % suffix), dpi=160)
    plt.close(fig)

    # CPU time-series: cluster-wide executor+driver CPU for run3 of the biggest dataset available.
    cluster_exps = tuple(EXPS[2:6])  # the four K3s-topology experiments (E3-E6 or E9-E12)
    for d in ("8x", "4x"):
        files = {e: os.path.join(results, "metrics", "%s_%s_run3.csv" % (e, d)) for e in cluster_exps}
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
        fig.savefig(os.path.join(fig_dir, "cpu_timeseries_%s%s.png" % (d, suffix)), dpi=150)
        plt.close(fig)
        break


def main():
    global EXPS, LABEL
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "results"))
    ap.add_argument("--fig-dir")
    ap.add_argument("--no-charts", action="store_true")
    ap.add_argument("--workload", default="popular_urls", choices=sorted(WORKLOAD_EXPS))
    a = ap.parse_args()
    EXPS = WORKLOAD_EXPS[a.workload]
    LABEL = WORKLOAD_LABEL[a.workload]
    suffix = "" if a.workload == "popular_urls" else "_" + a.workload
    summary_name = "summary.csv" if a.workload == "popular_urls" else "summary_%s.csv" % a.workload

    data, recs, fails = load(a.results)
    rows = summarize(data, recs, fails)
    write_csv(rows, os.path.join(a.results, summary_name))
    base1, base2 = EXPS[0], EXPS[1]
    print("%-5s %-3s %2s %9s %8s %6s %12s %8s %8s" % ("exp", "ds", "n", "mean_s", "sd_s", "cv%", "rec/s",
                                                        "x" + base1, "x" + base2))
    for r in rows:
        if r.get("mean_sec") is None:
            print("%-5s %-3s  no successful runs (failed=%s)" % (r["experiment"], r["dataset"], r["failed"]))
            continue
        print("%-5s %-3s %2d %9.2f %8.2f %6.1f %12s %8s %8s" % (
            r["experiment"], r["dataset"], r["n"], r["mean_sec"], r["sd_sec"], r["cv_pct"],
            r["throughput_rec_per_sec"], r["speedup_vs_base1"], r["speedup_vs_base2"]))
    if a.fig_dir and not a.no_charts:
        charts(rows, a.results, a.fig_dir, suffix=suffix, workload_name=a.workload)


if __name__ == "__main__":
    main()
