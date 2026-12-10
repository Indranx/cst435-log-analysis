"""Phase 9f: build the "show" copy of the results - one CSV per report table - in results/report/.

Reads the raw logs (never changes them) and writes only what the report shows:
  exp1_times.csv        Table 7.1  Experiment 1 (popular_urls), E1-E6, 1x-32x
  exp2_times.csv        Table 7.2  Experiment 2 (session_analytics), E7/E8/E11/E12, 8x
  exp3_contention.csv   Table 8.1  8-programs test (no Spark), K = 1/2/4/8
  hardware_summary.csv  Appendix   hardware state per benchmark (Exp 1 at 8x/32x, Exp 2 at 8x)
  hwinfo_excerpt.csv    SS13       HWiNFO about every 10 s through one measured E12 run

Usage (from coding/benchmarks):  python probe/build_report_tables.py
"""
import csv
import datetime as dt
import glob
import os
import re
import statistics as st
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from summarize_rerun import load_hwinfo, local_offset  # noqa: E402

R = "results"
OUT = os.path.join(R, "report")
EXP1 = os.path.join(R, "run1_popular_urls_extreme")
EXP2 = os.path.join(R, "run3_session_analytics_extreme")
EXP3 = os.path.join(R, "run4_monitoring", "extreme", "stepC_contention_session")
SIZES = ["1x", "2x", "4x", "8x", "16x", "32x"]
SETUP = {
    "E1": "Python, 1 core", "E2": "Spark local, 4 cores", "E3": "Cluster, 1 executor",
    "E4": "Cluster, 2 executors", "E5": "Cluster, 4 executors", "E6": "Cluster, 4 executors + DA",
    "E7": "Python, 1 core", "E8": "Spark local, 4 cores", "E11": "Cluster, 4 executors",
    "E12": "Cluster, 4 executors + DA",
}
PY = {"E1", "E7"}


def ok_rows(path):
    return [r for r in csv.DictReader(open(path)) if r["status"] == "ok"]


def write(name, rows):
    path = os.path.join(OUT, name)
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    print("%-22s %3d rows" % (name, len(rows)))


def times_table(run_dir, exps):
    els = {}
    for e in exps:
        for r in ok_rows(os.path.join(run_dir, e + ".csv")):
            els.setdefault((e, r["dataset"]), []).append(float(r["elapsed_sec"]))
    py = {ds: st.mean(v) for (e, ds), v in els.items() if e in PY}
    out = []
    for e in exps:
        for ds in SIZES:
            v = els.get((e, ds))
            if not v:
                continue
            m = st.mean(v)
            out.append({"experiment": e, "setup": SETUP[e], "size": ds, "runs": len(v),
                        "mean_s": "%.1f" % m, "sd_s": "%.2f" % st.stdev(v),
                        "speed_vs_python": "%.2f" % (py[ds] / m)})
    return out


def contention():
    runs = {}
    for f in glob.glob(os.path.join(EXP3, "K*_*.csv")):
        k = int(re.match(r"K(\d+)_", os.path.basename(f)).group(1))
        runs.setdefault(k, []).extend(float(r["elapsed_sec"]) for r in ok_rows(f))
    # Hardware columns come from the analysis already done on this run (HWiNFO averaged per K window).
    hw = {}
    for line in open(os.path.join(EXP3, "analysis_summary.txt"), encoding="utf-8"):
        t = line.split()
        if t and t[0].isdigit() and len(t) >= 13:
            hw[int(t[0])] = dict(clock=t[7], temp_mean=t[8], temp_max=t[10], pkg_w=t[11], thr=t[12].rstrip("%"))
    base = st.mean(runs[1])
    out = []
    for k in sorted(runs):
        m = st.mean(runs[k])
        out.append({"programs": k, "runs": len(runs[k]), "time_s": "%.2f" % m,
                    "sd_s": "%.2f" % st.stdev(runs[k]), "slowdown": "%.2fx" % (m / base),
                    "throughput": "%.2f" % (k * base / m), "clock_ghz": hw[k]["clock"],
                    "temp_mean_c": hw[k]["temp_mean"], "temp_max_c": hw[k]["temp_max"],
                    "power_w": hw[k]["pkg_w"], "throttling_pct": hw[k]["thr"]})
    return out


def hardware(means):
    out = []
    for exp_no, run_dir, keep in (("1", EXP1, {"8x", "32x"}), ("2", EXP2, {"8x"})):
        for r in csv.DictReader(open(os.path.join(run_dir, "monitoring", "summary.csv"))):
            if r["dataset"] not in keep:
                continue
            f = lambda k, p="%.1f": p % float(r[k]) if r[k] not in ("", None) else ""  # noqa: E731
            out.append({"experiment_no": exp_no, "experiment": r["experiment"], "setup": SETUP[r["experiment"]],
                        "size": r["dataset"], "mean_s": means[(r["experiment"], r["dataset"])],
                        "laptop_clock_ghz": "%.2f" % (float(r["hw_clock_mhz"]) / 1000),
                        "cpu_temp_max_c": f("hw_pkg_temp_max", "%.0f"), "package_power_w": f("hw_pkg_power", "%.0f"),
                        "power_limit_hit_pct": f("hw_pkg_power_limit", "%.0f"),
                        "cores_throttling_pct": f("hw_core_throttle", "%.0f"),
                        "vm_busy_master_pct": f("master_busy", "%.0f"), "vm_busy_w1_pct": f("w1_busy", "%.0f"),
                        "vm_busy_w2_pct": f("w2_busy", "%.0f"),
                        "iowait_max_pct": "%.1f" % max(float(r[n + "_iowait"]) for n in ("master", "w1", "w2"))})
    return out


def hwinfo_excerpt(exp="E12", run_idx="1", every_s=10):
    run = next(r for r in ok_rows(os.path.join(EXP2, exp + ".csv")) if r["run_idx"] == run_idx and r["dataset"] == "8x")
    off = local_offset(EXP2)                        # laptop local time - UTC
    end = dt.datetime.strptime(run["timestamp"][:19], "%Y-%m-%dT%H:%M:%S") + off
    start = end - dt.timedelta(seconds=float(run["elapsed_sec"]))
    rows, _, _ = load_hwinfo(os.path.join(EXP2, "monitoring", "hwinfo.csv"))
    win = [v for v in rows if start <= v["ts"] <= end]
    out, next_t = [], 0
    for v in win:
        if (v["ts"] - start).total_seconds() < next_t:
            continue
        next_t += every_s
        out.append({"laptop_time": v["ts"].strftime("%H:%M:%S"),
                    "second": int((v["ts"] - start).total_seconds()),
                    "cpu_pct": "%.0f" % v["cpu_usage"], "clock_ghz": "%.2f" % (v["clock_mhz"] / 1000),
                    "temp_c": "%.0f" % v["pkg_temp"], "power_w": "%.1f" % v["pkg_power"],
                    "limit_w": "%.0f" % v["pl1_w"],
                    "limit_hit": "Yes" if v["pkg_power_limit"] else "No",
                    "throttling": "%d of 8" % round(v["core_throttle"] * 8)})
    print("HWiNFO excerpt: %s 8x run %s, %s-%s laptop time, %d samples -> one every %d s"
          % (exp, run_idx, start.strftime("%H:%M:%S"), end.strftime("%H:%M:%S"), len(win), every_s))
    return out


if __name__ == "__main__":
    os.chdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))   # coding/benchmarks
    os.makedirs(OUT, exist_ok=True)
    t1 = times_table(EXP1, ["E1", "E2", "E3", "E4", "E5", "E6"])
    t2 = times_table(EXP2, ["E7", "E8", "E11", "E12"])
    write("exp1_times.csv", t1)
    write("exp2_times.csv", t2)
    write("exp3_contention.csv", contention())
    write("hardware_summary.csv", hardware({(r["experiment"], r["size"]): r["mean_s"] for r in t1 + t2}))
    write("hwinfo_excerpt.csv", hwinfo_excerpt())
