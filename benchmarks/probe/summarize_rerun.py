"""Phase 9d summary: one readable row per experiment x dataset, joining benchmark times with monitoring.

Usage:
    python summarize_rerun.py <run_dir> [--hwinfo <HWiNFO.csv>]

<run_dir> is results/run1_popular_urls_extreme or results/run3_session_analytics_extreme. It holds:
    E*.csv                          benchmark rows (end timestamp in UTC + elapsed_sec)
    monitoring/timeline.csv         start/end of each experiment, laptop local time and UTC
    monitoring/vmstat/<exp>/<node>.txt   vmstat -t -w 1 inside each VM (UTC timestamps)
    monitoring/hwinfo.csv           HWiNFO log cut to this run (written here by --hwinfo)

Each measured run's window is [end - elapsed_sec, end]: the part the benchmark timer measured.
Monitoring samples inside the window are averaged. Warm-up runs are excluded.

Writes <run_dir>/monitoring/summary.csv and prints the table.
"""
import argparse
import csv
import datetime as dt
import glob
import os
import statistics as st
import sys

NODES = ["k3s-master", "k3s-worker-1", "k3s-worker-2"]
SHORT = {"k3s-master": "master", "k3s-worker-1": "w1", "k3s-worker-2": "w2"}

# HWiNFO columns used (first column whose header starts with this text)
HW = {
    "clock_mhz": "Core Clocks (avg) [MHz]",
    "eff_clock_mhz": "Average Effective Clock [MHz]",
    "cpu_usage": "Total CPU Usage [%]",
    "pkg_temp": "CPU Package [",
    "pkg_power": "CPU Package Power [W]",
    "pl1_w": "PL1 Power Limit (Dynamic) [W]",
    "pkg_thermal_flag": "Package/Ring Thermal Throttling [Yes/No]",
    "pkg_power_limit": "Package/Ring Power Limit Exceeded [Yes/No]",
    "pl1_limit": "IA: Package-Level RAPL/PBM PL1 [Yes/No]",
    "pl2_limit": "IA: Package-Level RAPL/PBM PL2 PL3 [Yes/No]",
    "prochot": "IA: PROCHOT [Yes/No]",
    "max_turbo_limit": "IA: Max Turbo Limit [Yes/No]",
}
FLAGS = ["core_throttle", "pkg_thermal_flag", "pkg_power_limit", "pl1_limit", "pl2_limit", "prochot", "max_turbo_limit"]
# core_throttle = share of the 8 per-core "Core N Thermal Throttling" flags that read Yes (computed, not a column).
# The package-level thermal flag read Yes in every sample of the dry run, even at idle, so it is kept for
# reference but the per-core share is the one reported.


def utc(s):
    return dt.datetime.strptime(s.strip()[:19].replace("T", " "), "%Y-%m-%d %H:%M:%S")


def mean(xs):
    xs = [x for x in xs if x is not None]
    return sum(xs) / len(xs) if xs else None


# ---------- inputs
def load_runs(rd):
    rows = []
    for f in sorted(glob.glob(os.path.join(rd, "E*.csv"))):
        for r in csv.DictReader(open(f)):
            if r.get("status") != "ok":
                continue
            end = utc(r["timestamp"])
            el = float(r["elapsed_sec"])
            rows.append(dict(exp=r["experiment"], ds=r["dataset"], el=el,
                             t0=end - dt.timedelta(seconds=el), t1=end))
    return rows


def local_offset(rd):
    """laptop local time - UTC, from the timeline (MPST = +8 h)."""
    for r in csv.DictReader(open(os.path.join(rd, "monitoring", "timeline.csv"))):
        a = dt.datetime.strptime(r["laptop_local_time"], "%Y-%m-%d %H:%M:%S")
        b = dt.datetime.strptime(r["utc_time"], "%Y-%m-%d %H:%M:%S")
        return dt.timedelta(hours=round((a - b).total_seconds() / 3600))
    return dt.timedelta(hours=8)


def load_vmstat(path):
    out, hdr, first = [], None, True
    for line in open(path, errors="replace"):
        t = line.split()
        if not t:
            continue
        if t[0] == "r" and len(t) > 2 and t[1] == "b":
            hdr = t[:-1]          # last header token is the time zone label
            continue
        if hdr is None or not t[0].isdigit() or len(t) != len(hdr) + 2:
            continue
        if first:                 # first sample = averages since boot
            first = False
            continue
        v = dict(zip(hdr, map(float, t[:len(hdr)])))
        v["ts"] = utc(t[-2] + " " + t[-1])
        out.append(v)
    return out


def load_hwinfo(path):
    raw = list(csv.reader(open(path, encoding="latin-1")))
    hdr = raw[0]
    idx = {}
    for k, prefix in HW.items():
        for i, h in enumerate(hdr):
            if h.startswith(prefix):
                idx[k] = i
                break
    cores = [i for i, h in enumerate(hdr) if h.startswith("Core ") and h.endswith(" Thermal Throttling [Yes/No]")
             and h.split()[1].isdigit()]
    rows = []
    for r in raw[1:]:
        try:
            d, m, y = r[0].split(".")
            hh, mm, ss = r[1].split(":")
            ts = dt.datetime(int(y), int(m), int(d), int(hh), int(mm), int(float(ss)))
        except (ValueError, IndexError):
            continue              # HWiNFO repeats the header at the end of the file
        v = {"ts": ts}
        for k, i in idx.items():
            s = r[i].strip() if i < len(r) else ""
            if s in ("Yes", "No"):
                v[k] = 1.0 if s == "Yes" else 0.0
            else:
                try:
                    v[k] = float(s)
                except ValueError:
                    v[k] = None
        v["core_throttle"] = (sum(1 for i in cores if r[i].strip() == "Yes") / len(cores)) if cores else None
        rows.append(v)
    return rows, hdr, raw


def cut_hwinfo(src, rd, off):
    """Copy the part of the HWiNFO log that covers this run (+-60 s) into monitoring/hwinfo.csv."""
    tl = list(csv.DictReader(open(os.path.join(rd, "monitoring", "timeline.csv"))))
    lo = min(dt.datetime.strptime(r["laptop_local_time"], "%Y-%m-%d %H:%M:%S") for r in tl) - dt.timedelta(seconds=60)
    hi = max(dt.datetime.strptime(r["laptop_local_time"], "%Y-%m-%d %H:%M:%S") for r in tl) + dt.timedelta(seconds=60)
    rows, hdr, raw = load_hwinfo(src)
    keep = [hdr]
    for r in raw[1:]:
        try:
            d, m, y = r[0].split(".")
            hh, mm, ss = r[1].split(":")
            ts = dt.datetime(int(y), int(m), int(d), int(hh), int(mm), int(float(ss)))
        except (ValueError, IndexError):
            continue
        if lo <= ts <= hi:
            keep.append(r)
    dst = os.path.join(rd, "monitoring", "hwinfo.csv")
    with open(dst, "w", newline="", encoding="latin-1") as f:
        csv.writer(f).writerows(keep)
    print("HWiNFO: %d rows %s .. %s -> %s" % (len(keep) - 1, lo, hi, dst))


# ---------- summary
def summarize(rd):
    runs = load_runs(rd)
    off = local_offset(rd)
    vm = {}
    for e in sorted({r["exp"] for r in runs}):
        for n in NODES:
            p = os.path.join(rd, "monitoring", "vmstat", e, n + ".txt")
            vm[(e, n)] = load_vmstat(p) if os.path.exists(p) else []
    hp = os.path.join(rd, "monitoring", "hwinfo.csv")
    hw = load_hwinfo(hp)[0] if os.path.exists(hp) else []

    for r in runs:
        for n in NODES:
            w = [v for v in vm[(r["exp"], n)] if r["t0"] <= v["ts"] <= r["t1"]]
            r[n + ".busy"] = mean([v["us"] + v["sy"] for v in w])
            r[n + ".iowait"] = mean([v["wa"] for v in w])
            r[n + ".runq"] = mean([v["r"] for v in w])
            r[n + ".swap"] = sum(v["si"] + v["so"] for v in w) if w else None
        w = [v for v in hw if r["t0"] + off <= v["ts"] <= r["t1"] + off]
        r["hw_samples"] = len(w)
        for k in list(HW) + ["core_throttle"]:
            r["hw." + k] = mean([v.get(k) for v in w])
        r["hw.pkg_temp_max"] = max((v["pkg_temp"] for v in w if v.get("pkg_temp") is not None), default=None)

    groups = {}
    for r in runs:
        groups.setdefault((r["exp"], r["ds"]), []).append(r)
    order = ["1x", "2x", "4x", "8x", "16x", "32x"]
    keys = sorted(groups, key=lambda k: (order.index(k[1]), int(k[0][1:])))
    py = {}
    for (e, ds), g in groups.items():
        if e in ("E1", "E7"):
            py[ds] = st.mean(x["el"] for x in g)

    out = []
    for e, ds in keys:
        g = groups[(e, ds)]
        els = [x["el"] for x in g]
        m = st.mean(els)
        row = {"experiment": e, "dataset": ds, "n": len(g), "mean_s": m,
               "sd_s": st.stdev(els) if len(els) > 1 else 0.0,
               "speed_vs_python": (py[ds] / m) if ds in py else None}
        for n in NODES:
            for k in ("busy", "iowait", "runq", "swap"):
                row["%s_%s" % (SHORT[n], k)] = mean([x[n + "." + k] for x in g])
        row["hw_samples"] = sum(x["hw_samples"] for x in g)
        for k in list(HW) + ["core_throttle", "pkg_temp_max"]:
            vals = [x["hw." + k] for x in g if x["hw." + k] is not None]
            if k == "pkg_temp_max":
                row["hw_" + k] = max(vals) if vals else None
            else:
                row["hw_" + k] = mean(vals)
        for k in FLAGS:                 # fraction of samples -> percent of time
            if row["hw_" + k] is not None:
                row["hw_" + k] *= 100
        out.append(row)

    dst = os.path.join(rd, "monitoring", "summary.csv")
    with open(dst, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(out[0]))
        w.writeheader()
        for row in out:
            w.writerow({k: (round(v, 3) if isinstance(v, float) else v) for k, v in row.items()})
    return out, dst


def fmt(v, f="%.1f"):
    return "-" if v is None else f % v


def show(out):
    print("Benchmark times (measured runs only) and what the hardware was doing during them")
    print("VM CPU busy = us+sy from vmstat (4 vCPUs per VM); run queue > 4 means more runnable threads than vCPUs")
    print("Laptop (HWiNFO): Clock = average core clock; PwrLim% = time the package power limit was hit;")
    print("CoreThr% = share of core-samples with the thermal-throttling flag set")
    print("iowait / runq = average over the run, shown for the busiest VM; swap = KiB swapped in+out over the runs, all VMs (vmstat si+so)")
    print()
    h = ("Exp", "Size", "n", "Mean s", "SD", "vs Py", "Clock GHz", "Pkg W", "Temp max", "PwrLim%", "CoreThr%",
         "busy m/w1/w2 %", "iowait", "runq", "swap")
    print("%-4s %-4s %2s %8s %6s %6s %9s %6s %8s %7s %8s %16s %6s %6s %5s" % h)
    for r in out:
        busy = "/".join(fmt(r[s + "_busy"], "%.0f") for s in ("master", "w1", "w2"))
        iow = max((r[s + "_iowait"] for s in ("master", "w1", "w2") if r[s + "_iowait"] is not None), default=None)
        rq = max((r[s + "_runq"] for s in ("master", "w1", "w2") if r[s + "_runq"] is not None), default=None)
        sw = sum(r[s + "_swap"] or 0 for s in ("master", "w1", "w2"))
        clk = r["hw_clock_mhz"] / 1000 if r["hw_clock_mhz"] else None
        print("%-4s %-4s %2d %8.2f %6.2f %6s %9s %6s %8s %7s %8s %16s %6s %6s %5.0f" % (
            r["experiment"], r["dataset"], r["n"], r["mean_s"], r["sd_s"], fmt(r["speed_vs_python"], "%.2f"),
            fmt(clk, "%.2f"), fmt(r["hw_pkg_power"], "%.0f"), fmt(r["hw_pkg_temp_max"], "%.0f"),
            fmt(r["hw_pkg_power_limit"], "%.0f"), fmt(r["hw_core_throttle"], "%.0f"),
            busy, fmt(iow), fmt(rq), sw))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("run_dir")
    ap.add_argument("--hwinfo", help="HWiNFO CSV log; the part covering this run is copied into monitoring/")
    ap.add_argument("--sizes", help="comma-separated sizes to print, e.g. 8x,32x (summary.csv keeps all)")
    a = ap.parse_args()
    if a.hwinfo:
        cut_hwinfo(a.hwinfo, a.run_dir, None)
    out, dst = summarize(a.run_dir)
    show([r for r in out if not a.sizes or r["dataset"] in a.sizes.split(",")])
    print("\nwritten:", dst)
