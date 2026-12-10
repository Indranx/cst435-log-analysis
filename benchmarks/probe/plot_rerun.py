"""Phase 9d figures for the report (static PNG, light background).

Usage:
    python plot_rerun.py <run_dir>

Reads <run_dir>/E*.csv, monitoring/timeline.csv and monitoring/hwinfo.csv (cut by summarize_rerun.py).
Writes into <run_dir>/monitoring/:
    fig_hardware_timeline.png   laptop core clock, CPU package temperature and package power over the whole
                                run (HWiNFO), one panel each on a shared time axis, experiments shaded
    fig_times.png               benchmark times: bars at one size (Run 3) or time vs data size (Run 1)
"""
import csv
import datetime as dt
import glob
import os
import statistics as st
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt

sys.path.insert(0, os.path.dirname(__file__))
from summarize_rerun import load_hwinfo  # noqa: E402

INK, INK2, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"
SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
SHADE = "#f3f3f3"
NAMES = {
    "E1": "E1 Python (1 core)", "E2": "E2 Spark local (4 cores)", "E3": "E3 K3s 1 executor",
    "E4": "E4 K3s 2 executors", "E5": "E5 K3s 4 executors", "E6": "E6 K3s 4 executors + DA",
    "E7": "E7 Python (1 core)", "E8": "E8 Spark local (4 cores)", "E11": "E11 K3s 4 executors",
    "E12": "E12 K3s 4 executors + DA",
}
SIZES = ["1x", "2x", "4x", "8x", "16x", "32x"]

plt.rcParams.update({
    "font.size": 10, "axes.edgecolor": AXIS, "axes.labelcolor": INK2, "xtick.color": INK2,
    "ytick.color": INK2, "axes.titlecolor": INK, "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8, "axes.axisbelow": True,
})


def spans(rd):
    t = {}
    for r in csv.DictReader(open(os.path.join(rd, "monitoring", "timeline.csv"))):
        ts = dt.datetime.strptime(r["laptop_local_time"], "%Y-%m-%d %H:%M:%S")
        t.setdefault(r["experiment"], {})[r["event"]] = ts
    return [(e, v["start"], v["end"]) for e, v in t.items() if "start" in v and "end" in v]


def timeline(rd, title):
    hw = load_hwinfo(os.path.join(rd, "monitoring", "hwinfo.csv"))[0]
    sp = spans(rd)
    x = [v["ts"] for v in hw]
    panels = [("clock_mhz", 1 / 1000, "Core clock (GHz)", (2.3, "2.3 GHz base clock")),
              ("pkg_temp", 1, "CPU package (°C)", (100, "100 °C limit (TjMax)")),
              ("pkg_power", 1, "Package power (W)", None)]
    fig, axes = plt.subplots(3, 1, figsize=(11, 7.5), sharex=True)
    for ax, (k, scale, label, ref) in zip(axes, panels):
        y = [v[k] * scale if v.get(k) is not None else None for v in hw]
        for i, (e, a, b) in enumerate(sp):
            if i % 2 == 0:
                ax.axvspan(a, b, color=SHADE, lw=0, zorder=0)
        ax.plot(x, y, color=SERIES[0], lw=1.2)
        if ref:
            ax.axhline(ref[0], color=INK2, lw=1, ls=(0, (4, 3)))
            ax.annotate(ref[1], (x[0], ref[0]), xytext=(2, 3), textcoords="offset points",
                        color=INK2, fontsize=8, va="bottom", zorder=5,
                        bbox=dict(boxstyle="round,pad=0.2", fc="white", ec="none", alpha=0.9))
        ax.set_ylabel(label)
    top = axes[0]
    ymax = top.get_ylim()[1]
    for e, a, b in sp:
        top.annotate(e, (a + (b - a) / 2, 1.0), xycoords=("data", "axes fraction"), xytext=(0, 4),
                     textcoords="offset points", ha="center", va="bottom", color=INK, fontsize=9)
    top.set_ylim(top=ymax)
    axes[-1].xaxis.set_major_formatter(mdates.DateFormatter("%H:%M"))
    axes[-1].set_xlabel("Laptop local time (HWiNFO, 2 s samples); shaded/unshaded bands = one experiment each")
    fig.suptitle(title, color=INK, x=0.01, ha="left", y=0.995, fontsize=12)
    fig.tight_layout()
    dst = os.path.join(rd, "monitoring", "fig_hardware_timeline.png")
    fig.savefig(dst, dpi=150)
    plt.close(fig)
    return dst


def load_means(rd):
    g = {}
    for f in glob.glob(os.path.join(rd, "E*.csv")):
        for r in csv.DictReader(open(f)):
            if r.get("status") == "ok":
                g.setdefault((r["experiment"], r["dataset"]), []).append(float(r["elapsed_sec"]))
    return {k: (st.mean(v), st.stdev(v) if len(v) > 1 else 0.0) for k, v in g.items()}


def times(rd, title):
    m = load_means(rd)
    exps = sorted({e for e, _ in m}, key=lambda e: int(e[1:]))
    sizes = [s for s in SIZES if any(d == s for _, d in m)]
    dst = os.path.join(rd, "monitoring", "fig_times.png")
    if len(sizes) == 1:                                   # Run 3: one size -> horizontal bars
        s = sizes[0]
        fig, ax = plt.subplots(figsize=(9, 3.6))
        vals = [m[(e, s)] for e in exps]
        py = vals[0][0]
        ys = list(range(len(exps)))[::-1]
        ax.barh(ys, [v[0] for v in vals], height=0.55, color=SERIES[0], xerr=[v[1] for v in vals],
                error_kw=dict(ecolor=INK2, lw=1, capsize=3))
        for y, (mu, sd), e in zip(ys, vals, exps):
            ax.annotate("%.1f s  (%.2f× Python's speed)" % (mu, py / mu), (mu + sd, y), xytext=(6, 0),
                        textcoords="offset points", va="center", color=INK, fontsize=9)
        ax.set_yticks(ys, [NAMES.get(e, e) for e in exps])
        ax.set_xlabel("Mean time, %s dataset (s), n = 5; whisker = 1 SD. Shorter is faster" % s)
        ax.set_xlim(0, max(v[0] + v[1] for v in vals) * 1.45)
        ax.grid(axis="y", visible=False)
    else:                                                 # Run 1: time vs size, one line per experiment
        fig, ax = plt.subplots(figsize=(9, 5.5))
        for i, e in enumerate(exps):
            xs = [s for s in sizes if (e, s) in m]
            ys = [m[(e, s)][0] for s in xs]
            # E6 sits almost exactly on E5, so draw it dashed with hollow markers to keep both visible
            dash = dict(ls=(0, (4, 2)), mfc="white", mew=1.5) if e == "E6" else {}
            ax.plot([SIZES.index(s) for s in xs], ys, color=SERIES[i], lw=2, marker="o", ms=5,
                    label=NAMES.get(e, e), zorder=3, **dash)
        ax.set_yscale("log")
        ax.yaxis.set_major_locator(matplotlib.ticker.FixedLocator([2, 5, 10, 20, 50, 100, 200, 500]))
        ax.yaxis.set_major_formatter(matplotlib.ticker.FormatStrFormatter("%g"))
        ax.yaxis.set_minor_formatter(matplotlib.ticker.NullFormatter())
        ax.set_xticks(range(len(sizes)), sizes)
        ax.set_xlabel("Dataset size (1x = 3.46 M log lines)")
        ax.set_ylabel("Mean time (s), log scale")
        ax.legend(frameon=False, fontsize=9, loc="upper left")
    fig.suptitle(title, color=INK, x=0.01, ha="left", fontsize=12)
    fig.tight_layout()
    fig.savefig(dst, dpi=150)
    plt.close(fig)
    return dst


if __name__ == "__main__":
    rd = sys.argv[1]
    run = "Run 1 (popular_urls)" if "run1" in rd else "Run 3 (session_analytics)"
    print(timeline(rd, "%s: what the laptop's CPU was doing during the benchmark" % run))
    print(times(rd, "%s: benchmark times, Extreme power mode" % run))
