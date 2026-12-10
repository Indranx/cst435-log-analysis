"""Run 4 analysis: align every monitor to each measured run's timed window and summarise per config.

    python analyze_run4.py <sweep_dir>        e.g. results/run4_monitoring/sweep_8x

Inputs (written by run4_sweep.sh):
  <cfg>.csv                         per-run elapsed (E7_*: sequential script; E*_local/_nfs: run_experiment.py)
  <cfg>/<node>/{mpstat,vmstat,iostat,sar_net}.txt, started_utc.txt     VM monitors (VM clock, UTC)
  <cfg>/host_typeperf.csv           laptop monitor (laptop local time, UTC+8)
  raw/eventlog/spark-*              Spark event logs (task metrics; window = last job end - elapsed)
Timed window per run: Spark -> [last JobEnd - elapsed_sec, last JobEnd] (master clock);
                      Python -> [CSV timestamp - elapsed_sec, CSV timestamp] (master clock).
VM clocks were measured 1.2-1.7 s ahead of the laptop (console.log); windows are trimmed 2 s at each
end, so 1 s monitor samples never straddle a run boundary.
Writes <sweep_dir>/analysis_runs.csv (one row per measured run) and analysis_summary.txt (per config).
"""
import csv
import glob
import json
import os
import re
import sys
from datetime import datetime, timedelta, timezone

UTC = timezone.utc
NODES = ["k3s-master", "k3s-worker-1", "k3s-worker-2"]
LAPTOP_OFFSET = timedelta(hours=8)      # laptop local = UTC+8
TRIM = 2.0


def mean(xs):
    xs = [x for x in xs if x is not None]
    return sum(xs) / len(xs) if xs else float("nan")


# ---------------------------------------------------------------- VM monitors
def _day(d):
    with open(os.path.join(d, "started_utc.txt")) as fh:
        return fh.read().strip()[:10]


def _ts(day, hms):
    return datetime.strptime(day + "T" + hms, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC)


def parse_mpstat(d):
    """-> list of (ts, cpu, usr, sys, iowait, steal, idle)"""
    day, out = _day(d), []
    for ln in open(os.path.join(d, "mpstat.txt")):
        f = ln.split()
        if len(f) == 12 and re.match(r"\d\d:\d\d:\d\d$", f[0]) and f[1] != "CPU":
            usr, nice, sys_, iow, irq, soft, steal = map(float, f[2:9])
            out.append((_ts(day, f[0]), f[1], usr + nice, sys_ + irq + soft, iow, steal, float(f[11])))
    return out


def parse_vmstat(d):
    out, hdr = [], None
    for ln in open(os.path.join(d, "vmstat.txt")):
        f = ln.split()
        if f and f[0] == "r":
            hdr = f
        elif hdr and f and f[0].isdigit():
            ts = datetime.strptime(f[-2] + "T" + f[-1], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC)
            row = dict(zip(hdr, map(float, f[:len(hdr) - 1])))
            out.append((ts, row))
    return out


def parse_sar(d):
    day, out = _day(d), []
    for ln in open(os.path.join(d, "sar_net.txt")):
        f = ln.split()
        if len(f) >= 6 and re.match(r"\d\d:\d\d:\d\d$", f[0]) and re.match(r"(ens|eth|enp)", f[1]):
            out.append((_ts(day, f[0]), f[1], float(f[4]), float(f[5])))   # rxkB/s, txkB/s
    return out


def parse_iostat(d):
    out, ts, hdr = [], None, None
    for ln in open(os.path.join(d, "iostat.txt")):
        f = ln.split()
        if not f:
            continue
        if re.match(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d", f[0]):
            ts = datetime.strptime(f[0][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC)
        elif f[0] == "Device":
            hdr = f
        elif hdr and ts and len(f) == len(hdr) and not f[0].startswith(("dm-", "loop", "sr")):
            r = dict(zip(hdr[1:], map(float, f[1:])))
            out.append((ts, f[0], r.get("rkB/s", 0.0), r.get("%util", 0.0), r.get("r_await", 0.0)))
    return out


def node_stats(mon, t0, t1):
    mp, vm, sa, io = mon
    w = lambda ts: t0 <= ts <= t1
    allc = [r for r in mp if w(r[0]) and r[1] == "all"]
    per = {}
    for r in mp:
        if w(r[0]) and r[1] != "all":
            per.setdefault(r[1], []).append(100 - r[6])
    vms = [r for ts, r in vm if w(ts)]
    rx = {}
    for ts, ifc, r, t in sa:
        if w(ts):
            rx.setdefault(ts, 0.0)
            rx[ts] += r
    ios = [r for r in io if w(r[0])]
    dev = max({r[1] for r in ios}, key=lambda dv: sum(x[2] for x in ios if x[1] == dv)) if ios else None
    ios = [r for r in ios if r[1] == dev]
    return dict(
        usr=mean([r[2] for r in allc]), sys=mean([r[3] for r in allc]), iowait=mean([r[4] for r in allc]),
        steal=mean([r[5] for r in allc]), busy=mean([100 - r[6] for r in allc]),
        busy_per_vcpu=" ".join("%.0f" % mean(v) for k, v in sorted(per.items())),
        runq=mean([r.get("r") for r in vms]), runq_max=max([r.get("r", 0) for r in vms] or [0]),
        swap_io=sum(r.get("si", 0) + r.get("so", 0) for r in vms), free_min_mb=min([r.get("free", 0) for r in vms] or [0]) / 1024,
        net_rx_mbs=mean(list(rx.values())) / 1024, net_rx_mb_total=sum(rx.values()) / 1024,
        disk_rmb_s=mean([r[2] for r in ios]) / 1024, disk_util=mean([r[3] for r in ios]))


# ---------------------------------------------------------------- laptop monitor
def parse_typeperf(path):
    rows = list(csv.reader(open(path, encoding="utf-8", errors="replace")))
    hdr = rows[0]
    idx = {h: i for i, h in enumerate(hdr)}
    cpu_cols = [i for h, i in idx.items() if re.search(r"\\Processor\(\d+\)\\% Processor Time$", h)]
    tot_col = next((i for h, i in idx.items() if h.endswith("\\Processor(_Total)\\% Processor Time")), None)
    find = lambda s: next((i for h, i in idx.items() if h.endswith(s)), None)
    perf, util, freq, ql = (find("\\% Processor Performance"), find("\\% Processor Utility"),
                            find("\\Processor Frequency"), find("\\Processor Queue Length"))
    vmx = [i for h, i in idx.items() if "vmware-vmx" in h and h.endswith("% Processor Time")]
    out = []
    for r in rows[1:]:
        try:
            ts = datetime.strptime(r[0], "%m/%d/%Y %H:%M:%S.%f") - LAPTOP_OFFSET
        except ValueError:
            continue
        val = lambda i: float(r[i]) if i is not None and i < len(r) and r[i].strip() else None
        cpus = [val(i) for i in cpu_cols]
        if None in cpus:
            continue
        out.append(dict(ts=ts.replace(tzinfo=UTC), cpus=cpus, total=val(tot_col), perf=val(perf),
                        util=val(util), freq=val(freq), ql=val(ql),
                        vmx=sum(v for v in (val(i) for i in vmx) if v is not None)))
    return out


def host_stats(tp, t0, t1, skew):
    s = [r for r in tp if t0 <= r["ts"] + skew <= t1]
    if not s:
        return {}
    return dict(host_cpu=mean([r["total"] for r in s]),
                host_lcpu_gt90=mean([sum(c > 90 for c in r["cpus"]) for r in s]),
                host_perf=mean([r["perf"] for r in s]), host_perf_min=min(r["perf"] or 0 for r in s),
                host_util=mean([r["util"] for r in s]), host_freq=mean([r["freq"] for r in s]),
                host_queue=mean([r["ql"] for r in s]), vmx_lcpus=mean([r["vmx"] for r in s]) / 100)


# ---------------------------------------------------------------- Spark event logs
def parse_eventlog(path):
    app = dict(tasks=[], job_end=[], execs={}, pod=None)
    for ln in open(path):
        ev = json.loads(ln)
        e = ev.get("Event")
        if e == "SparkListenerEnvironmentUpdate":
            app["pod"] = ev["Spark Properties"].get("spark.kubernetes.driver.pod.name")
            app["cores"] = int(ev["Spark Properties"].get("spark.executor.cores", "1"))
        elif e == "SparkListenerExecutorAdded":
            app["execs"][ev["Executor ID"]] = ev["Executor Info"]["Host"]
        elif e == "SparkListenerJobEnd":
            app["job_end"].append(ev["Completion Time"])
        elif e == "SparkListenerTaskEnd":
            ti, tm = ev["Task Info"], ev.get("Task Metrics") or {}
            app["tasks"].append(dict(launch=ti["Launch Time"], finish=ti["Finish Time"], exec=ti["Executor ID"],
                                     run=tm.get("Executor Run Time", 0) / 1e3, cpu=tm.get("Executor CPU Time", 0) / 1e9,
                                     gc=tm.get("JVM GC Time", 0) / 1e3,
                                     inb=(tm.get("Input Metrics") or {}).get("Bytes Read", 0)))
    return app


def spark_stats(app, t0ms, t1ms, elapsed, records):
    ts = [t for t in app["tasks"] if t["launch"] >= t0ms - 500]
    run, cpu = sum(t["run"] for t in ts), sum(t["cpu"] for t in ts)
    slots = len(app["execs"]) * app.get("cores", 2)
    return dict(n_exec=len(app["execs"]), slots=slots, tasks=len(ts), task_run_s=run, task_cpu_s=cpu,
                task_gc_s=sum(t["gc"] for t in ts), input_mb=sum(t["inb"] for t in ts) / 1e6,
                cpu_busy_pct=100 * cpu / run if run else float("nan"),
                slot_util_pct=100 * run / (slots * elapsed) if slots else float("nan"),
                cpu_us_per_row=1e6 * cpu / records if records else float("nan"))


# ---------------------------------------------------------------- main
def main(sd):
    ds = os.path.basename(os.path.normpath(sd)).split("_")[-1]     # sweep_8x -> 8x
    skew = timedelta(seconds=1.4)
    m = re.findall(r"clock k3s-master: (\S+)\s+laptop: (\S+)", open(os.path.join(sd, "console.log")).read())
    if m:
        a, b = m[-1]
        skew = datetime.fromisoformat(a[:26]) - datetime.fromisoformat(b[:26])
    apps = {}
    for p in glob.glob(os.path.join(sd, "raw", "eventlog", "spark-*")):
        a = parse_eventlog(p)
        if a["pod"]:
            apps[a["pod"]] = a
    rows = []
    for cfgcsv in sorted(glob.glob(os.path.join(sd, "E*.csv"))):
        cfg = os.path.basename(cfgcsv)[:-4]
        cdir = os.path.join(sd, cfg)
        mons = {n: (parse_mpstat(os.path.join(cdir, n)), parse_vmstat(os.path.join(cdir, n)),
                    parse_sar(os.path.join(cdir, n)), parse_iostat(os.path.join(cdir, n))) for n in NODES}
        tp = parse_typeperf(os.path.join(cdir, "host_typeperf.csv"))
        for r in csv.DictReader(open(cfgcsv)):
            if r["status"] != "ok" or r["dataset"] != ds:   # master CSVs also hold dry-run rows
                continue
            el, rec = float(r["elapsed_sec"]), int(r["records"])
            row = dict(config=cfg, run=r["run_idx"], elapsed=el)
            if r.get("job_id"):
                app = apps.get(r["job_id"])
                if not app:
                    print("no event log for", r["job_id"]); continue
                t1ms = max(app["job_end"]); t0ms = t1ms - el * 1000
                row.update(spark_stats(app, t0ms, t1ms, el, rec))
                t1 = datetime.fromtimestamp(t1ms / 1000, UTC)
            else:
                t1 = datetime.strptime(r["timestamp"], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC)
            t0 = t1 - timedelta(seconds=el)
            a, b = t0 + timedelta(seconds=TRIM), t1 - timedelta(seconds=TRIM)
            for n in NODES:
                for k, v in node_stats(mons[n], a, b).items():
                    row[n.replace("k3s-", "") + "." + k] = v
            row.update(host_stats(tp, a, b, skew))
            rows.append(row)
    keys = []
    for r in rows:
        keys += [k for k in r if k not in keys]
    with open(os.path.join(sd, "analysis_runs.csv"), "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=keys)
        w.writeheader()
        w.writerows(rows)
    with open(os.path.join(sd, "analysis_summary.txt"), "w") as fh:
        fh.write("clock skew master-laptop: %.2f s\n" % skew.total_seconds())
        for cfg in dict.fromkeys(r["config"] for r in rows):
            rs = [r for r in rows if r["config"] == cfg]
            fh.write("\n== %s  (n=%d)\n" % (cfg, len(rs)))
            for k in keys[2:]:
                vals = [r.get(k) for r in rs]
                if all(isinstance(v, (int, float)) for v in vals):
                    fh.write("  %-28s %10.2f   runs: %s\n" % (k, mean(vals), " ".join("%.1f" % v for v in vals)))
                else:
                    fh.write("  %-28s %s\n" % (k, " | ".join(str(v) for v in vals)))
    print(open(os.path.join(sd, "analysis_summary.txt")).read())


if __name__ == "__main__":
    main(sys.argv[1])
