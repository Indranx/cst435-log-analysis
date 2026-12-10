"""Summarise a Spark event log per stage: wall time, summed task run/CPU/GC time, spill, shuffle and input.

    python3 diag_eventlog.py <eventlog_file>
"""
import json
import sys

KEYS = {
    "internal.metrics.executorRunTime": "run_ms",
    "internal.metrics.executorCpuTime": "cpu_ns",
    "internal.metrics.jvmGCTime": "gc_ms",
    "internal.metrics.memoryBytesSpilled": "spill_mem",
    "internal.metrics.diskBytesSpilled": "spill_disk",
    "internal.metrics.shuffle.write.bytesWritten": "shw",
    "internal.metrics.shuffle.read.localBytesRead": "shr_l",
    "internal.metrics.shuffle.read.remoteBytesRead": "shr_r",
    "internal.metrics.input.bytesRead": "in_bytes",
    "internal.metrics.output.bytesWritten": "out_bytes",
}


def mb(x):
    return "%.0f" % (x / 1e6)


def main(path):
    stages = []
    stage_job = {}
    with open(path) as fh:
        for line in fh:
            ev = json.loads(line)
            e = ev.get("Event")
            if e == "SparkListenerJobStart":
                for s in ev.get("Stage IDs", []):
                    stage_job[s] = ev["Job ID"]
            elif e == "SparkListenerStageCompleted":
                si = ev["Stage Info"]
                m = {v: 0 for v in KEYS.values()}
                for acc in si.get("Accumulables", []):
                    k = KEYS.get(acc.get("Name"))
                    if k:
                        m[k] = float(acc.get("Value", 0))
                wall = (si.get("Completion Time", 0) - si.get("Submission Time", 0)) / 1000.0
                stages.append((si["Stage ID"], stage_job.get(si["Stage ID"], -1), si["Stage Name"][:38],
                               si["Number of Tasks"], wall, m))
    print("%-5s %-4s %-38s %5s %7s %8s %8s %6s %9s %9s %8s %8s %8s" % (
        "stage", "job", "name", "tasks", "wall_s", "run_s", "cpu_s", "gc_s", "spill_mem", "spill_dsk",
        "shw_MB", "shr_MB", "in_MB"))
    tot = {v: 0 for v in KEYS.values()}
    tw = 0
    for sid, job, name, nt, wall, m in sorted(stages):
        tw += wall
        for k in tot:
            tot[k] += m[k]
        print("%-5d %-4d %-38s %5d %7.1f %8.1f %8.1f %6.1f %9s %9s %8s %8s %8s" % (
            sid, job, name, nt, wall, m["run_ms"] / 1000, m["cpu_ns"] / 1e9, m["gc_ms"] / 1000,
            mb(m["spill_mem"]), mb(m["spill_disk"]), mb(m["shw"]), mb(m["shr_l"] + m["shr_r"]),
            mb(m["in_bytes"])))
    print("TOTAL stages=%d sum_wall=%.1f run=%.1f cpu=%.1f gc=%.1f spill_mem_MB=%s spill_disk_MB=%s "
          "shuffle_write_MB=%s input_MB=%s" % (
              len(stages), tw, tot["run_ms"] / 1000, tot["cpu_ns"] / 1e9, tot["gc_ms"] / 1000,
              mb(tot["spill_mem"]), mb(tot["spill_disk"]), mb(tot["shw"]), mb(tot["in_bytes"])))


if __name__ == "__main__":
    main(sys.argv[1])
