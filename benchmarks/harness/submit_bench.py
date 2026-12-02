#!/usr/bin/env python3
"""Ad-hoc submitter for one-off bench/diagnostic scripts on the cluster.

Reuses the API's own build_spark_submit_argv (so SA, image, volumes, pod
template and node selector all match the real path), overrides DA/executor
knobs, swaps in an arbitrary payload script, waits, prints matching log lines.

    python3 submit_bench.py <pod-name> <local:///path/script.py> [args...]
"""
import json
import os
import subprocess
import sys
import time

NS = "log-analysis"
DROP = ["spark.dynamicAllocation.shuffleTracking.enabled",
        "spark.dynamicAllocation.minExecutors",
        "spark.dynamicAllocation.initialExecutors",
        "spark.dynamicAllocation.maxExecutors",
        "spark.dynamicAllocation.executorIdleTimeout"]


def main():
    pod, script, extra = sys.argv[1], sys.argv[2], sys.argv[3:]
    code = ("import json; from app.api import spark_submit as s; "
            "print(json.dumps(s.build_spark_submit_argv(%r,'status_codes','8x')))" % pod)
    p = subprocess.run(["kubectl", "exec", "-n", NS, "deploy/log-analysis-api", "--",
                        "python3", "-c", code], capture_output=True, text=True)
    if p.returncode != 0 or not p.stdout.strip():
        print("argv fetch failed rc=%s err=%s" % (p.returncode, p.stderr[-500:]))
        return 1
    argv = json.loads(p.stdout.strip().splitlines()[-1])
    pi = next(i for i, a in enumerate(argv) if a.startswith("local:///opt/spark/app/"))
    head, out, confs, order, i = argv[:pi], [], {}, [], 0
    while i < len(head):
        if head[i] == "--conf":
            k, v = head[i + 1].split("=", 1)
            confs[k] = v
            order.append(k)
            i += 2
        else:
            out.append(head[i])
            i += 1
    for k in DROP:
        confs.pop(k, None)
    confs["spark.dynamicAllocation.enabled"] = "false"
    confs["spark.executor.instances"] = "4"
    confs["spark.kubernetes.submission.waitAppCompletion"] = "false"
    for k in ("spark.executor.instances", "spark.kubernetes.submission.waitAppCompletion"):
        if k not in order:
            order.append(k)
    for k in order:
        if k in confs:
            out += ["--conf", "%s=%s" % (k, confs[k])]
    out += [script] + extra

    sub = subprocess.run(["kubectl", "exec", "-n", NS, "deploy/log-analysis-api", "--"] + out,
                         capture_output=True, text=True, timeout=600)
    if sub.returncode != 0:
        print("submit failed: %s" % sub.stderr[-800:])
        return 1
    phase = ""
    for _ in range(360):
        phase = subprocess.run(["kubectl", "get", "pod", pod, "-n", NS, "-o",
                                "jsonpath={.status.phase}"], capture_output=True,
                               text=True).stdout.strip()
        if phase in ("Succeeded", "Failed"):
            break
        time.sleep(10)
    print("phase=%s" % phase)
    logs = subprocess.run(["kubectl", "logs", pod, "-n", NS], capture_output=True, text=True).stdout
    # BENCH_GREP: comma-separated substrings to surface from the driver log.
    pats = os.environ.get("BENCH_GREP", "AB,RESULT,Error:,Exception").split(",")
    for ln in logs.splitlines():
        if any(p in ln for p in pats):
            print(ln)
    # BENCH_KEEP=1 leaves the driver pod up so its logs stay readable afterwards.
    if os.environ.get("BENCH_KEEP") != "1":
        subprocess.run(["kubectl", "delete", "pod", pod, "-n", NS, "--ignore-not-found",
                        "--wait=false"], capture_output=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
