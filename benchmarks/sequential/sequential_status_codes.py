"""
E1 - sequential pure-Python baseline for the status_codes analysis.

No Spark, no Kubernetes. Streams the NCSA Common log line by line, applies the
SAME acceptance rules as app/spark/dependencies/parser.py (regex match + valid
timestamp + 3-digit status), counts statuses with collections.Counter and
writes (status,count) as CSV. Timing span = open+read+parse+count+write
(process start-up excluded) per refs/benchmarks.md.

    python3 sequential_status_codes.py --dataset 1x --runs 5 --warmup 1 \
        --results-csv /home/k3sadmin/cst435/coding/benchmarks/results/E1.csv

Warm-up rows are written with run_idx=0, status=warmup.
"""
import argparse
import csv
import os
import re
import time
from collections import Counter

DATASETS = "/shared/datasets"
OUT_ROOT = "/shared/results/_bench/out"

MON = "(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)"
# Same shape as schema.LOG_PATTERN, with the timestamp structurally validated
# (Spark drops rows whose to_timestamp() is null).
LINE = re.compile(
    r'^\S+ \S+ \S+ \[(?:0[1-9]|[12]\d|3[01])/' + MON +
    r'/\d{4}:(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d [+-]\d{4}\] "[^"]*" (\d{3}) \S+\s*$'
)


def run_once(path, out_dir):
    t0 = time.perf_counter()
    counts = Counter()
    match = LINE.match
    with open(path, "r", encoding="latin-1") as fh:
        for line in fh:
            m = match(line)
            if m:
                counts[m.group(1)] += 1
    os.makedirs(out_dir, exist_ok=True)
    with open(os.path.join(out_dir, "status_codes.csv"), "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["status", "count"])
        for k in sorted(counts, key=int):
            w.writerow([int(k), counts[k]])
    return time.perf_counter() - t0, sum(counts.values())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True, choices=["1x", "2x", "4x", "8x"])
    ap.add_argument("--runs", type=int, default=5)
    ap.add_argument("--warmup", type=int, default=1)
    ap.add_argument("--results-csv", required=True)
    ap.add_argument("--experiment", default="E1")
    a = ap.parse_args()

    path = os.path.join(DATASETS, a.dataset + ".log")
    new = not os.path.exists(a.results_csv)
    with open(a.results_csv, "a", newline="") as fh:
        w = csv.writer(fh)
        if new:
            w.writerow(["experiment", "dataset", "run_idx", "elapsed_sec",
                        "status", "records", "timestamp"])
        for i in range(a.warmup + a.runs):
            warm = i < a.warmup
            idx = 0 if warm else i - a.warmup + 1
            out = os.path.join(OUT_ROOT, "%s_%s_%d" % (a.experiment, a.dataset, idx))
            el, n = run_once(path, out)
            w.writerow([a.experiment, a.dataset, idx, "%.3f" % el,
                        "warmup" if warm else "ok", n,
                        time.strftime("%Y-%m-%dT%H:%M:%S")])
            fh.flush()
            print("%s %s run=%d elapsed=%.2fs rows=%d" % (a.experiment, a.dataset, idx, el, n), flush=True)


if __name__ == "__main__":
    main()
