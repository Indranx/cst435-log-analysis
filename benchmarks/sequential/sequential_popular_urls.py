"""
E1 - sequential pure-Python baseline for the popular_urls analysis.

No Spark, no Kubernetes. Streams the NCSA Common log line by line, extracts the
URL from the quoted request via str.split (NO regex: keeps the hot op apples-to-
apples with the Spark bench, which also uses split), counts URLs with
collections.Counter, then top-100 by (count desc, url asc) and writes as CSV.

Timing span = open+read+split+count+topN+write (process start-up excluded) per
refs/benchmarks.md.

    python3 sequential_popular_urls.py --dataset 1x --runs 5 --warmup 1 \
        --results-csv .../benchmarks/results/E1.csv

Warm-up rows are written with run_idx=0, status=warmup.
"""
import argparse
import csv
import os
import time
from collections import Counter

DATASETS = "/shared/datasets"
OUT_ROOT = "/shared/results/_bench/out"
TOP_N = 100


def run_once(path, out_dir):
    t0 = time.perf_counter()
    counts = Counter()
    # Local-bind hot-loop refs (CPython bytecode micro-opt: LOAD_FAST vs LOAD_GLOBAL).
    with open(path, "r", encoding="latin-1") as fh:
        for line in fh:
            # NCSA Common: host - - [date] "METHOD URL PROTOCOL" status bytes
            # Split on the quote char: parts[0]=prefix, parts[1]=request, parts[2]=suffix.
            parts = line.split('"')
            if len(parts) < 3:
                continue
            req = parts[1].split(" ")
            if len(req) < 2:
                continue
            url = req[1]
            if not url:
                continue
            counts[url] += 1
    # Top-N by (count desc, url asc) - matches app/spark/jobs/popular_urls.py's orderBy.
    top = sorted(counts.items(), key=lambda it: (-it[1], it[0]))[:TOP_N]
    os.makedirs(out_dir, exist_ok=True)
    with open(os.path.join(out_dir, "popular_urls.csv"), "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["url", "count"])
        for url, c in top:
            w.writerow([url, c])
    return time.perf_counter() - t0, sum(counts.values())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True, choices=["1x", "2x", "4x", "8x", "16x", "32x"])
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
