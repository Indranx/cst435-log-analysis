"""
E7 - sequential pure-Python baseline for the log_analytics workload.

Second workload for the E7-E12 parallel set (see the sprint plan and
coding/benchmarks/spark_job/bench_log_analytics.py for the full rationale).
Fairness rule: Python gets the SAME 5 aggregations as Spark, computed in the
SAME single streaming pass (5 dict/Counter objects updated per line) - it is
not handicapped to one aggregation just because it's sequential. If the
cluster still doesn't win here, it's genuinely 8 cores vs 1, not a query-shape
artifact.

No Spark, no Kubernetes. Streams the NCSA Common log line by line, extracts
host / hour / method / url / status / bytes via str.split (NO regex - keeps
the hot op apples-to-apples with the Spark bench), and updates 5 counters:
  1. requests per hour        Counter[hour] += 1
  2. bytes per hour           Counter[hour] += bytes
  3. status code distribution Counter[status] += 1
  4. URL counts -> top-100    Counter[url] += 1, sorted at the end
  5. host counts -> top-20    Counter[host] += 1, sorted at the end

Timing span = open+read+parse+5-way-count+topN+write (process start-up
excluded), matching E1's contract in refs/benchmarks.md.

    python3 sequential_log_analytics.py --dataset 1x --runs 5 --warmup 1 \
        --results-csv .../benchmarks/results/E7.csv
"""
import argparse
import csv
import os
import time
from collections import Counter

DATASETS = "/shared/datasets"
OUT_ROOT = "/shared/results/_bench/out"
TOP_URLS = 100
TOP_HOSTS = 20


def run_once(path, out_dir):
    t0 = time.perf_counter()
    req_hour = Counter()
    bytes_hour = Counter()
    status_dist = Counter()
    url_counts = Counter()
    host_counts = Counter()
    total = 0
    with open(path, "r", encoding="latin-1") as fh:
        for line in fh:
            # host - - [dd/Mon/yyyy:HH:MM:SS -zzzz] "METHOD URL PROTOCOL" status bytes
            parts = line.split('"')
            if len(parts) < 3:
                continue
            prefix, req, tail = parts[0], parts[1], parts[2]

            pre_tok = prefix.split(" ")
            host = pre_tok[0] if pre_tok else ""
            bracket_idx = prefix.find("[")
            # chars 13-14 of "dd/Mon/yyyy:HH:MM:SS -zzzz" are the HH field.
            hour = prefix[bracket_idx + 13:bracket_idx + 15] if bracket_idx != -1 else ""

            req_tok = req.split(" ")
            if len(req_tok) < 2:
                continue
            url = req_tok[1]
            if not url:
                continue

            tail_tok = tail.strip().split(" ")
            status = tail_tok[0] if tail_tok else ""
            bytes_raw = tail_tok[1] if len(tail_tok) > 1 else "0"
            nbytes = 0 if bytes_raw == "-" else int(bytes_raw) if bytes_raw.isdigit() else 0

            req_hour[hour] += 1
            bytes_hour[hour] += nbytes
            status_dist[status] += 1
            url_counts[url] += 1
            host_counts[host] += 1
            total += 1

    top_urls = sorted(url_counts.items(), key=lambda it: (-it[1], it[0]))[:TOP_URLS]
    top_hosts = sorted(host_counts.items(), key=lambda it: (-it[1], it[0]))[:TOP_HOSTS]

    os.makedirs(out_dir, exist_ok=True)

    def write_counter(name, counter):
        with open(os.path.join(out_dir, name + ".csv"), "w", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(["key", "count"])
            for k, v in sorted(counter.items()):
                w.writerow([k, v])

    def write_top(name, rows, val_col):
        with open(os.path.join(out_dir, name + ".csv"), "w", newline="") as fh:
            w = csv.writer(fh)
            w.writerow([val_col, "count"])
            for k, v in rows:
                w.writerow([k, v])

    write_counter("requests_per_hour", req_hour)
    write_counter("bytes_per_hour", bytes_hour)
    write_counter("status_dist", status_dist)
    write_top("top_urls", top_urls, "url")
    write_top("top_hosts", top_hosts, "host")

    return time.perf_counter() - t0, total


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True, choices=["1x", "2x", "4x", "8x", "16x", "32x"])
    ap.add_argument("--runs", type=int, default=5)
    ap.add_argument("--warmup", type=int, default=1)
    ap.add_argument("--results-csv", required=True)
    ap.add_argument("--experiment", default="E7")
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
