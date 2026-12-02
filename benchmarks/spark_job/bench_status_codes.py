"""
Benchmark entry point shared by E2 (local), E3, E4, E5, E6 (K3s).

Workload is the *status-code count* with the same work per row as E1 (one
anchored regex per line, extract the status group, aggregate). It does NOT go
through app/spark/dependencies/parser.py — that parser emits 6 columns and
forces a to_timestamp pass because of the trailing .filter(timestamp.isNotNull()),
so Catalyst cannot prune. Benchmarking the parser would compare apples (Python:
1 regex) to oranges (Spark: 7 regexp_extract + to_timestamp parse). The API
still uses parse_logs; this bench measures the pure scan -> single-regex ->
groupBy -> count pipeline on the SAME data, so framework overhead is the only
free variable between E1 and E2-E6.

Wall-clock is measured INSIDE the job, after _warmup_executors() has forced
every executor to register and run a real task - so JVM / executor pod cold
start is excluded (an earlier revision measured straight from getOrCreate,
which inflated small-dataset runs by 15-25s of pod startup). Emits:

    [bench] elapsed_sec=<float> warmup_sec=<float> tag=<tag> records=<n>

Deployed to /shared/results/_bench/ (NFS, mounted in driver pods) and run via
local:///shared/results/_bench/bench_status_codes.py so no image rebuild/push
is needed. Python 3.8 runtime (apache/spark:3.5.3-python3 base).
"""
import argparse
import os
import sys
import time

sys.path.insert(0, "/opt/spark/app")

from configs.session import get_session  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

# Same shape as benchmarks/sequential/sequential_status_codes.py's regex:
# structurally-valid NCSA Common log line, status captured as the single group.
# Java regex engine (used by regexp_extract) supports (?:...) and {n} the same
# way Python's re does, so the two engines accept the same lines.
STATUS_PATTERN = (
    r'^\S+ \S+ \S+ \[(?:0[1-9]|[12]\d|3[01])/'
    r'(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)'
    r'/\d{4}:(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d [+-]\d{4}\] "[^"]*" (\d{3}) \S+\s*$'
)


def _burn(_):
    total = 0
    for i in range(80000):
        total += i * i
    return total


def _warmup_executors(spark):
    """Force every expected executor to be registered and have run a real task.

    Static mode: N = spark.executor.instances; this returns as soon as all N
    have each run at least one task.
    Dynamic mode: N = spark.dynamicAllocation.maxExecutors; we submit enough
    tiny CPU-burn tasks that the scheduler has pending work until DA reaches max.
    """
    conf = spark.conf
    try:
        target = int(conf.get("spark.executor.instances"))
    except Exception:
        try:
            target = int(conf.get("spark.dynamicAllocation.maxExecutors"))
        except Exception:
            target = 4
    try:
        cores = int(conf.get("spark.executor.cores"))
    except Exception:
        cores = 2
    parts = max(target * cores * 20, 40)
    sc = spark.sparkContext
    sc.parallelize(range(parts), parts).map(_burn).count()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--output", required=True)
    ap.add_argument("--tag", required=True)
    a = ap.parse_args()

    spark = get_session("bench-" + a.tag)
    try:
        tw = time.perf_counter()
        _warmup_executors(spark)
        warmup = time.perf_counter() - tw

        t0 = time.perf_counter()
        raw = spark.read.text(a.input)
        status = F.regexp_extract("value", STATUS_PATTERN, 1)
        counts = (raw.select(status.alias("status"))
                     .filter(F.col("status") != "")
                     .groupBy("status").count()
                     .orderBy("status"))
        counts.write.mode("overwrite").parquet(os.path.join(a.output, a.tag))
        elapsed = time.perf_counter() - t0

        n = sum(r["count"] for r in spark.read.parquet(os.path.join(a.output, a.tag)).collect())
        print("[bench] elapsed_sec=%.3f warmup_sec=%.3f tag=%s records=%d" % (
            elapsed, warmup, a.tag, n), flush=True)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
