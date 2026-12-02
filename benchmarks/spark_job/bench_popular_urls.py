"""
Benchmark entry point shared by E2 (local), E3, E4, E5, E6 (K3s) - popular_urls.

High-cardinality groupBy (~12K unique URLs on NASA 1x, 27M rows at 8x). Real
shuffle work, real distributed aggregation, real top-N merge - this is the
workload Spark is architecturally built for.

Parsing matches sequential_popular_urls.py semantically (URL = 2nd token of the
quoted request) and uses split(), with NO regex in the hot loop - that keeps the
per-row op apples-to-apples with the Python baseline (CPython's re had been
Python's unfair edge).

TUNING NOTE (Phase 9, measured - do not "optimise" these again without re-measuring
COLD): a warm in-session A/B suggested substring_index + 16MB input partitions was
~19% faster than split + Spark's default 128MB. That A/B was INVALID: it ran every
variant in one long-lived JVM, so JIT and whole-stage codegen were already hot and
high partition counts looked free. Re-measured properly (every run a fresh
spark-submit, i.e. a fresh JVM, which is what the real harness does), the ranking
INVERTS - mean of 2 cold runs, E5 (4 executors x 2 cores):

    8x:  split+default 34.0s | split+minPartNum24 33.0s | subidx+default 35.9s | subidx+minPart24 35.5s
    1x:  split+default 11.6s | split+minPartNum24 13.0s | subidx+default 12.3s | subidx+minPart24 13.1s

So Spark's defaults were already right here. More input partitions means more
shuffle blocks (178 map tasks x 16 reduce = 2848 vs 368) and more per-task
overhead than a ~30s cold job can amortise. Left at defaults deliberately.

Where the time actually goes (warm component breakdown, 8x, 4 exec x 2 cores):
scan+count only 9.2s | +extract ~free (3-5s) | +groupBy 22.9s | +sort/limit/write ~free.
The high-cardinality groupBy shuffle dominates; Spark's row-materialisation cost on
line-oriented TEXT input (~375K rows/s/core bare scan vs CPython's ~960K rows/s/core
for its whole pipeline) is the structural reason a 8-core cluster only reaches rough
parity with 1 CPython core on this workload.

Wall-clock measured INSIDE the job, after _warmup_executors() has forced every
executor to register and run a real task - JVM / pod cold start excluded. Emits:

    [bench] elapsed_sec=<float> warmup_sec=<float> tag=<tag> records=<n>

Deployed to /shared/results/_bench/ (NFS, mounted in driver pods) and run via
local:///shared/results/_bench/bench_popular_urls.py. Python 3.8 runtime.
"""
import argparse
import os
import sys
import time

sys.path.insert(0, "/opt/spark/app")

from configs.session import get_session  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

TOP_N = 100
# Overridable for cold A/B sweeps (each run is a FRESH JVM, which is the only
# valid way to compare - a warm in-session sweep flatters high partition counts
# because JIT and codegen are already hot).
#   BENCH_PARSE       = subidx | split | regex      (default subidx)
#   BENCH_MAXPARTBYTES= e.g. 134217728b             (default: Spark's own 128MB)
#   BENCH_MINPARTNUM  = e.g. 24                     (default: unset)
PARSE = os.environ.get("BENCH_PARSE", "split")
MAXPARTBYTES = os.environ.get("BENCH_MAXPARTBYTES", "")
MINPARTNUM = os.environ.get("BENCH_MINPARTNUM", "")


def _burn(_):
    total = 0
    for i in range(80000):
        total += i * i
    return total


def _warmup_executors(spark):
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

        if MAXPARTBYTES:
            spark.conf.set("spark.sql.files.maxPartitionBytes", MAXPARTBYTES)
        if MINPARTNUM:
            spark.conf.set("spark.sql.files.minPartitionNum", MINPARTNUM)

        t0 = time.perf_counter()
        raw = spark.read.text(a.input)
        q = '"'
        if PARSE == "split":
            url = F.split(F.element_at(F.split("value", q), 2), " ").getItem(1)
        elif PARSE == "regex":
            url = F.regexp_extract("value", q + r"\S+ (\S+)", 1)
        else:
            # substring_index(value, '"', 2)  -> up to the 2nd quote
            # substring_index(that,  '"', -1) -> 'METHOD URL PROTOCOL'
            # then the 2nd space-token of that -> URL
            req = F.substring_index(F.substring_index("value", q, 2), q, -1)
            url = F.substring_index(F.substring_index(req, " ", 2), " ", -1)
        counts = (raw.select(url.alias("url"))
                     .filter((F.col("url").isNotNull()) & (F.col("url") != ""))
                     .groupBy("url").count()
                     .orderBy(F.col("count").desc(), F.col("url").asc())
                     .limit(TOP_N))
        counts.write.mode("overwrite").parquet(os.path.join(a.output, a.tag))
        elapsed = time.perf_counter() - t0

        # Report sum of top-N counts (sanity check; not the total rows).
        n = sum(r["count"] for r in spark.read.parquet(os.path.join(a.output, a.tag)).collect())
        print("[bench] elapsed_sec=%.3f warmup_sec=%.3f tag=%s records=%d "
              "parse=%s parts=%d" % (
                  elapsed, warmup, a.tag, n, PARSE, raw.rdd.getNumPartitions()), flush=True)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
