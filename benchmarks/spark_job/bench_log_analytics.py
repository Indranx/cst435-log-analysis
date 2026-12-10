"""
Benchmark entry point shared by E8 (local), E10, E11, E12 (K3s) - log_analytics.

Second workload for the E7-E12 parallel set. Same six
environments, same harness, same N=5+1 contract as E1-E6/popular_urls; the ONLY
variable changed is per-row work:

    popular_urls (E1-E6): 1 field extracted (url), 1 aggregation (count by url).
    log_analytics (E7-E12): 6 fields extracted (host, hour, method, url, status,
    bytes), 5 aggregations computed from the SAME parsed DataFrame:
      1. requests per hour        groupBy(hour).count()
      2. bytes per hour           groupBy(hour).sum(bytes)
      3. status code distribution groupBy(status).count()
      4. top-100 URLs             groupBy(url).count().orderBy(...).limit(100)
      5. top-20 hosts             groupBy(host).count().orderBy(...).limit(20)

This tests the hypothesis (research-backed: per-row CPU cost is the main lever
that narrows Spark's JVM/serialization overhead - see
coding/docs/phase9-benchmark-results.md's follow-up note) that a heavier,
multi-output analytical workload lets 8 executor cores show a real advantage
over 1 CPython core, where the single-aggregation popular_urls workload could not.

Parsing: ONE split-based pass per row (no regex, matching the popular_urls
fairness rule). NCSA Common log line:
    host - - [dd/Mon/yyyy:HH:MM:SS -zzzz] "METHOD URL PROTOCOL" status bytes
Fields pulled: host (1st token), hour (2-digit HH from the bracketed date,
string slice - no datetime parsing, which would be Spark-only work Python
can't do for free), method+url (from the quoted request, split on '"' then
' ', same as popular_urls), status (token after the closing quote), bytes
(last token; '-' coerced to 0).

Same timing contract as bench_popular_urls.py: wall-clock measured INSIDE the
job, after _warmup_executors() has forced every executor to register and run
a real task. Emits:

    [bench] elapsed_sec=<float> warmup_sec=<float> tag=<tag> records=<n>

Deployed to /shared/results/_bench/ (NFS), run via
local:///shared/results/_bench/bench_log_analytics.py. Python 3.8 runtime.
"""
import argparse
import os
import sys
import time

sys.path.insert(0, "/opt/spark/app")

from configs.session import get_session  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

TOP_URLS = 100
TOP_HOSTS = 20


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

        t0 = time.perf_counter()
        raw = spark.read.text(a.input)
        q = '"'
        value = F.col("value")

        host = F.split(value, " ").getItem(0)
        # bracketed date is the 2nd '[...]' token region; HH is chars 13-14 of
        # the substring between '[' and ']' (dd/Mon/yyyy:HH:MM:SS -zzzz).
        bracket = F.element_at(F.split(value, r"\["), 2)
        hour = F.substring(bracket, 13, 2)

        req_quoted = F.element_at(F.split(value, q), 2)
        req_parts = F.split(req_quoted, " ")
        method = req_parts.getItem(0)
        url = req_parts.getItem(1)

        # tail after the request's closing quote: ' status bytes'
        tail = F.element_at(F.split(value, q), 3)
        tail_parts = F.split(F.trim(tail), " ")
        status = tail_parts.getItem(0)
        bytes_raw = tail_parts.getItem(1)
        bytes_ = F.when((bytes_raw == "-") | bytes_raw.isNull(), F.lit(0)) \
                  .otherwise(bytes_raw.cast("long"))

        parsed = (raw.select(
                      host.alias("host"), hour.alias("hour"), method.alias("method"),
                      url.alias("url"), status.alias("status"), bytes_.alias("bytes"))
                     .filter((F.col("url").isNotNull()) & (F.col("url") != ""))
                     .cache())
        parsed.count()  # materialise the cache before the 5 aggregations fan out

        req_hour = parsed.groupBy("hour").count()
        bytes_hour = parsed.groupBy("hour").agg(F.sum("bytes").alias("bytes_sum"))
        status_dist = parsed.groupBy("status").count()
        top_urls = (parsed.groupBy("url").count()
                           .orderBy(F.col("count").desc(), F.col("url").asc())
                           .limit(TOP_URLS))
        top_hosts = (parsed.groupBy("host").count()
                            .orderBy(F.col("count").desc(), F.col("host").asc())
                            .limit(TOP_HOSTS))

        out = os.path.join(a.output, a.tag)
        req_hour.write.mode("overwrite").parquet(os.path.join(out, "requests_per_hour"))
        bytes_hour.write.mode("overwrite").parquet(os.path.join(out, "bytes_per_hour"))
        status_dist.write.mode("overwrite").parquet(os.path.join(out, "status_dist"))
        top_urls.write.mode("overwrite").parquet(os.path.join(out, "top_urls"))
        top_hosts.write.mode("overwrite").parquet(os.path.join(out, "top_hosts"))
        elapsed = time.perf_counter() - t0

        # Sanity check: total rows parsed (sum of status_dist counts).
        n = sum(r["count"] for r in spark.read.parquet(os.path.join(out, "status_dist")).collect())
        parsed.unpersist()
        print("[bench] elapsed_sec=%.3f warmup_sec=%.3f tag=%s records=%d "
              "parts=%d" % (elapsed, warmup, a.tag, n, raw.rdd.getNumPartitions()), flush=True)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
