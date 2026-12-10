"""
Benchmark entry point shared by E8 (local) and E10/E11/E12 (K3s) - session_analytics (Set 2, Phase 9b).

Spec: Phase 9b plan, section 3. Same parse as bench_log_analytics.py (split-based, no
regex, built-in SQL functions only, no Python UDFs) plus typed work: timestamp -> epoch, derived columns
(dow, hour, file_type, status_class) and per-host sessionisation (30 min gap) with window functions.
Outputs 7 CSVs under <output>/<tag>/<name>/part-*.csv, byte-comparable with
sequential/sequential_session_analytics.py (harness/compare_outputs.py).

Timing contract identical to bench_log_analytics.py: timer inside the job after _warmup_executors().
Emits:  [bench] elapsed_sec=<f> warmup_sec=<f> tag=<tag> records=<n> parts=<p>
Deployed to /shared/results/_bench/ (NFS) and run via local:///shared/results/_bench/bench_session_analytics.py.
"""
import argparse
import os
import sys
import time

sys.path.insert(0, "/opt/spark/app")

from configs.session import get_session  # noqa: E402
from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

GAP = 1800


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
    spark.sparkContext.parallelize(range(parts), parts).map(_burn).count()


_T = [time.perf_counter()]


def _phase(label):
    now = time.perf_counter()
    print("[phase] %-24s %8.2f s" % (label, now - _T[0]), flush=True)
    _T[0] = now


def _write(df, out, name):
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(os.path.join(out, name))
    _phase("out:" + name)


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
        _T[0] = t0
        v = F.col("value")
        raw = spark.read.text(a.input)

        host = F.split(v, " ").getItem(0)
        ts = F.substring(F.element_at(F.split(v, r"\["), 2), 1, 26)
        url = F.split(F.element_at(F.split(v, '"'), 2), " ").getItem(1)
        tail = F.split(F.trim(F.element_at(F.split(v, '"'), 3)), " ")
        status = tail.getItem(0)
        nbytes = F.coalesce(tail.getItem(1).cast("long"), F.lit(0).cast("long"))

        path = F.substring_index(url, "?", 1)
        seg = F.substring_index(path, "/", -1)
        ext = F.when(F.instr(seg, ".") > 0, F.lower(F.substring_index(seg, ".", -1))).otherwise(F.lit(""))
        file_type = (F.when(ext.isin("html", "htm"), "html")
                      .when(ext.isin("gif", "jpg", "jpeg", "xbm", "png", "bmp"), "image")
                      .when(ext.isin("mpg", "mpeg", "wav", "au", "avi", "mov", "qt"), "media")
                      .when(ext.isin("txt", "pdf", "ps", "doc"), "doc")
                      .when((ext == "") & path.endswith("/"), "dir")
                      .otherwise("other"))

        parsed = (raw.select(
                      host.alias("host"),
                      F.unix_timestamp(ts, "dd/MMM/yyyy:HH:mm:ss Z").alias("epoch"),
                      nbytes.alias("bytes"),
                      F.dayofweek(F.to_date(F.substring(ts, 1, 11), "dd/MMM/yyyy")).alias("dow"),
                      F.substring(ts, 13, 2).cast("int").alias("hour"),
                      file_type.alias("file_type"),
                      F.concat(F.substring(status, 1, 1), F.lit("xx")).alias("status_class"),
                      url.alias("url"), ts.alias("ts"))
                     .filter(F.col("url").isNotNull() & (F.col("url") != "") & F.col("ts").isNotNull()
                             & F.col("epoch").isNotNull())
                     .select("host", "epoch", "bytes", "dow", "hour", "file_type", "status_class")
                     .cache())
        n = parsed.count()
        _phase("read+parse+cache")

        w = Window.partitionBy("host").orderBy("epoch")
        gap = F.col("epoch") - F.lag("epoch").over(w)
        marked = parsed.select("host", "epoch", "bytes",
                               F.when(gap.isNull() | (gap > GAP), 1).otherwise(0).alias("new"))
        sid = F.sum("new").over(w.rowsBetween(Window.unboundedPreceding, Window.currentRow))
        sessions = (marked.select("host", "epoch", "bytes", sid.alias("sid"))
                          .groupBy("host", "sid")
                          .agg(F.min("epoch").alias("start"), F.max("epoch").alias("end"),
                               F.count("*").alias("pages"), F.sum("bytes").alias("bytes"))
                          .cache())
        n_sessions = sessions.count()
        _phase("sessionize(window+agg)")

        out = os.path.join(a.output, a.tag)
        _write(parsed.groupBy("dow", "hour")
                     .agg(F.count("*").alias("requests"), F.sum("bytes").alias("bytes"))
                     .orderBy("dow", "hour"), out, "hourly_dow")
        _write(parsed.groupBy("file_type", "status_class").agg(F.count("*").alias("requests"))
                     .orderBy("file_type", "status_class"), out, "filetype_status")

        day = F.date_add(F.lit("1970-01-01").cast("date"),
                         F.floor(F.col("start") / 86400).cast("int")).cast("string")
        _write(sessions.groupBy(day.alias("day"))
                       .agg(F.count("*").alias("sessions"), F.sum("pages").alias("pages"),
                            F.sum("bytes").alias("bytes"))
                       .orderBy("day"), out, "sessions_per_day")

        dur = F.col("end") - F.col("start")
        dur_id = (F.when(dur == 0, 1).when(dur <= 60, 2).when(dur <= 300, 3)
                   .when(dur <= 1800, 4).otherwise(5))
        dur_label = (F.when(dur_id == 1, "0").when(dur_id == 2, "1-60").when(dur_id == 3, "61-300")
                      .when(dur_id == 4, "301-1800").otherwise("1801+"))
        _write(sessions.select(dur_id.alias("bucket_id"), dur_label.alias("bucket"))
                       .groupBy("bucket_id", "bucket").agg(F.count("*").alias("sessions"))
                       .orderBy("bucket_id"), out, "session_duration_hist")

        pg = F.col("pages")
        pg_id = F.when(pg == 1, 1).when(pg <= 5, 2).when(pg <= 20, 3).when(pg <= 100, 4).otherwise(5)
        pg_label = (F.when(pg_id == 1, "1").when(pg_id == 2, "2-5").when(pg_id == 3, "6-20")
                     .when(pg_id == 4, "21-100").otherwise("101+"))
        _write(sessions.select(pg_id.alias("bucket_id"), pg_label.alias("bucket"))
                       .groupBy("bucket_id", "bucket").agg(F.count("*").alias("sessions"))
                       .orderBy("bucket_id"), out, "pages_hist")

        _write(sessions.orderBy(F.col("bytes").desc(), F.col("host").asc(), F.col("start").asc())
                       .limit(20).select("host", "start", "pages", "bytes"),
               out, "top_sessions_by_bytes")

        tot = sessions.agg(F.sum(F.col("end") - F.col("start")).alias("d"),
                           F.sum("pages").alias("p")).collect()[0]
        _phase("totals collect")
        totals = spark.createDataFrame(
            [(int(n), int(n_sessions), int(tot["d"]), int(tot["p"]))],
            "rows long, sessions long, total_duration long, total_pages long")
        _write(totals, out, "totals")
        elapsed = time.perf_counter() - t0

        print("[bench] elapsed_sec=%.3f warmup_sec=%.3f tag=%s records=%d "
              "parts=%d" % (elapsed, warmup, a.tag, n, raw.rdd.getNumPartitions()), flush=True)
        parsed.unpersist()
        sessions.unpersist()
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
