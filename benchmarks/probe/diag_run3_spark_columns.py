"""Run 3 diagnostic: cost of each derived column in Spark (no cache, one scan, sum(hash(cols)) forces all
columns). Variants add columns cumulatively, same expressions as bench_session_analytics.py.

    spark-submit diag_run3_spark_columns.py <variant> <input>
    variants: c0 (host, epoch)  c1 +bytes  c2 +dow  c3 +hour  c4 +file_type  c5 +status_class
"""
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ORDER = ["c0", "c1", "c2", "c3", "c4", "c5"]


def main(variant, path):
    spark = SparkSession.builder.appName("diag-cols-" + variant).getOrCreate()
    spark.range(100000).selectExpr("sum(id)").collect()
    k = ORDER.index(variant)
    t0 = time.perf_counter()
    v = F.col("value")
    raw = spark.read.text(path)
    host = F.split(v, " ").getItem(0)
    ts = F.substring(F.element_at(F.split(v, r"\["), 2), 1, 26)
    url = F.split(F.element_at(F.split(v, '"'), 2), " ").getItem(1)
    tail = F.split(F.trim(F.element_at(F.split(v, '"'), 3)), " ")
    status = tail.getItem(0)
    path_ = F.substring_index(url, "?", 1)
    seg = F.substring_index(path_, "/", -1)
    ext = F.when(F.instr(seg, ".") > 0, F.lower(F.substring_index(seg, ".", -1))).otherwise(F.lit(""))
    file_type = (F.when(ext.isin("html", "htm"), "html")
                  .when(ext.isin("gif", "jpg", "jpeg", "xbm", "png", "bmp"), "image")
                  .when(ext.isin("mpg", "mpeg", "wav", "au", "avi", "mov", "qt"), "media")
                  .when(ext.isin("txt", "pdf", "ps", "doc"), "doc")
                  .when((ext == "") & path_.endswith("/"), "dir")
                  .otherwise("other"))
    cols = [host, F.unix_timestamp(ts, "dd/MMM/yyyy:HH:mm:ss Z"),
            F.coalesce(tail.getItem(1).cast("long"), F.lit(0).cast("long")),
            F.dayofweek(F.to_date(F.substring(ts, 1, 11), "dd/MMM/yyyy")),
            F.substring(ts, 13, 2).cast("int"),
            file_type,
            F.concat(F.substring(status, 1, 1), F.lit("xx"))]
    use = cols[:2 + k]
    r = raw.filter(url.isNotNull() & (url != "")).agg(
        F.count("*").alias("n"), F.sum(F.hash(*use).cast("long")).alias("h")).collect()[0]
    el = time.perf_counter() - t0
    print("COL variant=%s ncols=%d rows=%d elapsed=%.2f" % (variant, len(use), r["n"], el), flush=True)
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
