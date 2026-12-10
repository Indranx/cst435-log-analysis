import sys
import time

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

CLF = r'^(\S+) \S+ \S+ \[([^\]]+)\] "(\S+) (\S+)[^"]*" (\d{3}) (\S+)'


def main(variant, path):
    spark = SparkSession.builder.appName("probe-" + variant).getOrCreate()
    spark.range(100000).selectExpr("sum(id)").collect()
    t0 = time.perf_counter()
    raw = spark.read.text(path)
    v = F.col("value")
    if variant == "count":
        n = raw.count()
        extra = ""
    else:
        if variant == "regex":
            host = F.regexp_extract(v, CLF, 1)
            ts = F.regexp_extract(v, CLF, 2)
            method = F.regexp_extract(v, CLF, 3)
            url = F.regexp_extract(v, CLF, 4)
            status = F.regexp_extract(v, CLF, 5)
            br = F.regexp_extract(v, CLF, 6)
        else:
            host = F.split(v, " ").getItem(0)
            ts = F.substring(F.element_at(F.split(v, r"\["), 2), 1, 26)
            req = F.split(F.element_at(F.split(v, '"'), 2), " ")
            method, url = req.getItem(0), req.getItem(1)
            tail = F.split(F.trim(F.element_at(F.split(v, '"'), 3)), " ")
            status, br = tail.getItem(0), tail.getItem(1)
        nbytes = F.when((br == "-") | br.isNull(), F.lit(0)).otherwise(br.cast("long"))
        hour = F.substring(ts, 13, 2)
        cols = [host.alias("host"), hour.alias("hour"), method.alias("method"),
                url.alias("url"), status.alias("status"), nbytes.alias("bytes")]
        if variant in ("ts", "sess"):
            cols.append(F.unix_timestamp(ts, "dd/MMM/yyyy:HH:mm:ss Z").alias("epoch"))
        df = raw.select(*cols).filter(F.col("url").isNotNull() & (F.col("url") != ""))
        if variant == "sess":
            w = Window.partitionBy("host").orderBy("epoch")
            gap = F.col("epoch") - F.lag("epoch").over(w)
            r = df.select((gap.isNull() | (gap > 1800)).cast("int").alias("new")) \
                  .agg(F.count("*").alias("n"), F.sum("new").alias("s")).collect()[0]
            n, extra = r["n"], "sessions=%d" % r["s"]
        else:
            hashed = F.hash(*[F.col(c) for c in df.columns])
            aggs = [F.count("*").alias("n"), F.sum(hashed.cast("long")).alias("h")]
            if variant == "ts":
                aggs.append(F.sum(F.col("epoch").isNull().cast("int")).alias("nulls"))
            r = df.agg(*aggs).collect()[0]
            n = r["n"]
            extra = "epoch_nulls=%d" % r["nulls"] if variant == "ts" else ""
    el = time.perf_counter() - t0
    print("SP variant=%-6s rows=%d elapsed=%.2f rows_per_s=%.0f parts=%d %s"
          % (variant, n, el, n / el, raw.rdd.getNumPartitions(), extra), flush=True)
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
