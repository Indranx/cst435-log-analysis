"""
Analysis: most requested URLs (top 100).

    spark-submit popular_urls.py --input <path> --output <dir> --job-id <id>

Writes Parquet to <output>/popular_urls/<job-id>/ with columns (url, count).
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import DataFrame  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from dependencies.runner import run  # noqa: E402

TOP_N = 100


def transform(df: DataFrame) -> DataFrame:
    # Secondary sort on url keeps the result deterministic across runs
    # (ties at the cut-off would otherwise be arbitrary).
    return (
        df.filter(F.col("url") != "")
        .groupBy("url").count()
        .orderBy(F.col("count").desc(), F.col("url"))
        .limit(TOP_N)
    )


if __name__ == "__main__":
    sys.exit(run("popular_urls", transform))
