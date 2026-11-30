"""
Analysis: HTTP method distribution.

    spark-submit http_methods.py --input <path> --output <dir> --job-id <id>

Writes Parquet to <output>/http_methods/<job-id>/ with columns (method, count).
Lines whose request field is empty/garbled have no valid method and are excluded.
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import DataFrame  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from dependencies.runner import run  # noqa: E402


def transform(df: DataFrame) -> DataFrame:
    return (
        # Real methods are 3-7 upper-case letters. The raw logs contain a few
        # dozen garbled request fields (binary junk, truncated URLs) whose
        # first token the parser reads as a "method" - keep those out.
        df.filter(F.col("method").rlike("^[A-Z]{3,7}$"))
        .groupBy("method").count()
        .orderBy(F.col("count").desc(), F.col("method"))
    )


if __name__ == "__main__":
    sys.exit(run("http_methods", transform))
