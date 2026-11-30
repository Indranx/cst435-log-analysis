"""
Analysis: HTTP status code distribution.

    spark-submit status_codes.py --input <path> --output <dir> --job-id <id>

Writes Parquet to <output>/status_codes/<job-id>/ with columns (status, count).
Self-sufficient entry point: no orchestrator required (refs/pyspark.md).
"""

import argparse
import os
import sys

# The script runs from /opt/spark/app/jobs/; make the sibling packages
# (dependencies/, configs/) importable on the driver regardless of PYTHONPATH.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from configs.session import get_session  # noqa: E402
from dependencies.parser import parse_logs  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--output", required=True)
    ap.add_argument("--job-id", required=True)
    args = ap.parse_args()

    spark = get_session("status_codes-" + args.job_id)
    try:
        df = parse_logs(spark, args.input)
        counts = df.groupBy("status").count().orderBy("status")
        out = os.path.join(args.output, "status_codes", args.job_id)
        counts.write.mode("overwrite").parquet(out)
        print("[status_codes] wrote " + out)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
