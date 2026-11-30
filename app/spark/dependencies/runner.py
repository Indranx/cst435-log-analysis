"""
Shared job scaffolding for the Phase 5 analyses.

Each jobs/<name>.py supplies only its transformation; argument parsing,
session lifecycle and the Parquet write path (<output>/<analysis>/<job-id>/)
live here so the five analyses cannot drift apart. status_codes.py (Phase 4)
predates this helper and keeps its own copy of the same contract.
"""

import argparse
import os
from typing import Callable

from pyspark.sql import DataFrame

from configs.session import get_session
from dependencies.parser import parse_logs


def run(analysis: str, transform: Callable[[DataFrame], DataFrame]) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--output", required=True)
    ap.add_argument("--job-id", required=True)
    args = ap.parse_args()

    spark = get_session(analysis + "-" + args.job_id)
    try:
        result = transform(parse_logs(spark, args.input))
        out = os.path.join(args.output, analysis, args.job_id)
        result.write.mode("overwrite").parquet(out)
        print("[" + analysis + "] wrote " + out)
    finally:
        spark.stop()
    return 0
