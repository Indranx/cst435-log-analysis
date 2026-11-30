"""
SparkSession helper.

All tunables (executors, memory, Dynamic Allocation, shuffle partitions=16)
are supplied by spark-submit --conf from app/api/spark_submit.py, which holds
the specs.md values. This helper intentionally sets nothing itself, so there
is a single source of truth for Spark config.
"""

from pyspark.sql import SparkSession


def get_session(app_name: str) -> SparkSession:
    return SparkSession.builder.appName(app_name).getOrCreate()
