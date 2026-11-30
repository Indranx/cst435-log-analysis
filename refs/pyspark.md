# pyspark — current state

**Owns:** PySpark application structure, log parsing, the five analysis operations, Parquet output format.
**Key files:** `../app/spark/` (not yet created), `../docker/spark/Dockerfile`, `../../report/anchors/specs.md` (Spark config).

## How it works now

**Not yet implemented.** Scaffold only.

Planned internal structure (when Phase 6 begins), following the Alex Ioannides PySpark convention observed in web research (see `../../report/archive/references/repo-structure-research.md`):

```
app/spark/
├── jobs/           ← one entry-point script per analysis
│   ├── status_codes.py
│   ├── popular_urls.py
│   ├── traffic_over_time.py
│   ├── http_methods.py
│   └── data_transfer.py
├── dependencies/   ← shared parsing + utility code
│   ├── parser.py   ← regex → DataFrame
│   └── schema.py   ← column definitions
├── configs/        ← Spark session config helpers
└── requirements.txt
```

## Contracts / invariants

- **Host column is dropped during parse.** The parser never emits the `host` field downstream. Privacy policy enforced in code, not in analysis.
- **Output format is Parquet.** All five analyses write Parquet to the `/shared/results/<analysis>/` directory on NFS, preserving schema for downstream re-reads by the API.
- **DataFrames not RDDs.** The whole pipeline uses the DataFrame API to benefit from the Catalyst optimizer.
- **Each job is self-sufficient.** A `jobs/<name>.py` can be submitted on its own via `spark-submit` without requiring a module-level orchestrator.

## Known issues / watch items

- NASA logs have malformed entries (multi-byte characters, missing fields). Parser must drop invalid rows silently, not crash.
- `spark.sql.shuffle.partitions` must stay at **16** (Spark's default 200 is wildly oversized for 4 executors; large defaults distort benchmark measurements).
- The 1995 dataset timestamps wrap over replicas (2×/4×/8× contain duplicate timestamps). The "traffic over time" analysis on replicated data is a benchmark workload only, not a real time-series.
