# pyspark — current state

**Owns:** PySpark application structure, log parsing, the five analysis operations, Parquet output format.
**Key files:** `../app/spark/{jobs,dependencies,configs}/`, `../docker/spark/Dockerfile`, `../../report/anchors/specs.md` (Spark config).

## How it works now

**Phase 4 done: 1 of 5 analyses implemented (`status_codes`).** The tree is baked into `indranx/log-pyspark:v2` at `/opt/spark/app/` and driver + executors run that same image.

```
app/spark/
├── jobs/status_codes.py     ← entry point; Phase 5 adds the other four here
├── dependencies/
│   ├── parser.py            ← parse_logs(spark, path) -> DataFrame
│   └── schema.py            ← LOG_PATTERN, TIMESTAMP_FORMAT, PARSED_COLUMNS
└── configs/session.py       ← get_session(app_name); sets NO config (spark-submit owns it)
```

- **Submission:** `spark_submit.py` runs `local:///opt/spark/app/jobs/status_codes.py --input file:///shared/datasets/<size>.log --output file:///shared/results --job-id <id>`. The job writes `<output>/status_codes/<job-id>/` (Parquet, columns `status`,`count`).
- **Parser output columns:** `timestamp, method, url, protocol, status, bytes`. Built only from built-in column functions (`regexp_extract`, `to_timestamp`, `when`) — **no Python UDFs**, so Catalyst can optimize and executors never import our code.
- **Import path:** the job script inserts its parent directory into `sys.path` (`from configs...`, `from dependencies...`). No `--py-files` zip needed.
- Log format is NCSA **Common** (`host - - [dd/Mon/yyyy:HH:mm:ss -0400] "METHOD /url PROTO" status bytes`); `bytes` may be `-` → 0.

## Contracts / invariants

- **Host column is dropped during parse.** The regex captures it only to anchor the line; `parse_logs` never selects it. Privacy enforced in code, not in analyses.
- **Malformed lines are dropped silently**, never raised: no regex match → empty `status_raw` → filtered; unparseable timestamp → null → filtered. (1x: 32 of 3,461,612 lines dropped.)
- **Output format is Parquet**, one directory per job: `/shared/results/<analysis>/<job_id>/`. Phase 5's `/results` will resolve job_id → analysis (driver pod label `analysis`) → this path.
- **DataFrames not RDDs.** Built-in functions only (see above).
- **Each job is self-sufficient.** `jobs/<name>.py` is submittable on its own; shared code lives in `dependencies/`.
- **Spark config lives in one place** — `spark_submit.py` (values from specs.md). `session.py` and the jobs set nothing, so there is no second source of truth.
- **Python 3.8.10 runtime** — `typing.Optional/List`, no PEP 604 / PEP 585 syntax.

## Known issues / watch items

- `spark.sql.shuffle.partitions` must stay **16** (set in `spark_submit.py`).
- Result part-file count for `status_codes` is 1 (tiny aggregate), not 16 — AQE coalesces the post-shuffle partitions. Don't expect ≈16 files.
- The 1995 timestamps repeat across 2×/4×/8× replicas, so "traffic over time" on replicated data is a benchmark workload only, not a real time series.
- Dynamic Allocation only reaches the 4-executor ceiling when the job is long enough (1x `status_codes` peaks at 2; 8x reaches 4). Matters for Phase 9 interpretation of E5 vs E6.
- Running the job locally for a quick test: `docker run ... indranx/log-pyspark:v2 /opt/spark/bin/spark-submit --master "local[2]" /opt/spark/app/jobs/status_codes.py --input file:///x.log --output file:///out --job-id t` (smoke test used on a 200k-line sample before touching the cluster).
