# pyspark — current state

**Owns:** PySpark application structure, log parsing, the five analysis operations, Parquet output format.
**Key files:** `../app/spark/{jobs,dependencies,configs}/`, `../docker/spark/Dockerfile`, `../../report/anchors/specs.md` (Spark config).

## How it works now

**Phase 5 done: all 5 analyses implemented.** The tree is baked into `indranx/log-pyspark:v4` at `/opt/spark/app/` and driver + executors run that same image.

```
app/spark/
├── jobs/                    ← one entry point per analysis (see table below)
├── dependencies/
│   ├── parser.py            ← parse_logs(spark, path) -> DataFrame
│   ├── schema.py            ← LOG_PATTERN, TIMESTAMP_FORMAT, PARSED_COLUMNS
│   └── runner.py            ← run(analysis, transform): args, session, Parquet write (Phase 5 jobs use it; status_codes.py predates it and has its own copy)
└── configs/session.py       ← get_session(app_name); sets NO config (spark-submit owns it)
```

| Analysis | Output columns (Parquet) | Notes |
|---|---|---|
| `status_codes` | `status, count` | ordered by status |
| `popular_urls` | `url, count` | top 100, ties broken by url |
| `traffic_over_time` | `hour, count` | `date_trunc('hour')`; 1,369 rows on the full data |
| `http_methods` | `method, count` | only `^[A-Z]{3,7}$` methods — drops ~15 garbled-request lines |
| `data_transfer` | `status, requests, total_bytes, avg_bytes` | `-` bytes counted as 0 |

- **Submission:** `spark_submit.py` runs `local:///opt/spark/app/jobs/<analysis>.py --input file:///shared/datasets/<size>.log --output file:///shared/results --job-id <id>`. Each job writes `<output>/<analysis>/<job-id>/`.
- **Parser output columns:** `timestamp, method, url, protocol, status, bytes`. Built only from built-in column functions (`regexp_extract`, `to_timestamp`, `when`) — **no Python UDFs**, so Catalyst can optimize and executors never import our code.
- **Import path:** the job script inserts its parent directory into `sys.path` (`from configs...`, `from dependencies...`). No `--py-files` zip needed.
- Log format is NCSA **Common** (`host - - [dd/Mon/yyyy:HH:mm:ss -0400] "METHOD /url PROTO" status bytes`); `bytes` may be `-` → 0.

## Contracts / invariants

- **Host column is dropped during parse.** The regex captures it only to anchor the line; `parse_logs` never selects it. Privacy enforced in code, not in analyses.
- **Malformed lines are dropped silently**, never raised: no regex match → empty `status_raw` → filtered; unparseable timestamp → null → filtered. (1x: 32 of 3,461,612 lines dropped.)
- **Output format is Parquet**, one directory per job: `/shared/results/<analysis>/<job_id>/`. The API's `/results` resolves job_id → analysis (driver pod label `analysis`, or a directory scan if the pod is gone) → this path. Adding an analysis = new `jobs/*.py` + entry in `PYSPARK_ANALYSES` (`spark_submit.py`) + `ANALYSES`/`SUMMARIZERS` (`app/api/results.py`) + new image tags.
- **Parser keeps garbled-request lines** (they have a status code, so they parse); analyses that care (`http_methods`) filter for themselves. Totals therefore agree across analyses except `http_methods` (15 fewer on 1x).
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
