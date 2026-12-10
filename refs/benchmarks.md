# benchmarks — current state

**Owns:** E1-E6 harness, run methodology, raw results format, dataset replication.
**Key files:** `../benchmarks/harness/*.py` (not yet created), `../benchmarks/results/` (gitignored output), `../data/replicate.sh`, `../../report/anchors/specs.md` (experiment table).

## How it works now

**Dataset replication done (Phase 2); harness not yet implemented.**

- `data/replicate.sh` runs on master, reads `/shared/datasets/original/NASA_access_log_{Jul,Aug}95`, writes `1x.log` (Jul+Aug concat) and powers-of-two self-concatenations `2x/4x/8x.log` to `/shared/datasets/`, chowns to UID 185 mode 0644. 1× is 3.46M lines (373 MB); 8× is 27.7M lines (2.8 GB).
- Script requires `sudo` because `/shared/datasets/` is root-owned.

Planned harness:
- `run_experiment.py` — argparse CLI: `--experiment E3 --dataset 2x --runs 5 --warmup 1`. Submits the job, captures wall-clock times, writes a CSV row per run.
- `collect_metrics.py` — polls `kubectl top nodes` / `kubectl top pods` during a run, writes CPU/memory time-series.
- `analyze_results.py` — reads the raw CSVs, computes average, standard deviation, two speedup columns (vs E1, vs E2), throughput (records/sec). Produces the bar chart.

## Contracts / invariants

- **Every run is logged to CSV as it finishes** (one row per run, flushed immediately; `run_experiment.py`
  skips runs already in the CSV, so an interrupted session resumes). Results are never taken from terminal
  output. HWiNFO (laptop) and vmstat (VMs) are logged alongside with timestamps. Report tables are rebuilt
  from these files by `probe/build_report_tables.py` into `results/report/`; raw files are never edited
  (decision 2026-12-11).
- **Every experiment is 5 measured runs + 1 warm-up.** The warm-up run is discarded. The warm-up populates NFS page cache so the measured runs see hot-cache reads.
- **Execution time excludes `spark-submit` cold start.** Wall-clock measurement starts inside the PySpark job after `SparkSession.builder.getOrCreate()` returns, ends after the final `.write.parquet()`.
- **Two speedup numbers are always reported** per experiment: vs E1 (sequential Python) and vs E2 (Spark local). This disaggregates Python-vs-JVM from distribution-vs-single.
- **Standard deviation is always reported** alongside the average. Three-sig-fig precision is false when the sample standard deviation exceeds 10%.
- **`spark.sql.shuffle.partitions=16` is fixed** across all experiments. Changing it between runs invalidates the comparison.

## Known issues / watch items

- The first run after cluster boot often shows higher variance (JVM warm-up, pod image pull cache). The warm-up accounts for this.
- `kubectl top` requires Metrics Server; verify before starting the harness.
- Dataset replication (`data/replicate.sh`) uses `cat original.log original.log > 2x.log` recursively. Run on the master VM, not on a laptop — the 8× file is ~3 GB.
- NASA log timestamps repeat in replicated versions; the "traffic over time" analysis on 8× is a benchmark workload only, not a real time series.
