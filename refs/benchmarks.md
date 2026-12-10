# benchmarks — current state

**Owns:** E1-E12 harness, run methodology, results format, monitoring, report tables, dataset replication.
**Key files:** `../benchmarks/harness/` (`run_experiment.py`, `topology.sh`, `run_all*.sh`, `analyze_results.py`, `compare_outputs.py`), `../benchmarks/sequential/` (Python baselines), `../benchmarks/spark_local/` (Spark local runners), `../benchmarks/spark_job/` (cluster jobs), `../benchmarks/probe/` (monitoring, Run 4, diagnostics, `summarize_rerun.py`, `build_report_tables.py`), `../benchmarks/results/` (index `README.md`), `../data/replicate.sh`.

## How it works now

**Done (Phase 9, closed 2026-12-11).**

- **Experiments:** E1/E7 Python 1 core; E2/E8 Spark local 4 cores; E3 1 executor; E4 2; E5/E11 4; E6/E12 4 + DA.
  E1-E6 use `popular_urls`, E7-E12 use `session_analytics` (`log_analytics` = Run 2, kept but not reported).
- **Run:** `bash harness/topology.sh E<n>` sets the cluster shape, then
  `python3 harness/run_experiment.py --experiment E<n> --dataset <size> --workload <w> --runs 5 --warmup 1 --csv ../results/<run>/E<n>.csv`
  on the master. `run_all*.sh` loop over experiments/sizes; `run_e*_e*.sh` run the Python and Spark-local pairs.
- **Datasets:** `/shared/datasets/{1x..32x}.log` (1x = 3.46 M lines; 32x = 110.8 M lines, ~12 GB), UID 185.
  The harness accepts 1x-32x; the API only 1x-8x.
- **Monitoring:** HWiNFO CSV on the laptop (~2 s), `probe/monitor_node.sh` vmstat on each VM (1 s).
  `probe/summarize_rerun.py` joins them to the run windows (laptop clock vs VM clock offset handled) → `monitoring/summary.csv` + charts (`plot_rerun.py`).
- **Results layout:** one folder per run (`run1_popular_urls_extreme`, `run2_log_analytics`, `run3_session_analytics_extreme`, `run4_monitoring`), each with a README; `archive/` holds the Balanced-mode first runs. `report/` holds the report-table CSVs.
- **Report mapping:** Experiment 1/2/3 = Run 1/3/4.

## Contracts / invariants

- **Every run is logged to CSV as it finishes** (one row per run, flushed immediately; `run_experiment.py`
  skips runs already in the CSV, so an interrupted session resumes). Results are never taken from terminal
  output. HWiNFO (laptop) and vmstat (VMs) are logged alongside with timestamps. Report tables are rebuilt
  from these files by `probe/build_report_tables.py` into `results/report/`; raw files are never edited
  (decision 2026-12-11).
- **Every experiment is 5 measured runs + 1 warm-up.** The warm-up run is discarded. The warm-up populates NFS page cache so the measured runs see hot-cache reads.
- **Execution time excludes `spark-submit` cold start.** Wall-clock measurement starts inside the PySpark job after `SparkSession.builder.getOrCreate()` returns, ends after the final `.write.parquet()`.
- **Speed is reported as "speed vs Python"** (Python time ÷ setup time, below 1.00 = slower), with Spark local as the second comparison point.
- **Decision rules are fixed before a run** (e.g. Exp 2: Spark must be >10% faster than Python at 8x, else a negative result with no re-tuning). Never re-tune after seeing results.
- **Laptop power mode fixed (Extreme) for any run compared against another**; the Balanced-mode runs are archived, not mixed in.
- **Standard deviation is always reported** alongside the average. Three-sig-fig precision is false when the sample standard deviation exceeds 10%.
- **`spark.sql.shuffle.partitions=16` is fixed** across all experiments. Changing it between runs invalidates the comparison.

## Known issues / watch items

- The first run after cluster boot often shows higher variance (JVM warm-up, pod image pull cache). The warm-up accounts for this.
- Leftover driver pods or a scaled-up Locust/API skew timings: check pods and HPA before a run; `topology.sh E11` + Locust 1 replica is the resting state.
- Raw monitor dumps are large; `.gitignore` excludes `monitoring/vmstat/` and per-node folders.
- Dataset replication (`data/replicate.sh`) uses `cat original.log original.log > 2x.log` recursively. Run on the master VM, not on a laptop — the 8× file is ~3 GB.
- NASA log timestamps repeat in replicated versions; the "traffic over time" analysis on 8× is a benchmark workload only, not a real time series.
