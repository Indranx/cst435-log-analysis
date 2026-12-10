# Benchmark results: index

**Looking for the numbers in the report?** Use `report/`: one CSV per report table (Tables 7.1, 7.2,
8.1, plus hardware and HWiNFO excerpts), built from the raw logs below by
`../probe/build_report_tables.py`. See `report/README.md`.

**How results are recorded.** Every run appends one CSV row the moment it finishes (experiment, size, run
index, time, status, lines processed, timestamp; for Spark also job ID and peak executors), and the file
is flushed at once. Runs are unattended, survive a dropped SSH session (re-running skips rows already
recorded), and every table and chart is computed from these files, never copied off a terminal.

Each benchmark run has its own folder. The harness still writes new rows to `results/E*.csv` and
`results/metrics/` (the default paths in `harness/run_experiment.py`, the sequential scripts and the
local runners). Once a run is finished and accepted, its files are moved into a new `runN_<workload>/`
folder, so the top level of `results/` is empty between runs.

Why this matters: per-run CPU files are named `<exp>_<size>_run<idx>.csv`, so two runs of the same
experiment overwrite each other. Run 3 overwrote Run 2's E11/E12 8x CPU traces this way (2026-12-08),
before this layout existed.

The same layout exists on the master VM at `~/cst435/coding/benchmarks/results/`.

Git policy: raw `*.csv`, `*.log` and `metrics/` stay untracked (`.gitignore`), and so do the
`report/` CSVs. Each run's `README.md`, which holds the summary tables, is committed. The whole folder,
CSVs included, is shared with the team as a copy of `coding/`.

| Run | Folder | Date | Workload | Experiments × sizes | Result at 8x (Python vs best cluster) |
|---|---|---|---|---|---|
| 1 (baseline), **kept** | `run1_popular_urls_extreme/` | 2026-12-10 | `popular_urls`: 1 field, 1 group-by | E1-E6 × 1x-32x, N=5+1, Extreme mode + HWiNFO/vmstat monitoring | Python 22.0 s, E6 30.5 s → Spark at **0.72×** (E2 Spark local 0.80×; 0.98× at 32x). First run (2026-12-01, Balanced): `archive/run1_popular_urls/`, 0.69× |
| 2 | `run2_log_analytics/` | 2026-12-02 | `log_analytics`: 6 fields, 5 group-bys | E7-E12 × 8x, N=5+1 | Python 63.2 s, E12 67.2 s → Spark at **0.94×** |
| 3, **kept** | `run3_session_analytics_extreme/` | 2026-12-10 | `session_analytics`: typed columns + sessions | E7, E8, E11, E12 × 8x, N=5+1, Extreme mode + HWiNFO/vmstat monitoring | Python 117.2 s, E12 151.3 s → Spark at **0.77×**. First run (2026-12-08, Balanced): `archive/run3_session_analytics/`, 0.68× |
| 4 | `run4_monitoring/` | 2026-12-09 | Monitoring run: is the hardware the limit? | A: storage control; B: monitored sweep E7/E9/E10/E11 (+NFS) 8x, N=3+1; C: contention control | **H1 supported**: ~80% of the scaling loss is hardware (clock drop + core contention), ~18% Spark overhead; NFS ruled out. Repeated in Extreme power mode (`extreme/`, 2026-12-10): ~10-17% faster, same 72/11/17 split |

Runs 1 and 3 are the two kept for the report; both were re-run on 2026-12-10 in one session with the
laptop fixed in Extreme power mode. Older copies are in `archive/`.

Python won every run. The full explanation, including why Run 3's prediction failed, is in
`../../docs/phase9-benchmark-results.md`.
