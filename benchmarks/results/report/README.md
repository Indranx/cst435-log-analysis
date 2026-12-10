# Report tables: the results the report shows

One CSV per report table. They are a clean copy built from the raw logs by
`../../probe/build_report_tables.py`; the raw logs are never edited. To rebuild (from `coding/benchmarks`):

```
python probe/build_report_tables.py
```

All times are means of 5 measured runs; the warm-up run of each experiment is left out.
`speed_vs_python` = Python's time ÷ this setup's time, so below 1.00 means slower than Python.

## exp1_times.csv: Table 7.1, Experiment 1 (`popular_urls`, basic splitting and counting)

Source: `../run1_popular_urls_extreme/E1.csv` ... `E6.csv` (rows with status `ok`).

| Column | Meaning |
|---|---|
| experiment | E1-E6 |
| setup | Python, Spark local, or the cluster with 1 / 2 / 4 executors (+ DA = Dynamic Allocation) |
| size | data size, 1x (3.46 million lines) to 32x (110.8 million lines) |
| runs | measured runs averaged (5) |
| mean_s, sd_s | mean time and standard deviation, seconds |
| speed_vs_python | Python time ÷ this time, same size |

## exp2_times.csv: Table 7.2, Experiment 2 (`session_analytics`, analytical work)

Source: `../run3_session_analytics_extreme/E7.csv`, `E8.csv`, `E11.csv`, `E12.csv`. Same columns as above, 8x only.

## exp3_contention.csv: Table 8.1, Experiment 3 (8-programs test, no Spark)

Source: `../run4_monitoring/extreme/stepC_contention_session/` (one CSV per program copy; hardware columns
from `analysis_summary.txt`, averaged from that folder's `hwinfo.csv`).

| Column | Meaning |
|---|---|
| programs | how many copies of the Python program ran at the same time |
| runs | measured runs in total (3 per copy) |
| time_s, sd_s | mean time per program and standard deviation, seconds |
| slowdown | time ÷ time with 1 program |
| throughput | how many single-core programs' worth of work got done (programs × time at 1 ÷ time) |
| clock_ghz | average laptop core clock (HWiNFO) |
| temp_mean_c, temp_max_c | CPU package temperature, mean and max, °C |
| power_w | CPU package power, W |
| throttling_pct | share of per-core readings flagged as thermal throttling |

## hardware_summary.csv: appendix, hardware state per benchmark

Source: `../run1_popular_urls_extreme/monitoring/summary.csv` (8x and 32x rows) and
`../run3_session_analytics_extreme/monitoring/summary.csv` (8x), built by `probe/summarize_rerun.py`.

| Column | Meaning |
|---|---|
| experiment_no | 1 or 2 |
| laptop_clock_ghz | average core clock during the measured runs |
| cpu_temp_max_c | highest CPU package temperature |
| package_power_w | average CPU package power |
| power_limit_hit_pct | share of time the 200 W power limit was hit (always 0) |
| cores_throttling_pct | share of per-core readings flagged as thermal throttling |
| vm_busy_*_pct | CPU busy % inside each VM (vmstat), master / worker-1 / worker-2 |
| iowait_max_pct | highest time spent waiting on disk, any VM |

## hwinfo_excerpt.csv: SS13 and appendix

Source: `../run3_session_analytics_extreme/monitoring/hwinfo.csv`, the 153 s of the first measured E12 run
(cluster, 4 executors + DA, 8x) on 2026-12-10, one reading about every 10 s.

| Column | Meaning |
|---|---|
| laptop_time, second | clock time, and seconds since the run started |
| cpu_pct | total CPU use of the laptop |
| clock_ghz | average core clock |
| temp_c | CPU package temperature |
| power_w, limit_w | CPU package power, and its power limit |
| limit_hit | whether the power limit was being hit |
| throttling | how many of the 8 cores were flagged as thermal throttling |
