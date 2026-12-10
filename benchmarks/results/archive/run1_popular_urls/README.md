# Run 1: `popular_urls`, E1-E6, 1x-32x (baseline, 2026-12-01)

> **Archived 2026-12-10.** Superseded by the Extreme-mode re-run in `../../run1_popular_urls_extreme/`. Kept for comparison.

**Workload:** count requests per URL (about 12K distinct URLs) and keep the top 100. Each line is split
on `"` and on spaces, and one field is extracted.

**Code:**
- `sequential/sequential_popular_urls.py` (E1)
- `spark_job/bench_popular_urls.py` (E2-E6)
- `run_e1_e2_pu.sh` and `run_e1_e2_big.sh`
- `harness/run_all.sh` and `harness/run_experiment.py --workload popular_urls`

**Method:** N=5 measured runs after 1 discarded warm-up. The timer runs inside the job, after the
executors are up. 0 failures out of 216 runs.

## Mean seconds (n=5)

| | 1x | 2x | 4x | 8x | 16x | 32x |
|---|---|---|---|---|---|---|
| E1 sequential Python | 2.7 | 5.6 | 11.3 | **21.6** | 43.7 | 103.7 |
| E2 Spark local (4 cores) | 8.2 | 13.9 | 20.3 | 34.9 | 57.9 | 119.1 |
| E3 K3s 1 executor | 13.7 | 18.3 | 29.4 | 48.7 | 95.9 | 197.3 |
| E4 K3s 2 executors | 10.8 | 15.7 | 21.0 | 39.3 | 80.7 | 158.3 |
| E5 K3s 4 executors, static | 11.7 | 14.3 | 20.6 | 32.4 | 63.5 | 132.7 |
| E6 K3s 4 executors + DA | 12.1 | 13.9 | 20.4 | 31.2 | 69.7 | 144.0 |

**Verdict:** Python is fastest at every size. Spark's position improves with size: E2 reaches 0.34× of
E1's speed at 1x and 0.87× at 32x, but there is no crossover. Full analysis is in
`../../../../docs/phase9-benchmark-results.md`.

## Files
- **Measured runs:** `E1.csv`…`E6.csv`. The 1x-8x rows were run first and 16x/32x appended later.
- **First pass:** `E1_pu.csv` and `E2_pu.csv` are the 1x-8x pass on its own. These rows are also in
  `E1.csv` and `E2.csv`.
- **Summary:** `summary.csv` is the derived table.
- **Logs:** `logs/` holds the console logs. `*_pu.log` covers 1x-8x and `*_big.log` covers 16x/32x.
- **CPU traces:** `metrics/` holds one `kubectl top` CPU trace per cluster run, ~5 s samples, for E3-E6 at
  every size.
- **Dropped pilot:** `pilot_status_codes_dropped/` holds logs from the earlier `status_codes` pilot.
  - That workload was dropped because its 8-key group-by was too light: E1 beat every Spark environment
    by 3-5×.
  - Its parse also kept a slightly different row count: 3,461,580 vs 3,461,544 at 1x.
  - Its numbers are not part of any result.
