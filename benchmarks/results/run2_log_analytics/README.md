# Run 2: `log_analytics`, E7-E12, 8x (2026-12-02)

**Workload:** parse 6 fields (host, hour, method, url, status, bytes), then compute 5 aggregations from
one parse:
- requests per hour
- bytes per hour
- status distribution
- top 100 URLs
- top 20 hosts

The hour is a 2-character string slice, with no timestamp conversion. Python does all 5 in one
streaming pass, and Spark caches the parsed DataFrame.

**Code:**
- `sequential/sequential_log_analytics.py` (E7)
- `spark_job/bench_log_analytics.py` (E8-E12)
- `run_e7_e8.sh`
- `harness/run_all_log_analytics.sh`

**Why it was run:** to test whether more per-row work lets Spark's cores overtake one Python core.

## Mean seconds at 8x (27.7M rows, n=5)

| | mean | sd | CV | Spark speed vs Python |
|---|---|---|---|---|
| E7 sequential Python | **63.16** | 0.97 | 1.5% | 1.00 |
| E8 Spark local (4 cores) | 74.65 | 1.84 | 2.5% | 0.85 |
| E9 K3s 1 executor | 120.24 | 6.36 | 5.3% | 0.53 |
| E10 K3s 2 executors | 85.88 | 3.34 | 3.9% | 0.74 |
| E11 K3s 4 executors, static | 67.64 | 2.61 | 3.9% | 0.93 |
| E12 K3s 4 executors + DA | 67.17 | 2.27 | 3.4% | 0.94 |

**Verdict:** this is Spark's closest result across all runs, at 0.94×, but Python still wins.

The rule set on 2026-12-02 required E11/E12 to beat E7 by more than 10%. It was not met.

The scaling shape is clean: 1 → 2 → 4 executors gives 120 → 86 → 68 s.

## The single-run "gate" that misled us
`E7_gate.csv` and `E11_gate.csv` are the one-run checks taken before the full run: E7 89.0 s and E11
76.3 s, which looked like a 14% Spark win.

That run had no warm-up and N=1. Python paid a cold-NFS-cache cost that the N=5+1 means remove.

**Lesson:** never judge from a single cold run. This is why Run 3's gate used N=5+1 from the start.

## Files and gaps
- `E7.csv`…`E12.csv` and `summary_log_analytics.csv` hold the measured rows.
- `metrics/` holds the CPU traces for E9 and E10 only.
- **Lost:** the E11/E12 8x traces were overwritten by Run 3. That run reused the same file names; see
  `../README.md`. The timings in the CSVs are unaffected.
- **Lost:** the console logs were in the master's `/tmp` and were cleared by a VM reboot. The CSVs hold
  every number.
