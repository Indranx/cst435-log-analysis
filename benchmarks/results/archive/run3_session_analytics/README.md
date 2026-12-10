# Run 3: `session_analytics`, E7/E8/E11/E12, 8x (2026-12-08)

> **Archived 2026-12-10.** Superseded by the Extreme-mode re-run in `../../run3_session_analytics_extreme/`. Kept for comparison; the `diagnostics/` here still explain why Spark loses.

**Workload (spec: Phase 9b plan, §3):**
- **Parse:** the same split-based parse as Run 2.
- **Typed columns:** a real timestamp converted to epoch seconds, plus day of week, hour, file type
  (from the URL extension) and status class.
- **Sessions:** each host's requests are grouped into sessions, with a new session after 30 idle minutes.
- **Outputs:** 7 small result tables.

**Python baseline:** hand-optimized. It uses a per-day cache for dates and integer slicing for times, so
nobody can claim Python was handicapped.

**Code:**
- `sequential/sequential_session_analytics.py` (E7)
- `spark_job/bench_session_analytics.py` (E8/E11/E12)
- `run_e7_e8_session.sh`
- `harness/run_all_session_analytics.sh`

**Correctness gate (passed before any timing):** Python, Spark local and the cluster produced identical
output in all 7 files at 1x (`harness/compare_outputs.py`).
- 3,461,544 rows and 306,523 sessions at 1x.
- At 2x the row count doubles and the session count stays 306,523. That is expected, because 2x is the
  same log repeated.

**Pre-committed rule (D6):** Spark had to be more than 10% faster than Python at 8x. Otherwise Run 3 is a
documented negative result, with no re-tuning.

## Mean seconds at 8x (27.7M rows, n=5)

| | mean | sd | CV | Spark speed vs Python |
|---|---|---|---|---|
| E7 sequential Python | **112.72** | 1.08 | 1.0% | 1.00 |
| E8 Spark local (4 cores) | 189.61 | 10.12 | 5.3% | 0.59 |
| E11 K3s 4 executors, static | 167.77 | 0.95 | 0.6% | 0.67 |
| E12 K3s 4 executors + DA | 165.56 | 2.31 | 1.4% | 0.68 |

**Verdict:** D6 is not met. Spark is about 49% slower than Python. E9/E10 and the full 1x-32x matrix were
not run, per the rule.

## Why Spark lost (measured, not guessed)
The diagnostics ran after the benchmark and do not change the numbers above. Their outputs are in
`diagnostics/`, and the scripts are in `../../../probe/`:
- `diag_run3_spark_phases.py` and `diag_run3_py_phases.py`: per-phase timings
- `diag_run3_spark_columns.py`: cost of each column, added one at a time
- `diag_eventlog.py`: Spark event log, per stage

### 1. Spark's time goes into per-row string work and building its cache, not into sessions
One diagnostic run each at 8x, warm cache, on the master VM:

| Phase | Spark local, 4 cores | Python, 1 core |
|---|---|---|
| Read, parse and derive columns (Spark also builds its in-memory cache) | **142.8 s (80%)** | **116.9 s (93%)** |
| Sessionize: sort by host and time, then scan | 24.6 s (14%) | 6.4 s (5%), of which `sorted()` was only 2.45 s |
| Write the 7 small outputs (Spark: ~10 small jobs) | 10.5 s (6%) | 2.5 s |
| Total | 177.9 s | 125.9 s |

The Python diagnostic run includes timing hooks; the benchmark mean is 112.7 s.

The Spark event log (`diagnostics/spark_eventlog_stages_8x.txt`) shows that the first stage alone used
**492 CPU-seconds**. It was 94% CPU-busy, with **0 bytes spilled** to memory or disk and only 10.5 s of
GC. So this is not a memory, disk or NFS problem: Spark is simply doing more CPU work per row.

### 2. Per row, Spark uses about 4× the CPU that Python does
- Spark's first stage: 492 CPU-s ÷ 27.7M rows = **17.8 µs of CPU per row**.
- Python's whole pass: 117 s on one core = **4.2 µs per row**.
- Whole job: Spark used 572 CPU-s against Python's ~113-126 CPU-s, **4.5-5× more CPU** for the same answer.
- With 4 cores, the best Spark local can do is 572 / 4 ≈ 143 s, which is still slower than Python's 113 s.
  To tie, Spark would need about 5 fully efficient cores.

The cluster cannot supply those cores, because its 12 vCPUs share one laptop's 8 physical cores. During
the E11/E12 runs, the 4 executors used a median of 6.6-7.1 of their 8 cores for about 168 s. That is
roughly 1,100-1,200 CPU-s, about twice what Spark local needed for the same job. The extra comes from the
shared cores, the NFS client and the network shuffle.

### 3. Which columns cost Spark the most
Spark local at 2x, one scan, no cache, adding one column at a time
(`diagnostics/phases_and_columns_2026-12-08.txt`):

| Columns | Time | Added cost |
|---|---|---|
| host + epoch (timestamp conversion) | 15.4 s | base |
| + bytes | 17.9 s | +2.5 s |
| + day of week (`to_date` + `dayofweek`, a second date parse per row) | 20.8 s | +2.9 s |
| + hour | 20.9 s | +0.1 s |
| + **file type** (`substring_index` ×3, `lower`, `instr`, CASE over 4 lists) | **27.9 s** | **+7.0 s** |
| + status class | 28.6 s | +0.7 s |
| **+ caching those 7 columns** (benchmark's parse+cache phase at 2x) | 50.6 s | **≈ +22 s** |

The caching row is inferred by comparing two separate runs.

Python pays almost none of these costs:
- **Day of week and date:** computed once per distinct day (59 days), not once per row.
- **File type:** a few calls to `str.split`/`rsplit` and set lookups, all implemented in C.
- **Caching:** Python has nothing to cache. It does everything in one streaming pass.

### 4. Sessionization is cheap for Python because the log is already in time order
- The plan treated "sort by host and time" as a Spark strength, but the NASA log is written in time order.
- At 8x, each host's events arrive almost sorted: only 2.7M order breaks across 27.7M events.
- Python's `sorted()` (Timsort) exploits this and sorted 27.7M values in **2.45 s**.
- Spark does not know the input is ordered. It hash-shuffles every row by host (374 MB) and sorts each
  partition, which took 24.6 s.

### 5. Why the plan predicted a Spark win anyway (planning errors, 2026-12-08)
- **The probe was asymmetric.** Python's probe variant already did almost the whole job, and its estimate
  held: 2x probe 30.4 s → about 120 s at 8x, actual 112.7 s.
  - Spark's probe variants were all cheaper than the real job: 6 easy columns, no cache, and a sessions
    test where the optimizer had removed every column except host and time.
  - The plan flagged that last result as "not comparable", then used it in the estimate anyway.
  - At 2x the real Spark job took 67.0 s, against the 19.2 s probe figure the estimate was built on (3.5×).
- **The timestamp lever was real but small.** Spark converts timestamps more cheaply than Python (+2.2 s
  vs +10.2 s at 2x). But that is about 3% of Spark's total. The costs that dominate (deriving string
  columns and caching) were never probed.
- **The new columns were string work again.** File type is exactly the kind of per-row string handling
  that Run 1 already showed Spark is about 4× slower at per core.
- **Sessionization was assumed to favour Spark.** It does when data is unordered or too big for one
  machine. Neither is true here (point 4).

### 6. What this means
This is the "COST" effect (McSherry, Isard and Murray, *Scalability! But at what COST?*, HotOS 2015).
- COST is how many cores a distributed system needs to beat one well-written single thread.
- For these log workloads on this hardware, Spark's COST is about 5 cores or more. A 3-VM cluster on one
  8-core laptop cannot provide that.
- In all three runs, Spark's speed relative to Python stayed between 0.67× and 0.94×.
- The closest result was Run 2, which had the least extra per-row string derivation.

## Files
- `E7.csv`, `E8.csv`, `E11.csv`, `E12.csv` and `summary_session_analytics.csv` hold the measured rows.
- `logs/E7_E8_8x.log` and `logs/E11_E12_8x.log` are the console logs.
- `metrics/` holds the CPU traces for the E11/E12 8x runs (`E11_1x_run1.csv` is from the correctness check
  in step B4, not a timed run).
- `diagnostics/` holds the root-cause measurements above. Raw Spark event logs are in `diagnostics/raw/`,
  which is not tracked by git.
