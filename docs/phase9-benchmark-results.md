# Phase 9 benchmark results — what they show and why

Three benchmark runs, all on the same 3-VM cluster and harness, with N=5 measured runs after 1 discarded
warm-up.

| Run | Date | Workload | Sizes | Python 8x | Best Spark 8x | Spark speed vs Python |
|---|---|---|---|---|---|---|
| **1 (baseline)** | 2026-12-01 | `popular_urls`: 1 field, 1 group-by | 1x-32x | 21.6 s | 31.2 s (E6) | 0.69× |
| **2** | 2026-12-02 | `log_analytics`: 6 fields, 5 group-bys | 8x | 63.2 s | 67.2 s (E12) | 0.94× |
| **3** | 2026-12-08 | `session_analytics`: typed columns + sessions | 8x | 112.7 s | 165.6 s (E12) | 0.68× |

**Data:**
- Raw data and per-run READMEs: `../benchmarks/results/run{1,2,3}_*/` (index in
  `../benchmarks/results/README.md`).
- Charts and screenshot captions: `../../report/figures/phase9/`.
- Companion copy for report writers: `../../report/briefings/phase9-benchmark-results.md`.

## Bottom line

On this hardware, the cluster never beats sequential Python. That held for three workloads of increasing
per-row work, including one designed around Spark's strengths (Run 3).

- **Distribution does work:** more executors always give a faster job.
- **But each Spark core does about 4-5× more CPU work per row than one Python core.** The cluster has to
  provide about 5 efficient cores just to break even. Three VMs sharing one 8-core laptop cannot do that.
- **Run 1 (sections below)** explains the baseline.
- **Run 2** came closest.
- **Run 3** shows, with measurements, why "add typed analytics work" did not tip the balance.

# Run 1 — `popular_urls`, E1–E6, 1x–32x (baseline, 2026-12-01)

Raw data: `../benchmarks/results/archive/run1_popular_urls/`.

## What we ran

- **Workload:** `popular_urls`. Count requests per URL (~12K distinct URLs) and keep the top 100.
- **Same work everywhere:** E1 (plain Python) and E2–E6 (Spark) read the same file, split each line the
  same way, count by URL and write the top 100.
- **Check:** E1's top-5 URLs and counts match Spark's exactly.
- **Timing:** each cell is the mean of 5 runs after 1 discarded warm-up. The timer starts after Spark's
  executors are up, so pod and JVM start-up is not counted.
- **Environments:** E1 sequential Python on the master VM; E2 Spark local (4 cores, master VM); E3 K3s
  1 executor on the master; E4 K3s 2 executors (master + worker-1); E5 K3s 4 executors, static, 3 nodes;
  E6 K3s 4 executors with Dynamic Allocation, 3 nodes.
- **Dataset sizes:** 1x = 3.46M lines (373 MB) up to 32x = 110.8M lines (12 GB). 16x and 32x were added
  after 1x–8x showed no crossover. 32x is larger than the master's 10 GB RAM.

## The numbers (mean seconds, n = 5)

| | 1x | 2x | 4x | 8x | 16x | 32x |
|---|---|---|---|---|---|---|
| E1 sequential Python | 2.7 | 5.6 | 11.3 | 21.6 | 43.7 | 103.7 |
| E2 Spark local | 8.2 | 13.9 | 20.3 | 34.9 | 57.9 | 119.1 |
| E3 K3s 1 executor | 13.7 | 18.3 | 29.4 | 48.7 | 95.9 | 197.3 |
| E4 K3s 2 executors | 10.8 | 15.7 | 21.0 | 39.3 | 80.7 | 158.3 |
| E5 K3s 4 executors, static | 11.7 | 14.3 | 20.6 | 32.4 | 63.5 | 132.7 |
| E6 K3s 4 executors + DA | 12.1 | 13.9 | 20.4 | 31.2 | 69.7 | 144.0 |

Standard deviations, throughput and both speedup columns (vs E1, vs E2) are in `summary.csv`.

## Three separate findings

**1. Scaling inside Spark is real, but weak.** At every large size, going from 1 to 4 executors makes the
job about 1.5× faster. Perfect scaling would be 4×, so we get roughly a third of the ideal gain. More
executors always helped: E3 slowest, then E4, then E5 ≈ E6.

**2. The cluster only barely beats Spark running on one machine.** E5 beats E2 at 8x by about 8%. It ties
at 2x and 4x, and is slower at 1x, 16x and 32x. At 32x the single-machine Spark run (119 s) beats the
4-executor cluster (133 s).

**3. Python is fastest at every size.** At 1x it is 3× faster than Spark local, and the gap narrows with
size. At 32x Python is still ahead of the best cluster run, 103.7 s against 132.7 s.

## Why this happens

**Measured:**
- **Python is really sequential.** One process, one thread, so there is no hidden parallelism.
- **The cluster is CPU-bound.** Executors use about 1.7 of their 2.0 cores. They are busy, not waiting.
- **Storage is not the limit.** Cold reads on the master run at 650–950 MB/s. One worker over NFS gets
  about 143 MB/s, and the cluster only needs about 90 MB/s.
- **Per-row speed:** at 32x, Python processes about 1.07M rows/s on one core. The cluster processes about
  0.84M rows/s across 8 executor cores, roughly 10× less per core.
- **Distribution costs efficiency:** Spark local does about 0.23M rows/s per core. The cluster does about
  0.1M rows/s per core.
- **Where Spark's time goes:** in an earlier 8x test, just scanning the text file took about 9 s of a
  ~32 s run, and the group-by took most of the rest.

**Hypotheses, not isolated:**
- **Why the cluster loses per-core speed:** moving data between executors for the shuffle, the NFS client
  using CPU, and 12 virtual CPUs sharing one laptop's 8 physical cores.
- **Why Python is so quick:** each row needs one string split and one counter increment, both done in C.
  Spark pays JVM object, serialization and shuffle costs on every row, and with so little work per row
  that overhead dominates.

## What we ruled out

| Suspect | Result |
|---|---|
| Executor start-up time | Excluded from the timer |
| Python secretly parallel | Checked: 1 thread |
| Unfair parsing | Both use the same split; outputs identical |
| Too few Spark partitions | More partitions were not faster (cold test) |
| `split` vs `substring_index` | `split` was no slower |
| NFS or disk limit | Measured: not the bottleneck |
| Executor start-up affecting E6 | Warm-up forces all 4 executors up before timing |

Note on method: a first tuning test ran all variants inside one long-lived Spark session, which flattered
high partition counts and `substring_index`. It was invalid, because every real run is a fresh JVM. The
cold re-test (a fresh spark-submit per run) reversed the ranking, and the defaults stayed.

## How to read it honestly

- **Defensible claim:** for a light, single-pass aggregation on a 3-VM cluster that shares one laptop,
  Spark's distribution overhead is larger than its parallel gain up to 12 GB. Within Spark, adding
  executors gives a steady ~1.5× speedup, and Spark's position relative to Python improves with size
  (E2 vs E1 goes from 0.34× at 1x to 0.87× at 32x).
- **Not defensible:** "Spark is faster" or "we reached the crossover." The data does not show that.
- **What might change the result:**
  - **More compute per row: tested later, in Runs 2 and 3.** It narrowed the gap (Run 2: 0.94×) but
    never closed it. See below.
  - **Data bigger than one machine, or separate physical machines: still untested.** Describe them only
    as possible next steps.

## Caveats

- Run-to-run variation is about 1–7%, so differences under roughly 10% (E5 vs E6, and E5 vs E2 at 4x–8x)
  are not reliable.
- E6 (dynamic allocation) is about 10% slower than E5 at 16x and 32x. Cause not investigated.
- At 32x the file no longer fits in the master's page cache, so the warm-up no longer makes reads hot.
- E1 and E2 read from the master's local disk, while E3–E6 read over NFS. This slightly favours E1/E2.
- The benchmark submits through the API's own spark-submit builder (as `api-sa`) but skips the HTTP hop;
  the bench script runs from the results NFS share, so no image rebuild or push was needed.
- An earlier status_codes workload was dropped: its 8-key group-by was too light, and E1 beat every
  Spark environment by 3–5×. Those numbers are not part of the final results.

# Run 2 — `log_analytics`, E7–E12, 8x (2026-12-02)

Raw data and details: `../benchmarks/results/run2_log_analytics/README.md`.

**Question:** does more per-row work let Spark's cores overtake one Python core?

**Workload:**
- Parse 6 fields (host, hour as a 2-character slice, method, url, status, bytes).
- Compute 5 aggregations from that one parse: requests/hour, bytes/hour, status distribution, top 100
  URLs and top 20 hosts.
- Python does everything in one streaming pass; Spark caches the parsed table.

| 8x, n=5 | E7 Python | E8 local | E9 1 exec | E10 2 exec | E11 4 exec | E12 4 exec + DA |
|---|---|---|---|---|---|---|
| mean (s) | **63.16** | 74.65 | 120.24 | 85.88 | 67.64 | 67.17 |
| Spark speed vs Python | 1.00 | 0.85 | 0.53 | 0.74 | 0.93 | 0.94 |

**Result:** Spark's closest result in any run, but still no win. Scaling inside Spark is clean:
1 → 2 → 4 executors gives 120 → 86 → 68 s.

**Moving towards Spark:** Python slowed 2.9× compared with Run 1 (21.6 → 63.2 s). The cluster slowed only
2.2× (31.2 → 67.2 s).

**Lesson on gating:** a single cold run before this (E7 89.0 s vs E11 76.3 s) looked like a 14% Spark
win. With a warm-up and 5 runs it disappeared. The cold run had charged Python a one-off NFS cache-miss
cost.

# Run 3 — `session_analytics`, E7/E8/E11/E12, 8x (2026-12-08)

Raw data, diagnostics and the full measured explanation: `../benchmarks/results/archive/run3_session_analytics/README.md`.
Plan and decision: the Phase 9b plan and `../../report/anchors/decisions.md` (2026-12-08).

## What it tested

A 2x probe on 2026-12-08 showed that Spark converts timestamps more cheaply than Python. From that we
hypothesised that typed analytics work favours Spark: real timestamps, derived columns, and per-host
sessions via window functions.

Run 3 was built around that hypothesis:
- The Python baseline was hand-optimized: a per-day date cache and integer slicing, the strongest honest
  version.
- A correctness gate came first. Python, Spark local and the cluster produced byte-identical outputs in all
  7 files at 1x.
- The decision rule was committed before running: Spark had to be more than 10% faster at 8x.

## Result

| 8x, n=5 | mean | CV | Spark speed vs Python |
|---|---|---|---|
| E7 Python | **112.72 s** | 1.0% | 1.00 |
| E8 Spark local | 189.61 s | 5.3% | 0.59 |
| E11 K3s 4 executors | 167.77 s | 0.6% | 0.67 |
| E12 K3s 4 executors + DA | 165.56 s | 1.4% | 0.68 |

Spark was about 49% slower. The rule failed, so it stays a negative result: no re-tuning, and no full
matrix.

## Why it happened (measured after the run)

Diagnostics: phase timings, a column-by-column cost test, and Spark event logs, at 2x and 8x.

1. **80% of Spark's time is reading, parsing, deriving columns and building its cache.** Sessions take
   only 14%.
   - The event log shows that stage used 492 CPU-seconds at 8x, 94% CPU-busy.
   - **0 bytes spilled** and only 10 s of GC, so this is not a memory, disk or NFS problem.
2. **Spark uses about 4× more CPU per row than Python:** 17.8 µs vs 4.2 µs.
   - Over the whole job it used 4.5-5× more CPU (572 vs ~120 CPU-s).
   - With 4 cores, Spark local cannot get below about 143 s; Python takes 113 s.
   - The cluster's 4 executors ran at a median of 6.6-7.1 of 8 cores, but they share one laptop's 8
     physical cores, so they burned about twice local's CPU for the same work.
3. **The new columns are string work, which Spark is slow at.**
   - At 2x: file type cost Spark +7.0 s, day of week (a second date parse per row) +2.9 s, and caching the
     7 columns about +22 s.
   - Python computes date work once per day (59 days, not 27.7M rows), and its string handling runs in C.
4. **Sessionization is cheap for Python because the log is already in time order.**
   - Python's Timsort sorted 27.7M values in 2.45 s.
   - Spark had to shuffle 374 MB and sort, which took 24.6 s.

## What the plan got wrong

The estimate predicted Python ~120-130 s and Spark ~80-95 s. Python's half was right; Spark's half was
wrong by about 2×.

- **The probe was asymmetric.** Python's probe already ran almost the whole job. Spark's probes ran
  cheaper jobs: fewer and easier columns, no cache, and a sessions test the optimizer had pruned to two
  columns. That last result was flagged "not comparable", then used anyway.
- **The timestamp lever was real but small:** about 3% of Spark's runtime. The costs that dominated
  (deriving string columns and building the cache) were never probed.
- **"Sort by host and time" was assumed to be Spark's strength.** That holds when data is unordered or
  bigger than one machine. Here it is neither.

Process lesson: probe the full pipeline on both sides at the target size before predicting, not
isolated pieces of it.

# Across all three runs

- **The constant is CPU per row, not the workload label.**
  - On this hardware, one Spark core does about a quarter of the per-row work of one Python core:
    Run 1 ~4.5×, the Run 3 probe split-parse 3.6×, Run 3 full job 4.5-5×.
  - So Spark needs roughly 5 or more efficient cores to beat one Python thread. This is the "COST" idea
    (McSherry, Isard and Murray, *Scalability! But at what COST?*, HotOS 2015).
  - Our cluster's vCPUs share one 8-core laptop, so it never reaches that.
- **Run 2 came closest** because it had the least per-row string derivation relative to its aggregation
  work.
- **Defensible claim:**
  - For log analytics that fits on one machine and arrives in time order, a well-written single-threaded
    Python program beats Spark on a 3-VM single-laptop cluster, for every workload we tried.
  - Within Spark, adding executors still gives a steady speedup.
- **Not defensible:** "Spark is slower in general." We did not test separate physical machines, data
  larger than one machine, unordered multi-source data, large joins, or iterative algorithms over cached
  data. Those are the regimes Spark is designed for, so describe them only as future work.
