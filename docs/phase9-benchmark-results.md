# Phase 9 benchmark results — what they show and why

Written 2026-12-02 after the full E1–E6 × 1x–32x matrix. Raw data: `../benchmarks/results/E{1..6}.csv`;
derived table: `../benchmarks/results/summary.csv`; charts and screenshot captions:
`../../report/figures/phase9/`. Companion copy for report writers:
`../../report/briefings/phase9-benchmark-results.md`.

## Bottom line

On this hardware and this workload, the cluster never beats sequential Python. Distribution does work:
more executors give a faster job. But each executor core does far less work than a single Python core,
and the gain from adding executors is too small to make up for that, even at 32x (12 GB).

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
- **What would likely change the result:** more compute per row, data bigger than one machine can hold,
  or separate physical machines. None of these was tested, so describe them only as possible next steps.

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
