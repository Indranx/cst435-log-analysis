# Run 1 (re-run): `popular_urls`, E1-E6, 1x-32x, Extreme power mode (2026-12-10)

This is the Run 1 (baseline) result kept for the report. It replaces the first Run 1 (2026-12-01, now in
`../archive/run1_popular_urls/`), which ran with the laptop in its Balanced power mode.

**What changed from the first run:** only the laptop's power mode, plus monitoring. The code, the
datasets, the cluster and the method are the same.
- MSI Center set to **Extreme Performance**; Windows power plan recorded in `monitoring/host_config.txt`.
- HWiNFO logged the laptop's CPU every 2 s for the whole run.
- `vmstat` logged every VM every 1 s.

**Workload:** count requests per URL (about 12K distinct URLs) and keep the top 100. One field is
extracted from each log line.

**Method:** 5 measured runs after 1 discarded warm-up, for every experiment and size. Spark reads the
dataset over NFS. 0 failed runs out of 216. 1x = 3.46 M log lines (356 MB); 32x = 110.8 M lines.

**Experiments (cluster shape set by `harness/topology.sh`):**
- E1: sequential Python, 1 core, on the master VM
- E2: Spark local mode, 4 cores, one container on the master VM (no Kubernetes scheduling)
- E3: K3s, 1 executor; both workers cordoned, so the job runs on the master only
- E4: K3s, 2 executors on worker 1 (worker 2 cordoned)
- E5: K3s, 4 executors fixed, 2 per worker
- E6: K3s, 1-4 executors with Spark Dynamic Allocation (DA)

**Code:** driver `../../probe/rerun_r1_r3.sh`; summary `../../probe/summarize_rerun.py`; charts
`../../probe/plot_rerun.py`.

## Mean seconds (n = 5)

| | 1x | 2x | 4x | 8x | 16x | 32x |
|---|---|---|---|---|---|---|
| E1 sequential Python | **2.9** | **5.7** | **10.7** | **22.0** | **49.3** | **105.3** |
| E2 Spark local (4 cores) | 7.8 | 11.6 | 16.5 | 27.6 | 53.1 | 107.4 |
| E3 K3s 1 executor (master only) | 12.9 | 17.1 | 27.7 | 47.3 | 91.4 | 178.8 |
| E4 K3s 2 executors (1 worker) | 11.6 | 15.6 | 22.3 | 34.5 | 72.1 | 137.9 |
| E5 K3s 4 executors (2 workers) | 12.2 | 14.2 | 20.8 | 30.7 | 60.4 | 119.6 |
| E6 K3s 4 executors + DA | 12.3 | 14.2 | 20.2 | 30.5 | 59.3 | 118.2 |

Standard deviations are in `monitoring/summary.csv`. Most are under 5% of the mean; the largest are E4
16x (5.8 s, 8%) and E6 32x (7.3 s, 6%).

## Spark's speed relative to Python (Python's time ÷ this time; below 1.00 = slower than Python)

| | 1x | 2x | 4x | 8x | 16x | 32x |
|---|---|---|---|---|---|---|
| E2 Spark local (4 cores) | 0.37 | 0.49 | 0.65 | 0.80 | 0.93 | **0.98** |
| E3 K3s 1 executor | 0.22 | 0.33 | 0.39 | 0.47 | 0.54 | 0.59 |
| E4 K3s 2 executors | 0.25 | 0.36 | 0.48 | 0.64 | 0.68 | 0.76 |
| E5 K3s 4 executors | 0.23 | 0.40 | 0.51 | 0.72 | 0.82 | 0.88 |
| E6 K3s 4 executors + DA | 0.23 | 0.40 | 0.53 | 0.72 | 0.83 | 0.89 |

**Verdict:**
- **Python is fastest at every size**, but Spark closes the gap as the data grows. At 1x Spark spends most
  of its time starting up; at 32x Spark local is within 2% of Python (107.4 s vs 105.3 s), which is inside
  one SD of both, so at 32x the two are effectively tied.
- **Spark local (E2) beats every cluster setup at every size.** The cluster adds scheduling, executor
  start-up and network shuffle, and the extra VMs share the same laptop CPU, so they add little real
  capacity.
- **More executors help:** at 32x, 1 → 2 → 4 executors gives 178.8 → 137.9 → 119.6 s. Going from 1 to 4
  executors is 1.5× faster, not 4×.
- **Dynamic Allocation (E6) is no different from 4 fixed executors (E5)**: every size is within one SD.

![Benchmark times](monitoring/fig_times.png)

## Compared with the first Run 1 (Balanced mode, 2026-12-01)

| | 1x | 2x | 4x | 8x | 16x | 32x |
|---|---|---|---|---|---|---|
| E1 Python | +4% | +2% | -5% | +2% | +13% | +2% |
| E2 Spark local | -5% | -17% | -19% | -21% | -8% | -10% |
| E3 K3s 1 executor | -6% | -6% | -6% | -3% | -5% | -9% |
| E4 K3s 2 executors | +7% | -1% | +6% | -12% | -11% | -13% |
| E5 K3s 4 executors | +4% | -1% | +1% | -5% | -5% | -10% |
| E6 K3s 4 executors + DA | +2% | +2% | -1% | -2% | -15% | -18% |

Negative = faster in this re-run. Python (one core) hardly changed, because one busy core already ran
near full turbo in Balanced mode. The multi-core Spark runs gained up to about 20%, mostly at 8x and
above, where the run is long enough for the power mode to matter. The conclusion of the first run does
not change: Python still wins every size, and Spark's position improves with size.

## What the hardware was doing (monitoring)

Full per-size table: `monitoring/summary.csv` (or run `summarize_rerun.py`, below). The 32x rows show
the pattern most clearly:

| Exp at 32x | Laptop clock (GHz) | Package power (W) | Max temp (°C) | Power-limit hit | Cores thermal-throttling | VM CPU busy (master / w1 / w2) | Run queue, busiest VM |
|---|---|---|---|---|---|---|---|
| E1 Python | 3.16 | 19 | 100 | 0% | 69% | 27 / 0 / 1 % | 1.2 |
| E2 Spark local | 2.41 | 21 | 100 | 0% | 30% | 95 / 0 / 1 % | 4.5 |
| E3 1 executor | 2.68 | 21 | 100 | 0% | 49% | 56 / 0 / 1 % | 3.1 |
| E4 2 executors | 2.26 | 22 | 99 | 0% | 20% | 25 / 91 / 1 % | 4.7 |
| E5 4 executors | 2.00 | 22 | 98 | 0% | 16% | 38 / 89 / 89 % | 5.4 |
| E6 4 executors + DA | 1.99 | 22 | 99 | 0% | 15% | 38 / 90 / 87 % | 5.1 |

How to read it:
- **The more VMs are busy, the slower each core runs.** With one busy VM the laptop clock is 2.4-3.2 GHz;
  with both workers busy (E5/E6) it drops to 2.0 GHz, below the CPU's 2.3 GHz base clock. So doubling
  the executors does not double the computing power.
- **Power is not the limit.** The CPU draws 19-22 W against a 200 W limit, and no power limit was hit in
  any sample.
- **Heat is the limit.** Across the whole run the CPU was at 90 °C or above in 99% of samples (average
  94 °C), reached the 100 °C maximum, and cores reported thermal throttling about a third of the time.
  The share of throttling cores is lower in E5/E6 because the CPU has already lowered its clock for all
  cores, which is the throttling itself.
- **Disk and memory are not the limit.** iowait stayed at or under 1%. The only swapping was in E2 at 32x
  (Spark local on the master), about 25 MiB over five runs, which is too small to affect the time.
- **The VMs were overloaded.** At 32x the busiest VM's run queue was 4.5-5.4 on 4 vCPUs, so more threads
  wanted to run than there were CPUs.

**What this means:** the laptop is limited by heat, not by power. It keeps the CPU at about 94 °C while
drawing about 20 W, and lowers the clock whenever more cores are busy. Spark gains from more executors,
but each executor's core gets slower, so the gain is much less than linear. This matches Run 4, which
found that about 80% of the scaling loss is hardware. This CPU is rated at 45 W, so reaching 94 °C at
20 W points to weak cooling.

![Laptop CPU during the run](monitoring/fig_hardware_timeline.png)

The timeline covers the whole 4.3 h run (clock top, temperature middle, power bottom). Shaded and
unshaded bands mark E1-E6 in order. Each band holds 36 runs (6 sizes × 6), so the clock dips are the
individual Spark jobs. The dips get deeper from E4 onwards, when the worker VMs are used.

## Files

| Path | What it is |
|---|---|
| `E1.csv` … `E6.csv` | One row per run (warm-ups included, marked `warmup`) |
| `metrics/` | `kubectl top` CPU traces, one per cluster run (E3-E6, every size), about 5 s samples |
| `logs/console.log` | Full console output of the run |
| `monitoring/timeline.csv` | Start/end of each experiment, laptop local time and UTC |
| `monitoring/host_config.txt` | Laptop power plan, charger status, and the VM-vs-laptop clock check |
| `monitoring/vmstat/<exp>/<node>.txt` | `vmstat -t -w 1` from each VM, UTC timestamps |
| `monitoring/hwinfo.csv` | The part of the HWiNFO log that covers this run (laptop local time) |
| `monitoring/summary.csv` | One row per experiment × size: times, SD, speed vs Python, monitoring averages |
| `monitoring/fig_times.png`, `monitoring/fig_hardware_timeline.png` | The two charts |

**Record counts:** E1 reports every parsed log line (3,461,544 at 1x); the Spark jobs report the rows
that reach the URL count (2,451,323 at 1x). Both are the same as in the first run.

**Caveat on the flags:** HWiNFO's package-level "thermal throttling" flag reads Yes in every sample,
even at idle, so it is not used. The per-core flags are used instead (share of cores flagged).

To rebuild the summary and charts from the raw files:

```
python probe/summarize_rerun.py results/run1_popular_urls_extreme
python probe/plot_rerun.py results/run1_popular_urls_extreme
```
