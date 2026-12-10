# Run 4: "Is the hardware really the limit?" (monitoring run)

The plan and decision rules are in the Phase 9c plan. They were fixed before any of this ran.

## Step A: storage control (2026-12-09), `stepA_storage/`

**Question.** Spark's cluster executors read the dataset over NFS from the master, while Python (E7) reads
the master's local disk. Does that difference matter?

**Method.**
- **Script and data:** the same Python script (`sequential_log_analytics.py`, 8x, 27,692,352 rows), run on
  three paths.
- **Order:** sequential, with the cluster idle.
- **Runner:** `benchmarks/probe/run_stepA_storage.sh`.

| Tag | Where | Condition | Measured runs | Mean (s) | vs A-local |
|---|---|---|---|---|---|
| A-local | master | local disk, page cache warm (the E7 condition) | 71.44, 69.80, 70.56 | **70.60** | 1.00 |
| A-nfs-warm | worker-1 | NFS, worker page cache warm after the warm-up run | 68.67, 70.98, 74.34 | **71.33** | +1.0% |
| A-nfs-cold | worker-1 | NFS, worker `drop_caches` before every run (master cache warm) | 84.65, 85.57, 85.09 | **85.10** | **+20.5%** |

**Pre-committed rule.** If A-nfs-cold is within 5% of A-local, storage is ruled out. Otherwise storage is a
factor and must be removed before the Run 4 sweep. **Result: +20.5%, so storage IS a factor.**

**What it means.**
- **If the data is already in the worker's memory,** NFS costs nothing (+1.0%, within noise).
- **If every byte must cross NFS,** reading the 2,847 MB file adds about 14.5 s to a single-threaded job.
  NFS on its own delivers about 122 MB/s per worker (measured with `cat`, first read: 23.3 s).
- **The unknown is which case Spark's benchmark runs were in.**
  - Executor tasks land on different workers from run to run, and each worker's free memory (about
    3-5.5 GB) must hold the executors as well as the page cache.
  - So Spark's measured runs sat somewhere between warm and cold. Run 4 measures this directly: network
    bytes received per worker during each Spark run.
- **The gap matters most for Run 2.** Spark lost there by only about 6% (67.2 s vs 63.2 s), so NFS cost could
  plausibly account for that gap. It cannot account for Run 3's 49% gap, or for Run 1, where Spark local
  (E2) also lost while reading local disk.

**Side finding: the laptop's speed drifts between days.**
- A-local is the exact E7 condition, yet it took 70.6 s today against 63.2 s in Run 2: 12% slower.
- Same script, same VM, same file. Only the day and the laptop's state differ (power and thermal state,
  time since boot).
- Consequence: comparisons are only valid within one session. Run 4 re-runs Python alongside every Spark
  configuration, and records the laptop's CPU clock (`% Processor Performance`) to explain such drift.

**Next.** Per the rule, the Run 4 sweep runs Spark with the dataset on each worker's local disk (option B).
E11 is also run once on NFS in the same session, which measures Spark's own NFS cost directly.

## Step B: monitored sweep (2026-12-09), `sweep_8x/` (dry run: `sweep_1x/`)

**Setup.**
- **Workload:** `log_analytics` 8x, 1 warm-up + 3 measured runs per configuration.
- **Storage:** Spark executors read a local copy of the dataset (`/var/lib/bench-datasets`, via hostPath),
  except `E11_nfs`.
- **Order:** Python runs first and last (to measure drift).
- **Scripts:** `probe/run4_sweep.sh` (driver), `probe/monitor_node.sh` (VM monitors) and
  `probe/analyze_run4.py`, which writes `analysis_runs.csv` and `analysis_summary.txt`.

| | E7 start | E9 (2 cores) | E10 (4) | E11 (8) | E11 NFS (8) | E7 end |
|---|---|---|---|---|---|---|
| Time (s) | 85.0 | 131.5 | 100.1 | 81.8 | 78.8 | 76.4 |
| Spark task CPU (s) | | 224.8 | 297.0 | 429.4 | 417.6 | |
| **CPU per row (µs)** | | **8.1** | 10.7 | **15.5** | 15.1 | |
| Task time on CPU | | 92.2% | 87.0% | 83.6% | 83.4% | |
| Executor slots busy | | 92.6% | 85.1% | 78.5% | 79.4% | |
| **Laptop clock (% of 2.3 GHz)** | 117.5 | 110.9 | 95.8 | **87.6** | 88.3 | 125.0 |
| VMware CPU use (logical CPUs) | 1.3 | 2.5 | 4.3 | 7.6 | 7.9 | 1.3 |
| Laptop total CPU | 24.6% | 28.6% | 44.6% | 64.6% | 60.8% | 15.8% |
| Worker iowait / swap | | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | |
| NFS data received per worker | | | | 4-8 MB | 519-573 MB | |

- **USE check.**
  - CPU is the only saturated resource: worker vCPUs are 80-87% busy, and the run queue averages 4.3-4.5
    on 4 vCPUs with peaks of 9.
  - Disk wait is 0%, swap is 0, disk reads are at most 10 MB/s, and the network is far below capacity.
  - VM steal reads 0% throughout, because VMware does not report it. That is why the laptop itself was
    monitored.
- **Storage (H3): ruled out for Spark.**
  - The NFS run was as fast as the local-copy run (78.8 s vs 81.8 s, within run-to-run drift), with the
    same CPU per row.
  - About 1.1 GB of the 5.5 GB read crossed NFS; the rest came from the workers' page cache.
  - So NFS did not decide Run 2.
- **The same work costs 1.9× more CPU per row when 8 cores are busy than when 2 are** (8.1 → 15.5 µs).
  Meanwhile the laptop's clock falls from 111% to 88% of base.
- **Python drift within the session.** E7 went from 85.0 s to 76.4 s as the laptop's clock rose from
  117.5% to 125.0%. In this session Spark at 8 cores (79-82 s) roughly ties Python (76-85 s). That is
  consistent with Run 2's 0.94×.

## Step C: hardware contention control (2026-12-09), `stepC_contention/`

**Question.** Is the 1.9× rise in Spark's CPU per row caused by the hardware, or by something Spark does?
For example, 4 JVMs would each warm up their JIT compiler separately.

**Method.**
- K identical single-threaded Python processes (`sequential_log_analytics.py`, 1x) run at the same time,
  placed like Spark's executor cores: K = 1, 2, 4 on worker-1, and 8 = 4 + 4 on both workers.
- No Spark, no JVM, no shared data structures: the processes have nothing in common except the hardware.
- Runner: `probe/run4_contention.sh`.

| K processes | Time per run (s) | Slowdown vs K=1 | Total throughput (single-core equivalents) | Laptop clock | VMware CPU use (logical CPUs) |
|---|---|---|---|---|---|
| 1 | 9.94 | 1.00× | 1.00 | 122.8% | 1.4 |
| 2 | 11.17 | 1.12× | 1.78 | 117.1% | 2.2 |
| 4 | 13.51 | 1.36× | 2.94 | 106.0% | 4.2 |
| 8 | 19.14 | **1.93×** | **4.16** | **89.6%** | 8.2 |

**Result.**
- Plain Python slows down by the same factor as Spark: 1.93× vs 1.91×.
- So the rise in per-row cost is caused by the hardware: 8 busy cores on this laptop do only about 4.2
  cores' worth of work.
- About 1.37× of that is the clock dropping (122.8% → 89.6%). The rest comes from hyper-thread pairs and
  the three VMs sharing the 8 physical cores, their caches and memory bandwidth.

## Laptop configuration checks (2026-12-10)

These rule out a misconfigured host as the cause:

| Check | Result | Why it matters |
|---|---|---|
| Hyper-V running under Windows (`HypervisorPresent`) | **No** | If it were, VMware would have to run on top of Hyper-V, which is much slower |
| VMware monitor mode (each VM's `vmware.log`) | **CPL0** on all 3 VMs | CPL0 is VMware's own native mode. `ULM` would mean it was running through Hyper-V |
| Memory Integrity / VBS | Off | Both force Hyper-V on |
| Power source | AC (battery 90%) | Laptops cut CPU power limits on battery |
| Windows power mode | Balanced plan with overlay `ded574b5…` (believed to be "Best performance") | Lower modes cap the clock |
| vCPUs per VM | 4 (12 in total, on 8 physical cores / 16 threads) | Over 8 busy vCPUs, VMs must share physical cores |
| WSL | Service running, no WSL VM (no `vmmem`) | Harmless while no hypervisor is present |

**Not checkable from software:**
- the MSI Center performance mode (for example Extreme Performance, Balanced or Silent), which sets the
  laptop's power limits
- cooling conditions

These are the most likely cause of the 12-20% drift between days (E7 63.2 s in Run 2 vs 76-85 s in Run 4).
The Extreme-mode repeat below supports this: with the power mode fixed, E7 held at 70.5-70.8 s for the whole session.

Spark's 8-core time, relative to perfect scaling from 2 cores, breaks down into three multiplicative factors
(ln-shares of the 2.49× total):

| Factor | Value | Share | Cause |
|---|---|---|---|
| CPU per row rises (8.1 → 15.5 µs) | 1.91× | about 71% | **Hardware**: shown to be identical for plain Python (Step C) |
| Less task time on CPU (92.2% → 83.6%) | 1.10× | about 11% | CPU saturation inside the VMs (run queue above vCPU count). Hardware capacity, partly Spark's thread count |
| Executor slots idle (92.6% → 78.5% busy) | 1.18× | about 18% | **Spark's fixed overhead** (driver-only phases, scheduling, the slowest tasks) |

Check: 32.9 s (perfect scaling) × 1.91 × 1.10 × 1.18 = 81.9 s, against 81.8 s measured.

**Decision rules (Phase 9c), result: H1 supported, with a measured share for H2.**
- **H1 conditions:**
  - CPU is the saturated resource: yes.
  - Per-row CPU rises with core count, and the clock drops: yes.
  - The cores needed to beat Python exceed what the laptop can supply: yes. Spark needs all 8 cores just
    to tie, and 8 busy cores deliver only about 4.2 effective cores.
- **H2 (Spark's fixed overhead)** is real but smaller, at about 18%.
- **H3 (storage)** is ruled out.

**The claim the report can make.**
- About 80% of the shortfall from ideal scaling is the laptop's hardware: the clock drops under all-core
  load, and hyper-thread pairs and the VMs contend for the same physical cores. About 20% is Spark's own
  coordination overhead.
- On this one laptop, adding Spark cores mostly adds contention rather than capacity.
- This matches McSherry et al.'s COST argument and Appuswamy et al.'s scale-up findings.
- **Caveat:** "Spark would win on separate machines" is an inference, not a measurement. If the per-row
  cost stayed at its 2-core level (8.1 µs), E11 would take about 43 s, roughly 1.8× faster than Python.
  That extrapolation assumes the slot-idle and on-CPU ratios stay the same.

## Repeat in Extreme mode (2026-12-10), `extreme/`

**Why.** The Balanced-mode results above could be blamed on a power setting rather than on the hardware.
The MSI Center mode was switched to Extreme Performance, with the Windows power mode on Best performance
(overlay `ded574b5…`, recorded in `extreme/host_config.txt`, AC power). Steps A, C and B were then re-run
unchanged, in one overnight session (00:48-01:49), with `TAG=extreme bash probe/run4_all.sh`.

**Step A (storage), Extreme.**

| Tag | Measured runs | Mean (s) | vs A-local | Balanced |
|---|---|---|---|---|
| A-local | 70.02, 67.86, 66.92 | **68.27** | 1.00 | 70.60 |
| A-nfs-warm | 67.17, 67.58, 67.26 | **67.34** | −1.4% | +1.0% |
| A-nfs-cold | 74.52, 72.51, 71.78 | **72.94** | **+6.8%** | +20.5% |

The cold-NFS penalty shrank from 20.5% to 6.8%. It is still above the 5% rule, so the sweep again ran Spark
on local copies plus one NFS control run. That NFS control (below) is the decisive test, and it again shows
no cost.

**Step B (sweep), Extreme vs Balanced** (`extreme/sweep_8x/analysis_summary.txt`):

| | E7 start | E9 (2 cores) | E10 (4) | E11 (8) | E11 NFS (8) | E7 end |
|---|---|---|---|---|---|---|
| Time (s), Extreme | 70.8 | 115.3 | 85.1 | **69.9** | 70.9 | 70.5 |
| Time (s), Balanced | 85.0 | 131.5 | 100.1 | 81.8 | 78.8 | 76.4 |
| **CPU per row (µs)**, Extreme | | **7.10** | 9.04 | **13.45** | 13.59 | |
| CPU per row (µs), Balanced | | 8.1 | 10.7 | 15.5 | 15.1 | |
| Task time on CPU, Extreme | | 92.1% | 86.6% | 83.7% | 82.6% | |
| Executor slots busy, Extreme | | 92.7% | 84.9% | 79.6% | 80.3% | |
| **Laptop clock**, Extreme | 134.5 | 122.2 | 106.9 | **94.2** | 94.2 | 135.3 |
| Laptop clock, Balanced | 117.5 | 110.9 | 95.8 | 87.6 | 88.3 | 125.0 |
| VMware CPU use (logical CPUs), Extreme | 1.3 | 2.5 | 4.3 | 7.6 | 8.0 | 1.3 |

Worker iowait and swap stayed at 0; the worker run queue was again 4.2-4.5 on 4 vCPUs. In `E11_nfs` each
worker received about 760 MB over NFS, against 4-6 MB in the local runs.

**Step C (contention), Extreme** (`extreme/stepC_contention/`):

| K processes | Time per run (s) | Slowdown vs K=1 | Total throughput | Laptop clock | VMware CPU use |
|---|---|---|---|---|---|
| 1 | 9.28 | 1.00× | 1.00 | 133.9% | 1.4 |
| 2 | 10.31 | 1.11× | 1.80 | 125.6% | 2.3 |
| 4 | 12.72 | 1.37× | 2.92 | 108.2% | 4.3 |
| 8 | 18.35 | **1.98×** | **4.05** | **93.4%** | 8.2 |

**Decomposition, Extreme** (same method as Balanced; perfect scaling = E9 / 4 = 28.8 s):

| Factor | Extreme | Share | Balanced | Share |
|---|---|---|---|---|
| CPU per row rises | 7.10 → 13.45 µs = 1.89× | about 72% | 1.91× | about 71% |
| Less task time on CPU | 92.1% → 83.7% = 1.10× | about 11% | 1.10× | about 11% |
| Executor slots idle | 92.7% → 79.6% = 1.16× | about 17% | 1.18× | about 18% |

Check: 28.8 s × 1.89 × 1.10 × 1.16 = 69.9 s, against 69.9 s measured.

**What changed with Extreme mode.**
- **Everything got faster by about 10-17%,** because the laptop's clock is about 7-17 points higher at every
  load level (E11: 94% vs 88% of base; E7: 135% vs 118-125%).
- **Python stopped drifting.** E7 was 70.8 s at the start and 70.5 s at the end (Balanced: 85.0 → 76.4 s).
  Step A's A-local (68.3 s) agrees. The Balanced-mode drift was the power mode letting the clock wander.
- **The cold-NFS penalty on a single reader shrank** (20.5% → 6.8%), and Spark's NFS run again matched its
  local run (70.9 vs 69.9 s). Storage stays ruled out.

**What did not change: the shape.**
- The clock still falls as cores are added: 134% (1 core) → 94% (8 cores), a 1.43× drop (Balanced: 1.37×).
- Spark's CPU per row still rises 1.89× from 2 to 8 cores (Balanced: 1.91×).
- The Spark-free control still slows 1.98× at 8 processes (Balanced: 1.93×): 8 busy cores still deliver only
  about 4 cores' worth of work.
- The decomposition is the same to within one point: about 72% per-row cost (hardware), 11% on-CPU share
  (VM CPU saturation), 17% Spark's fixed overhead.
- Spark at 8 cores still only ties single-core Python (69.9 s vs 70.5-70.8 s).

**Conclusion.** The "about 80% hardware, about 20% Spark overhead" result does not depend on the laptop's power
setting. A higher power limit raises the clock but does not remove the drop under all-core load, and does not
change how 8 busy vCPUs share 8 physical cores. The hardware explanation holds in both modes.

**Caveat, updated.** At the Extreme 2-core per-row cost (7.10 µs), E11 would take about 37 s, roughly 1.9×
faster than Python. This is still an extrapolation, not a measurement.

## Step C repeated on `session_analytics` (2026-12-10), `extreme/stepC_contention_session/`

**Why.** The report keeps `session_analytics` as Experiment 2, but the control test above used
`log_analytics`. This repeats it on Experiment 2's own workload.

**Method.** Same as Step C, run with:

```
TAG=extreme SUFFIX=_session SEQ=sequential_session_analytics.py LOCAL_OUT=1 bash probe/run4_contention.sh
```

- **Workload:** K copies of `sequential_session_analytics.py` at 1x, 1 warm-up + 3 measured runs each.
- **Output:** each copy's 7 output tables were written to the worker's `/tmp`.
- **Monitoring:** HWiNFO was logging (`hwinfo.csv` is the slice for this test).
- **Result:** 45 measured runs, all ok, 3,461,544 records each.

| K programs | Time per run (s) | Slowdown vs K=1 | Total throughput | Laptop clock (% of base) | Laptop clock (HWiNFO) | CPU temp (mean) | Package power |
|---|---|---|---|---|---|---|---|
| 1 | 15.69 | 1.00× | 1.00 | 123.8% | 3.06 GHz | 94.0 °C | 19.4 W |
| 2 | 17.50 | 1.12× | 1.79 | 116.3% | 2.73 GHz | 93.8 °C | 18.9 W |
| 4 | 21.33 | 1.36× | 2.94 | 103.0% | 2.34 GHz | 94.7 °C | 20.1 W |
| 8 | 31.15 | **1.98×** | **4.03** | **88.6%** | **2.04 GHz** | 94.0 °C | 22.2 W |

**Result: the same as on `log_analytics`, to two decimal places.**

| | 8-programs slowdown | Effective cores from 8 |
|---|---|---|
| `session_analytics` (this test) | 1.98× | 4.03 |
| `log_analytics` (Step C, Extreme) | 1.98× | 4.05 |
| Spark's CPU per row, 2 → 8 cores (Step B) | 1.89× | |

- The pre-set rule (Phase 9e plan) passes.
- The slowdown does not depend on the workload. It comes from the laptop:
  - the clock falls from 3.06 to 2.04 GHz as copies are added;
  - the CPU sits at about 94 °C throughout, drawing only 19-22 W.
- So the hardware explanation applies to Experiment 2 as well.
