# Run 3 (re-run): `session_analytics`, E7/E8/E11/E12, 8x, Extreme power mode (2026-12-10)

This is the Run 3 result kept for the report. It replaces the first Run 3 (2026-12-08, now in
`../archive/run3_session_analytics/`), which ran with the laptop in its Balanced power mode.

**What changed from the first run:** only the laptop's power mode, plus monitoring. The code, the dataset,
the cluster and the method are the same.
- MSI Center set to **Extreme Performance**; Windows power plan recorded in `monitoring/host_config.txt`.
- HWiNFO logged the laptop's CPU every 2 s for the whole run.
- `vmstat` logged every VM every 1 s.

**Workload:** parse each log line, build typed columns (timestamp, day of week, hour, file type, status
class), group each host's requests into sessions (new session after 30 idle minutes), write 7 small
result tables. The full description and the correctness gate are in the archived first-run README.

**Method:** 5 measured runs after 1 discarded warm-up, per experiment. Spark reads the dataset over NFS.
0 failed runs out of 24.

**Code:** driver `../../probe/rerun_r1_r3.sh`; summary `../../probe/summarize_rerun.py`; charts
`../../probe/plot_rerun.py`.

## Results at 8x (27.7 M log lines, n = 5)

| Experiment | Mean (s) | SD (s) | Spark's speed vs Python | First run (Balanced) | Change |
|---|---|---|---|---|---|
| E7 sequential Python (1 core) | **117.2** | 2.4 | 1.00 | 112.7 | +4% |
| E8 Spark local (4 cores) | 173.4 | 1.2 | 0.68 | 189.6 | -9% |
| E11 K3s, 4 executors | 152.2 | 1.5 | 0.77 | 167.8 | -9% |
| E12 K3s, 4 executors + Dynamic Allocation | 151.3 | 1.7 | 0.77 | 165.6 | -9% |

"Speed vs Python" = Python's time ÷ this experiment's time. Below 1.00 means slower than Python.

**Verdict:** Python is still the fastest. Spark improved by about 9% in Extreme mode and Python did not,
so the gap narrowed from 0.68× to 0.77×, but Spark does not catch up. Dynamic Allocation (E12) made no
measurable difference compared with a fixed 4 executors (E11); the 0.9 s gap is smaller than one SD.

![Benchmark times](monitoring/fig_times.png)

## What the hardware was doing (monitoring)

Each measured run's time window is matched against the monitoring logs. Warm-ups are left out.

| Exp | Laptop clock (GHz) | Package power (W) | Max temp (°C) | Power-limit hit | Cores thermal-throttling | VM CPU busy (master / w1 / w2) | Run queue, busiest VM |
|---|---|---|---|---|---|---|---|
| E7 | 3.04 | 19 | 100 | 0% | 58% | 19 / 0 / 1 % | 1.2 |
| E8 | 2.66 | 19 | 100 | 0% | 33% | 91 / 0 / 1 % | 4.5 |
| E11 | 2.19 | 22 | 99 | 0% | 19% | 12 / 86 / 76 % | 4.4 |
| E12 | 2.23 | 22 | 98 | 0% | 21% | 12 / 81 / 81 % | 4.3 |

How to read it:
- **Laptop clock** is the average speed of the laptop's real CPU cores. The i7-11800H's base clock is
  2.3 GHz. When both workers are busy (E11/E12), the clock falls *below* base, to about 2.2 GHz. Python
  (one busy core) runs at about 3.0 GHz. So every Spark core runs about 25-30% slower than Python's core.
- **Package power** stays around 19-22 W, far below the 200 W limit set in the BIOS. No power limit was
  ever hit.
- **Temperature** sat at 90 °C or above in 99% of all samples (average 94 °C) and touched the 100 °C
  maximum (TjMax). Cores reported thermal throttling 20-60% of the time.
- **VM CPU busy** shows the work landing where it should: E8 fills the master (Spark local runs there),
  E11/E12 fill both workers.
- **Run queue** of about 4.4 on a 4-vCPU VM means the VMs always had more work than CPUs.
- **iowait was 0%** and **no swapping** happened, so disk and memory were not the bottleneck.

**What this means:** the laptop is limited by heat, not by power. It reaches about 94 °C while drawing
only about 20 W, so it lowers its clock to stay under 100 °C. The more cores Spark uses, the lower the
clock, which cancels much of the gain from running in parallel. This is the measured cause behind
Run 4's finding that about 80% of the scaling loss is hardware. For comparison, this CPU is rated at
45 W, so reaching 94 °C at 20 W points to weak cooling (dust, old thermal paste or blocked vents).

![Laptop CPU during the run](monitoring/fig_hardware_timeline.png)

The timeline shows the clock (top), package temperature (middle) and package power (bottom). Shaded and
unshaded bands mark the four experiments in order. During E11/E12 the clock repeatedly drops to about
2 GHz while each Spark job runs, and jumps back above 4 GHz in the short gaps between jobs.

## Files

| Path | What it is |
|---|---|
| `E7.csv`, `E8.csv`, `E11.csv`, `E12.csv` | One row per run (warm-up included, marked `warmup`) |
| `metrics/` | `kubectl top` CPU traces, one per cluster run (E11/E12), about 5 s samples |
| `logs/console.log` | Full console output of the run |
| `monitoring/timeline.csv` | Start/end of each experiment, laptop local time and UTC |
| `monitoring/host_config.txt` | Laptop power plan, charger status, and the VM-vs-laptop clock check (all within 0.5 s) |
| `monitoring/vmstat/<exp>/<node>.txt` | `vmstat -t -w 1` from each VM, UTC timestamps |
| `monitoring/hwinfo.csv` | The part of the HWiNFO log that covers this run (laptop local time) |
| `monitoring/summary.csv` | The joined table above, all columns |
| `monitoring/fig_times.png`, `monitoring/fig_hardware_timeline.png` | The two charts |

**Caveat on the flags:** HWiNFO's package-level "thermal throttling" flag reads Yes in every sample,
even at idle, so it is not used. The per-core flags are used instead (share of cores flagged).

To rebuild the summary and charts from the raw files:

```
python probe/summarize_rerun.py results/run3_session_analytics_extreme
python probe/plot_rerun.py results/run3_session_analytics_extreme
```
