# CST435 Assignment 2 — Distributed Web Server Log Analysis

Docker + Kubernetes (K3s) + Apache Spark, analysing the NASA HTTP logs from 1995.
Everything here is built and the benchmarks are finished (last runs: 10 Dec 2026).

**Teammates: start with "1. The results" below.** Your brief (what to write and say) comes from P1
separately. You never need to run anything from this folder on your own laptop: demos run on P1's
cluster over Tailscale (section 4).

---

## 1. The results (what the report uses)

Open **`benchmarks/results/report/`**. One CSV per report table, nothing else:

| File | Report table | What it holds |
|---|---|---|
| `exp1_times.csv` | Table 7.1 | Experiment 1 (`popular_urls`, basic splitting and counting): E1-E6 at 1x-32x. Mean time, standard deviation, speed vs Python |
| `exp2_times.csv` | Table 7.2 | Experiment 2 (`session_analytics`, analytical work): E7, E8, E11, E12 at 8x |
| `exp3_contention.csv` | Table 8.1 | Experiment 3 (hardware test): 1, 2, 4, 8 plain Python programs at once. Time, slowdown, laptop clock, temperature, power |
| `hardware_summary.csv` | Appendix | What the laptop and VMs were doing during each benchmark (clock, temperature, power, throttling, VM CPU busy) |
| `hwinfo_excerpt.csv` | Appendix / SS13 | HWiNFO sensor readings about every 10 s through one 4-executor Spark run |

Column meanings and how the files are built: `benchmarks/results/report/README.md`.
Open them in Excel or Google Sheets.

**Charts** (ready to use):
- `benchmarks/results/run1_popular_urls_extreme/monitoring/fig_times.png`: Experiment 1, time vs data size
- `benchmarks/results/run3_session_analytics_extreme/monitoring/fig_times.png`: Experiment 2 times
- `.../monitoring/fig_hardware_timeline.png` (in both folders): laptop clock, temperature and power over the whole run

**The full story with all numbers:** `docs/phase9-benchmark-results.md`, and the README inside each
results folder (`benchmarks/results/README.md` lists them all).

### Experiment names vs folder names

| In the report | Folder | Workload |
|---|---|---|
| Experiment 1 | `benchmarks/results/run1_popular_urls_extreme/` | `popular_urls`: split each line, count URLs, top 100 |
| Experiment 2 | `benchmarks/results/run3_session_analytics_extreme/` | `session_analytics`: timestamps, derived columns, 30-minute sessions, 7 tables |
| Experiment 3 | `benchmarks/results/run4_monitoring/` (`extreme/` is the final version) | hardware monitoring + the 8-programs test |
| (not reported) | `benchmarks/results/run2_log_analytics/` | an earlier middle-weight workload |
| (old copies) | `benchmarks/results/archive/` | first runs of Experiments 1 and 2, before the power mode was fixed |

## 2. How the results were recorded

Every benchmark run was logged to a CSV file, not just printed on screen. Each run adds one row the
moment it finishes: experiment, data size, run number, time, status (warmup / ok / failed), number of
log lines processed, timestamp, and for Spark the job ID and how many executors it used. The laptop's
sensors (HWiNFO) and each VM's load (vmstat) were logged every 1-2 seconds with timestamps.

Why: 240 runs took about 5.5 hours, so nobody had to watch them; results survive a closed window or a
dropped SSH connection (re-running skips runs already recorded); the tables and charts are computed
from the files, so nothing is copied by hand; and the line count in each row proves every run read the
whole dataset.

The raw logs are kept as they were recorded:

| Raw file | Where |
|---|---|
| One CSV per experiment (`E1.csv` ... `E12.csv`), one row per run | each `run*/` folder |
| HWiNFO log | `run*/monitoring/hwinfo.csv` |
| VM load (vmstat), per experiment and VM | `run*/monitoring/vmstat/` |
| Run timeline in laptop time | `run*/monitoring/timeline.csv` |
| Laptop power settings at the start | `run*/monitoring/host_config.txt` |
| Spark pod CPU/memory every few seconds | `run*/metrics/` |

`benchmarks/results/report/` is a clean copy made from these by `benchmarks/probe/build_report_tables.py`.
The raw files are never edited.

## 3. Folder map

```
coding/
├── README.md                  <- this file
├── app/
│   ├── spark/                 the PySpark application (5 analyses in jobs/, regex parser in dependencies/parser.py)
│   ├── api/                   the FastAPI service (POST /jobs, GET /jobs/{id}, GET /results/{id})
│   ├── locust/                load test used for the HPA demo
│   └── demos/                 demo scripts: da_demo.sh, locust_hpa_demo.sh, watch_executors.sh
├── docker/                    one Dockerfile per image (spark, api, locust)
├── manifests/                 Kubernetes YAML (API, HPA, Locust, NFS volume, RBAC, cleanup job)
├── infra/vm/                  how the 3 VMs, K3s and NFS were installed
├── data/replicate.sh          builds the 2x-32x copies of the dataset
├── benchmarks/
│   ├── sequential/            plain Python versions (E1, E7)
│   ├── spark_job/             Spark versions of the benchmark workloads (string splitting, not regex)
│   ├── spark_local/           Spark on one machine (E2, E8)
│   ├── harness/               run_experiment.py (runs + logs every experiment), topology.sh (cluster shape)
│   ├── probe/                 hardware monitoring, summaries, charts, build_report_tables.py
│   └── results/               all results (section 1)
├── docs/phase9-benchmark-results.md   all benchmark findings in one place
└── refs/, tech-stack.md      technical notes per area, and the locked versions
```

Experiment codes:

| Code | Setup |
|---|---|
| E1 / E7 | Python, 1 core |
| E2 / E8 | Spark local: Spark on one VM, 4 cores |
| E3 | Cluster, 1 executor |
| E4 | Cluster, 2 executors |
| E5 / E11 | Cluster, 4 executors (fixed) |
| E6 / E12 | Cluster, 4 executors with Dynamic Allocation |

E1-E6 are Experiment 1; E7, E8, E11, E12 are Experiment 2.

## 4. Using the cluster (for rehearsal and recording)

The cluster runs on P1's laptop. You reach it over Tailscale:

1. Install Tailscale and join with the invite from P1. Tick "Use Tailscale subnets".
2. `ssh k3sadmin@192.168.231.133` (password from P1, privately).
3. `kubectl get nodes` should list `k3s-master`, `k3s-worker-1`, `k3s-worker-2`, all Ready.
4. **Tell P1 before you run anything.** One person at a time.

Your exact demo commands are in your brief. The API answers on `http://192.168.50.10:30080` from inside
the master:

```bash
curl -s -X POST http://192.168.50.10:30080/jobs -H 'content-type: application/json' \
  -d '{"analysis":"popular_urls","dataset_size":"1x"}'        # returns a job_id
curl -s http://192.168.50.10:30080/jobs/<job_id>              # Submitted -> Running -> Succeeded
curl -s "http://192.168.50.10:30080/results/<job_id>?format=summary"
```

Analyses: `status_codes`, `popular_urls`, `traffic_over_time`, `http_methods`, `data_transfer`.
Sizes through the API: `1x`, `2x`, `4x`, `8x` (the 16x and 32x copies were used only by the benchmark harness).

## 5. Not in this folder

- **The dataset** (NASA HTTP logs, 356 MB for 1x). Download: https://ita.ee.lbl.gov/html/contrib/NASA-HTTP.html.
  The 2x-32x copies live only on the cluster.
- **VM passwords and the K3s join key.** Ask P1.

## Credits

Academic project for CST435, Universiti Sains Malaysia, Semester 1 2026/2027.
Dataset: NASA-HTTP logs, the Internet Traffic Archive (Lawrence Berkeley National Laboratory).
