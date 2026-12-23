# Distributed Web Server Log Analysis

Counts and summarises NASA web server logs with Apache Spark on a three-node Kubernetes cluster, behind a REST API.

![Line chart of Experiment 1. Mean time against data size for plain Python, Spark on one machine and four cluster setups. Plain Python is the lowest line at every size, and Spark on one machine almost meets it at 32x.](benchmarks/results/run1_popular_urls_extreme/monitoring/fig_times.png)

## Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [The analyses](#the-analyses)
- [Tech stack](#tech-stack)
- [Project structure](#project-structure)
- [Setup](#setup)
- [Usage](#usage)
- [Autoscaling demos](#autoscaling-demos)
- [Benchmark results](#benchmark-results)
- [Design decisions](#design-decisions)
- [Troubleshooting](#troubleshooting)
- [Limitations](#limitations)
- [References](#references)

## Overview

A web server writes one line to its log for every request. The logs used here come from the NASA Kennedy Space Center server in July and August 1995 and hold 3,461,612 lines. One computer can still count those in a few seconds, but logs grow every day, and the usual answer is to split the work across several machines.

We built that setup and then measured whether it helps. A user sends a request to a small web API, the API starts a Spark job on the cluster, and Spark divides the log file between up to four worker processes. We ran the same work in plain Python on one core, in Spark on one machine, and in Spark on the cluster, with data from 1x (356 MiB) to 32x (110.8 million lines).

Plain Python was the fastest in both of our speed comparisons. Adding Spark workers did shorten the jobs, but all three nodes are virtual machines on one laptop, so they compete for the same eight cores. [Benchmark results](#benchmark-results) has the numbers and the test we used to find the cause.

This is the group project for Assignment 2 of CST435 Parallel and Cloud Computing at Universiti Sains Malaysia, Semester 1 2026/2027.

## Architecture

```mermaid
flowchart TB
    user["User or Locust"] -->|"HTTP, port 30080"| api

    subgraph workers["k3s-worker-1 and k3s-worker-2"]
        api["FastAPI service<br/>1 to 3 pods, scaled by the HPA"]
        exec["Spark executors<br/>1 to 4 pods, scaled by Dynamic Allocation"]
    end

    subgraph master["k3s-master"]
        driver["Spark driver<br/>one pod per job"]
        nfs[("NFS share<br/>datasets and results")]
    end

    api -->|"spark-submit"| driver
    driver -->|"tasks"| exec
    nfs -->|"log lines"| exec
    exec -->|"Parquet files"| nfs
    nfs -->|"finished results"| api
```

A job goes through these steps.

1. The user sends `POST /jobs` with an analysis name and a data size. The API answers at once with a job ID and runs `spark-submit` in the background.
2. Kubernetes starts a driver pod on the master. The driver is the Spark process that plans the job and hands out tasks.
3. The driver asks for executors, the worker processes that do the counting. It starts with one and can go up to four when tasks are waiting.
4. Each executor reads its part of the log file from the NFS share, a folder on the master that every node can open.
5. The result is written back to NFS as Parquet, a compact table format, under `/shared/results/<analysis>/<job_id>/`.
6. The user calls `GET /results/{job_id}`. The API reads the Parquet file and returns JSON.

The cluster has two autoscalers, and they never control the same pods. The Kubernetes Horizontal Pod Autoscaler (HPA) adds API pods when their CPU use goes over 60% of the 200 millicores each one requests. Spark Dynamic Allocation adds executors when tasks are waiting in the queue.

### The three virtual machines

All of them run Ubuntu Server 24.04 in VMware Workstation on one laptop with an Intel i7-11800H (8 cores) and 32 GB of RAM.

| Node | Cluster address | vCPU | RAM | Disk | Runs |
|---|---|---|---|---|---|
| `k3s-master` | 192.168.50.10 | 4 | 10 GB | 40 GB | Kubernetes control plane, NFS server, Spark driver |
| `k3s-worker-1` | 192.168.50.11 | 4 | 7 GB | 30 GB | API pods, Spark executors |
| `k3s-worker-2` | 192.168.50.12 | 4 | 7 GB | 30 GB | API pods, Spark executors |

## The analyses

The API can run five analyses. Each one is a small PySpark file in [app/spark/jobs/](app/spark/jobs/), and all five share the same log parser.

| Name | What it returns |
|---|---|
| `status_codes` | Number of requests per HTTP status code |
| `popular_urls` | The 100 most requested URLs |
| `traffic_over_time` | Number of requests per hour |
| `http_methods` | Number of requests per method, such as GET or POST |
| `data_transfer` | Requests, total bytes and average bytes per status code |

They all follow the MapReduce pattern. This is the core of [popular_urls.py](app/spark/jobs/popular_urls.py), with comments added here.

```python
df.filter(F.col("url") != "")                      # map: one row per request, keep the URL
  .groupBy("url").count()                          # shuffle and reduce: add up each URL
  .orderBy(F.col("count").desc(), F.col("url"))
  .limit(TOP_N)                                    # keep the top 100
```

The log also records who made each request. The shared parser never selects that column, so these five analyses do not see or store host names. The session benchmark in Experiment 2 does read it, because it groups requests by visitor.

## Tech stack

| Tool | Version | Used for | Why we chose it |
|---|---|---|---|
| K3s | v1.30.6+k3s1 | Kubernetes cluster | Installs as one small program, which suits three VMs on a laptop |
| Apache Spark (PySpark) | 3.5.3 | Log processing | Works from memory and can start its workers on Kubernetes directly, so we did not need Hadoop |
| FastAPI | 0.115.6 | REST API | Can start a slow `spark-submit` without blocking other requests |
| NFS | v4 | Shared datasets and results | Simple to run, and every pod sees the same files |
| Docker | 29.10.1 | Building the three images | Images are published on Docker Hub and pulled by the cluster |
| Locust | 2.46.1 | Load testing the API | Has a live web page and a control API that a script can call |
| Metrics Server | v0.7.2 | CPU readings for the HPA | The HPA cannot scale without it |

The Spark and API images use Python 3.8.10, which comes with the `apache/spark:3.5.3-python3` base image. All pinned versions are in [tech-stack.md](tech-stack.md).

## Project structure

```text
.
├── app/
│   ├── api/           # FastAPI service, spark-submit builder, result reader
│   ├── spark/         # five PySpark analyses and the shared log parser
│   ├── locust/        # load test for the API
│   └── demos/         # scripts for the two autoscaling demos
├── docker/            # one Dockerfile each for the Spark, API and Locust images
├── manifests/         # Kubernetes YAML files
├── infra/vm/          # K3s and NFS install scripts, and notes on the VMs
├── data/replicate.sh  # builds the 1x to 8x log files
├── benchmarks/
│   ├── sequential/    # plain Python versions (E1, E7)
│   ├── spark_local/   # Spark on one machine (E2, E8)
│   ├── spark_job/     # Spark benchmark jobs, used on one machine and on the cluster
│   ├── harness/       # runs the experiments and records every run
│   ├── probe/         # hardware monitoring, charts and report tables
│   └── results/       # results, with a README for each run
├── docs/              # setup runbook and benchmark notes
└── refs/              # technical notes for each part of the system
```

## Setup

These are the steps we used to build our cluster. We ran the install commands by hand and saved them as scripts afterwards, so the scripts have not been tested on new VMs.

### What you need

- Three Ubuntu Server 24.04 VMs with the CPU and RAM in the [table above](#the-three-virtual-machines)
- Two network cards on each VM, one for the internet and one on a private network with the fixed addresses in the same table
- The hostnames `k3s-master`, `k3s-worker-1` and `k3s-worker-2`
- A user with `sudo` on each VM, and `git` and `curl` installed

The addresses are written into the scripts and manifests. If yours are different, replace `192.168.50` in `infra/vm/`, `manifests/nfs-pv.yaml` and `app/demos/`.

### 1. Clone the repository on all three VMs

```bash
git clone https://github.com/Indranx/cst435-log-analysis.git
cd cst435-log-analysis
```

### 2. Install K3s

Check the name of the private network card on every VM with `ip -br a`. Ours was `ens34` on the master and worker 1, and `ens37` on worker 2. On the master, the name is set by `LAN_IF` inside the script.

On the master, install K3s and print the join token. Keep the token private, because anyone who has it can add a node to the cluster.

```bash
bash infra/vm/install-k3s-master.sh
sudo cat /var/lib/rancher/k3s/server/node-token
```

On worker 1:

```bash
K3S_TOKEN='<token from the master>' bash infra/vm/install-k3s-worker.sh 192.168.50.11 ens34
```

On worker 2:

```bash
K3S_TOKEN='<token from the master>' bash infra/vm/install-k3s-worker.sh 192.168.50.12 ens37
```

Back on the master, `kubectl get nodes` should list three nodes as `Ready`. Run every `kubectl` command from the master, because the workers do not have the admin config.

### 3. Set up the shared folders

On the master:

```bash
bash infra/vm/install-nfs-server.sh
bash manifests/install-metrics-server.sh
```

On each worker:

```bash
bash infra/vm/install-nfs-client.sh
```

### 4. Download the logs and build the larger copies

On the master:

```bash
curl -O ftp://ita.ee.lbl.gov/traces/NASA_access_log_Jul95.gz
curl -O ftp://ita.ee.lbl.gov/traces/NASA_access_log_Aug95.gz
gunzip NASA_access_log_Jul95.gz NASA_access_log_Aug95.gz
sudo mkdir -p /shared/datasets/original
sudo mv NASA_access_log_Jul95 NASA_access_log_Aug95 /shared/datasets/original/
sudo bash data/replicate.sh
```

The script joins the two months into `1x.log` and doubles it to make `2x.log`, `4x.log` and `8x.log`. It prints the line counts at the end, and `1x.log` should have 3,461,612 lines. The 16x and 32x files are only used by the benchmarks, and this script does not make them.

### 5. Deploy the application

On the master, from the repository folder:

```bash
kubectl apply -f manifests/namespace.yaml
kubectl apply -f manifests/nfs-pv.yaml
kubectl apply -f manifests/spark-rbac.yaml
kubectl apply -f manifests/api-deployment.yaml
kubectl apply -f manifests/api-service.yaml
kubectl apply -f manifests/api-nodeport.yaml
kubectl apply -f manifests/api-hpa.yaml
kubectl apply -f manifests/driver-cleanup-cronjob.yaml
```

The images are pulled from Docker Hub ([log-api](https://hub.docker.com/r/indranx/log-api), [log-pyspark](https://hub.docker.com/r/indranx/log-pyspark)), so you do not need to build anything.

### 6. Check that it works

```bash
kubectl -n log-analysis get pods,pvc,hpa
curl http://192.168.50.10:30080/healthz
```

Both volume claims should be `Bound`, the API pod should be `Running`, and the second command should print `{"status":"ok"}`.

### Settings you may want to change

| Setting | File | Current value |
|---|---|---|
| Executor count and size | `app/api/spark_submit.py` | 1 to 4 executors, 2 cores and 1500 MB each |
| Spark image | `app/api/spark_submit.py` | `indranx/log-pyspark:v4` |
| API image, CPU and memory | `manifests/api-deployment.yaml` | `indranx/log-api:v6`, 200m CPU requested, 500m limit |
| API pod count and CPU target | `manifests/api-hpa.yaml` | 1 to 3 pods, 60% |
| NFS server address | `manifests/nfs-pv.yaml` | 192.168.50.10 |

`spark_submit.py` is copied into the API image. If you change it, build and push your own image, then put its name in `api-deployment.yaml`.

```bash
docker build -t <your-dockerhub-name>/log-api:v1 -f docker/api/Dockerfile .
docker push <your-dockerhub-name>/log-api:v1
```

## Usage

The API only answers inside the VM network, so run these on the master.

Start a job:

```bash
curl -s -X POST http://192.168.50.10:30080/jobs \
  -H 'Content-Type: application/json' \
  -d '{"analysis":"status_codes","dataset_size":"1x"}'
```

The reply holds the job ID, for example `{"job_id":"log-analysis-15d2a692aa"}`. Use your own ID in the next two commands.

Check the job until `phase` is `Succeeded`. It shows `Submitted` until the driver pod exists, which can take 10 to 20 seconds.

```bash
curl -s http://192.168.50.10:30080/jobs/<job_id>
```

Read the result:

```bash
curl -s "http://192.168.50.10:30080/results/<job_id>?format=summary" | python3 -m json.tool
```

For `status_codes` on the 1x data, the `summary` part of the reply is:

```json
{
    "total_requests": 3461580,
    "distinct_status_codes": 8,
    "most_common_status": 200,
    "most_common_share": 0.8957,
    "by_class": {
        "2xx": 3100521,
        "3xx": 339843,
        "4xx": 21110,
        "5xx": 106
    },
    "error_rate": 0.0061
}
```

About 90% of the requests succeeded. The total is 32 less than the number of lines in the file because the parser skips lines it cannot read.

### API reference

| Request | What it does |
|---|---|
| `POST /jobs` | Starts a job. `analysis` is one of the [five names](#the-analyses), and `dataset_size` is `1x`, `2x`, `4x` or `8x`. |
| `GET /jobs/{job_id}` | Returns the job's phase, the node its driver runs on, and the reason if it is stuck or failed |
| `GET /results/{job_id}` | Returns the result rows as JSON, up to 5,000 rows |
| `GET /results/{job_id}?format=summary` | Returns totals and shares worked out from those rows |
| `GET /healthz` | Health check used by Kubernetes |

A wrong analysis name or data size returns 400 with the allowed values. Asking for a result before the job finishes returns 409, and asking for one with an unknown job ID returns 404.

## Autoscaling demos

### Spark executors

This script runs a small job and then `popular_urls` on 8x data, and records the number of executor pods every three seconds.

```bash
chmod +x app/demos/*.sh
./app/demos/da_demo.sh
```

In our recorded run, Spark went from 1 to 4 executors in about 13 seconds, kept 4 for about 77 seconds, and removed them all when the job ended.

### API pods

The load test repeatedly asks for the summary of one finished job, so the work falls on the API and not on Spark. Two values belong to our cluster and must be changed first.

1. In `app/locust/locustfile.py`, set `LOAD_TARGET_JOB_ID` to one of your finished `popular_urls` jobs. Build and push the image with `docker/locust/Dockerfile`.
2. In `manifests/locust-deployment.yaml`, set `image` to your image and `--host` to the address printed by this command.

```bash
kubectl -n log-analysis get svc log-analysis-api -o jsonpath='{.spec.clusterIP}'
```

Then deploy Locust and run the demo.

```bash
kubectl apply -f manifests/locust-deployment.yaml
kubectl apply -f manifests/locust-service.yaml
kubectl apply -f manifests/locust-nodeport.yaml
bash app/demos/locust_hpa_demo.sh
```

With 20 simulated users, our API went from 1 to 3 pods in about a minute. It went back to 1 pod between five and six minutes after the load stopped, because Kubernetes waits 300 seconds before it scales down.

## Benchmark results

We ran three experiments. Every time in Experiments 1 and 2 is the average of five runs, after one warm-up run that we did not count. We made these runs on 10 December 2026, 240 in total with the warm-ups, and none failed. The timer starts when Spark's executors are ready, so pod start-up is not included. "Speed" is Python's time divided by the setup's time, so a value below 1.00 means slower than plain Python.

### Experiment 1, counting URLs

Each program reads the file, takes the URL from every line, counts them, and keeps the top 100. Times are in seconds.

| Setup | 1x | 2x | 4x | 8x | 16x | 32x | Speed at 32x |
|---|---|---|---|---|---|---|---|
| E1 Plain Python, 1 core | 2.9 | 5.7 | 10.7 | 22.0 | 49.3 | 105.3 | 1.00 |
| E2 Spark on one VM, 4 cores | 7.8 | 11.6 | 16.5 | 27.6 | 53.1 | 107.4 | 0.98 |
| E3 Cluster, 1 executor | 12.9 | 17.1 | 27.7 | 47.3 | 91.4 | 178.8 | 0.59 |
| E4 Cluster, 2 executors | 11.6 | 15.6 | 22.3 | 34.5 | 72.1 | 137.9 | 0.76 |
| E5 Cluster, 4 executors | 12.2 | 14.2 | 20.8 | 30.7 | 60.4 | 119.6 | 0.88 |
| E6 Cluster, 4 executors with Dynamic Allocation | 12.3 | 14.2 | 20.2 | 30.5 | 59.3 | 118.2 | 0.89 |

Going from one executor to four made the cluster about 1.5 times faster at 8x and 32x. The gap to Python shrank as the data grew, but it never closed.

### Experiment 2, visitor sessions on 8x data

This is heavier work. It reads the timestamps, builds extra columns, and groups each visitor's requests into sessions, where a gap of more than 30 minutes starts a new one. We decided before running it that Spark had to be more than 10% faster than Python to pass.

| Setup | Time (s) | Standard deviation (s) | Speed |
|---|---|---|---|
| E7 Plain Python, 1 core | 117.2 | 2.4 | 1.00 |
| E8 Spark on one VM, 4 cores | 173.4 | 1.2 | 0.68 |
| E11 Cluster, 4 executors | 152.2 | 1.5 | 0.77 |
| E12 Cluster, 4 executors with Dynamic Allocation | 151.3 | 1.7 | 0.77 |

Spark did not pass, so we stopped at 8x. The one-executor and two-executor setups (E9 and E10) were never run on this workload.

### Experiment 3, is the laptop the limit?

We took Spark out completely and ran 1, 2, 4 and 8 copies of the plain Python session program at the same time. The copies share nothing except the hardware, so with eight full-speed cores each would take as long as one copy alone. Each copy ran three times after a warm-up.

| Copies | Time per copy (s) | Slowdown | Average clock (GHz) | Average CPU temperature (°C) |
|---|---|---|---|---|
| 1 | 15.69 | 1.00x | 3.06 | 94.0 |
| 2 | 17.50 | 1.12x | 2.73 | 93.8 |
| 4 | 21.33 | 1.36x | 2.34 | 94.7 |
| 8 | 31.15 | 1.98x | 2.04 | 94.0 |

With eight copies running, each one took almost twice as long. The CPU was already at about 94 °C, so the laptop lowered its clock speed as more cores became busy, and eight cores did the work of about four. The cluster has the same problem, because its three VMs share this one CPU.

These results do not show that Spark is slow in general. We did not test separate physical machines or data too large for one machine, and those are the cases Spark was built for.

### Result files

- [benchmarks/results/report/](benchmarks/results/report/) has the final tables as CSV files, with standard deviations and hardware readings.
- [Experiment 1](benchmarks/results/run1_popular_urls_extreme/README.md), [Experiment 2](benchmarks/results/run3_session_analytics_extreme/README.md) and [Experiment 3](benchmarks/results/run4_monitoring/README.md) each have a README with the method and charts. The folders are named after our run numbers, so Experiment 2 is in `run3` and Experiment 3 is in `run4`.
- [docs/phase9-benchmark-results.md](docs/phase9-benchmark-results.md) has a longer explanation. It was written for our first runs, before we fixed the laptop's power mode, so its times differ from the final ones above.

The raw log of each run is not in the repository. To repeat part of Experiment 1 on the cluster, copy the benchmark job to the shared folder and start the runs from the master.

```bash
sudo install -d -o 185 -g 185 /shared/results/_bench
sudo install -o 185 -g 185 -m 644 benchmarks/spark_job/bench_popular_urls.py /shared/results/_bench/
EXPS=E5 DATASETS=1x bash benchmarks/harness/run_all.sh
```

The script changes which nodes accept work while it runs and puts them back at the end. Each run adds one row to `benchmarks/results/E5.csv`.

## Design decisions

| Decision | What we did not use | Reason | What it costs |
|---|---|---|---|
| Separate autoscalers for the API and Spark | HPA on the executors as well | CPU use is a good signal for a web service, and waiting tasks are a better one for Spark. Two controllers on the same pods would work against each other. | Two sets of settings to understand |
| Call `spark-submit` from the API | Spark Operator | It is Spark's own way to run on Kubernetes and adds nothing else to install | The API image has to include Spark, so it is large |
| Use the driver pod as the job record | A database of jobs | API pods keep no state, so any of them can answer any request | The job status is lost when the pod is cleaned up, although the results stay |
| Separate permissions for the API, the driver and the cleanup job | One shared role | Each part can only do what it needs in the cluster | Spark needed several permissions that we only found by testing |
| NFS on the master | HDFS or object storage | One small service was enough, even for our largest file of about 12 GB | If the master stops, the data is unavailable |

## Troubleshooting

We ran into all of these while building the project.

| Problem | Cause | Fix |
|---|---|---|
| The Spark driver stays `Pending` | Spark 3.5.3 has no `--conf` setting for tolerations and ignores it without a warning, so the driver cannot enter the tainted master | Keep both the pod template in `app/api/pod-templates/` and the node selector in `spark_submit.py` |
| `POST /jobs` returns an ID but no driver pod appears | The API's service account is missing a permission | Apply `manifests/spark-rbac.yaml` again, then check the API pod with `kubectl -n log-analysis logs deploy/log-analysis-api` |
| A finished job shows `Submitted` | The cleanup job removes finished driver pods every five minutes, and the API cannot tell this from a pod that has not started | Call `GET /results/{job_id}`, which still works |
| The load test is slow and the API does not scale | Looking up the service name took about two seconds for most new connections | Use the service's cluster IP in `--host`, as described in [API pods](#api-pods) |
| Only one API pod is busy after scaling up | Kubernetes balances connections, not requests, and Locust kept its connections open | Keep the `Connection: close` header in `locustfile.py` |
| Locust has no pods after a benchmark | `topology.sh` turns Locust off so it does not affect the timing | `kubectl -n log-analysis scale deploy/log-locust --replicas=1` |
| `kubectl` says connection refused on `localhost:8080` | The command was run on a worker | Run it on the master |

## Limitations

- All three nodes share one laptop CPU. The benchmark says nothing certain about a cluster of separate machines.
- The 2x to 32x files are copies of the same two months, so their hourly traffic is not real growth over time.
- Plain Python and Spark on one VM read the file from the master's own disk, while the cluster reads it over NFS. In a separate test, Spark took about the same time with NFS (70.9 s) as with local copies (69.9 s).
- One worker has room for only two executors. When we shut a worker down in the middle of a job, the job still gave the right answer, but it finished with two executors and two more stayed `Pending`.
- The API has no login, so keep it on a private network.
- Old results are not deleted automatically from `/shared/results/`.
- There is no automated test suite. We checked the programs by comparing their outputs, and the Python and Spark versions of the session analysis gave identical files on 1x data.

## References

- NASA-HTTP logs, collected by Jim Dumoulin (Kennedy Space Center) and contributed by Martin Arlitt and Carey Williamson (University of Saskatchewan). [The Internet Traffic Archive](https://ita.ee.lbl.gov/html/contrib/NASA-HTTP.html). The archive allows free redistribution and asks that the logs are only used to study general traffic patterns.
- McSherry, F., Isard, M., & Murray, D. G. (2015). [Scalability! But at what COST?](https://www.usenix.org/conference/hotos15/workshop-program/presentation/mcsherry) *15th Workshop on Hot Topics in Operating Systems (HotOS XV)*. This paper also compares distributed systems with a single thread.
- [Running Spark on Kubernetes](https://spark.apache.org/docs/3.5.3/running-on-kubernetes.html), Apache Spark 3.5.3 documentation.
- [Horizontal Pod Autoscaling](https://kubernetes.io/docs/tasks/run-application/horizontal-pod-autoscale/), Kubernetes documentation.
