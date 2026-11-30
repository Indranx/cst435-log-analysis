# CST435 Assignment 2 — Distributed Web Server Log Analysis

Distributed log analysis of the NASA HTTP 1995 dataset using Docker, Kubernetes (K3s), and Apache Spark.

## What this project does

A FastAPI service accepts log-analysis requests and submits them as Spark jobs to a Kubernetes cluster. Spark executor pods process partitions of the NASA HTTP log dataset in parallel and write results to a shared NFS volume. Kubernetes HPA scales API replicas under load; Spark Dynamic Allocation scales executor pods based on pending tasks.

## Architecture (one-line)

Docker Hub → K3s cluster (3 nodes) → FastAPI pod submits `spark-submit` → Spark driver pod + executor pods read NFS → results back on NFS.

Full architecture, decisions, and specs in `../report/anchors/architecture.md`.

## How to run

**Status (end of Phase 5):** the 3-VM K3s cluster, NFS storage, the API and all five analyses are built and verified. Cluster bootstrap is in `infra/vm/README.md`; images are built on the master VM (see `refs/docker.md`); HPA, Locust and the benchmark harness are not built yet (Phases 7-9).

Using the running service (API at `http://192.168.50.10:30080`, reachable from the host on the VM network):

```bash
# Submit a job. analysis: status_codes | popular_urls | traffic_over_time | http_methods | data_transfer
#                         (sparkpi is a smoke-test placeholder). dataset_size: 1x | 2x | 4x | 8x
curl -s -X POST http://192.168.50.10:30080/jobs \
  -H "content-type: application/json" \
  -d '{"analysis":"popular_urls","dataset_size":"1x"}'          # -> {"job_id":"log-analysis-<10 hex>"}

# Poll until phase is Succeeded (Submitted -> Pending -> Running -> Succeeded)
curl -s http://192.168.50.10:30080/jobs/<job_id>

# Read the result: rows as JSON, or a computed summary
curl -s  http://192.168.50.10:30080/results/<job_id>
curl -s "http://192.168.50.10:30080/results/<job_id>?format=summary"
```

Results are Parquet files at `/shared/results/<analysis>/<job_id>/` on the shared NFS volume. `GET /results` answers 409 while a job is still running and 404 for an unknown id.

Planned (not yet implemented): `make bench` for the E1-E6 benchmark suite, plus the HPA and Locust load-test targets. See `Makefile` for the build/push/deploy targets that exist today.

## Repo layout

```
coding/
├── tech-stack.md                                        ← locked versions
├── refs/                                                ← per-domain "how it works now"
├── docker/                                              ← one Dockerfile per image (spark, api, locust)
├── app/                                                 ← Python source: spark/, api/, locust/
├── manifests/                                           ← Kubernetes YAML
├── infra/vm/                                            ← 3-VM K3s bootstrap (P1's host)
├── infra/k3d/                                           ← k3d bootstrap (team laptops)
├── benchmarks/harness/                                  ← E1-E6 runner scripts
├── benchmarks/results/                                  ← raw benchmark output (gitignored)
└── data/                                                ← dataset download + replication (gitignored)
```

## For teammates (P2 / P3 / P4)

Do not read this folder directly. P1 will hand you:
- A **briefing** (`../report/briefings/pN-briefing.md` once produced) — what your component does and the key points to explain.
- An **operator guide** (`../report/operator-guides/pN-operator-guide.md`) — step-by-step install and demo commands for your laptop.

## License and credits

Academic project for CST435, USM, Semester 1 2026/2027. Dataset: NASA HTTP logs via the Internet Traffic Archive (Lawrence Berkeley National Laboratory).
