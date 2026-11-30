# CST435 Assignment 2 — Distributed Web Server Log Analysis

Distributed log analysis of the NASA HTTP 1995 dataset using Docker, Kubernetes (K3s), and Apache Spark.

## What this project does

A FastAPI service accepts log-analysis requests and submits them as Spark jobs to a Kubernetes cluster. Spark executor pods process partitions of the NASA HTTP log dataset in parallel and write results to a shared NFS volume. Kubernetes HPA scales API replicas under load; Spark Dynamic Allocation scales executor pods based on pending tasks.

## Architecture (one-line)

Docker Hub → K3s cluster (3 nodes) → FastAPI pod submits `spark-submit` → Spark driver pod + executor pods read NFS → results back on NFS.

Full architecture, decisions, and specs in `../report/anchors/architecture.md`.

## How to run

**Not populated yet.** Implementation begins 29 Nov 2026. This section will contain:
- Prerequisites (Docker, k3d or VMware, kubectl)
- `make bootstrap` — set up the cluster
- `make build && make push` — build and publish images
- `make deploy` — apply manifests
- `make submit ANALYSIS=status_codes SIZE=original` — run a Spark job
- `make bench` — run the full E1-E6 benchmark suite

See `Makefile` for the exact commands once populated.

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
