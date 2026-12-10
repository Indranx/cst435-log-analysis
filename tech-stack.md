# Tech stack — locked versions

Exact versions used. Changing any of these requires updating this file and the relevant `refs/<domain>.md`. For the "why we chose this technology at all" reasoning, see `../report/anchors/architecture.md`.

## Core

| Layer | Technology | Version |
|---|---|---|
| Container runtime (image build + push) | Docker Engine | latest stable (host install) |
| Image registry | Docker Hub | — |
| Kubernetes distribution | K3s | v1.30.x (pin at install: `INSTALL_K3S_VERSION=v1.30.6+k3s1`) |
| Container runtime (in-cluster) | containerd | shipped with K3s |
| Distributed processing | Apache Spark | 3.5.3 |
| Spark base image | `apache/spark:3.5.3-python3` | 3.5.3 |
| Python (teammate k3d/local tooling) | 3.11 | — |
| Python (inside `apache/spark:3.5.3-python3`-based images: `log-pyspark`, `log-api`) | **3.8.10** — shipped by the base image, not chosen by us. Confirmed Phase 3 (`docker run --entrypoint python3 ... --version`). Do not use PEP 604 `X \| None` unions or bare `list[str]`/`dict[str,...]` generics (3.9+/3.10+ syntax) in code that runs inside these images. | — |
| PySpark (pip, in Spark image) | pyspark | 3.5.3 (must match Spark) |
| Parquet I/O (pip, in Spark image) | pyarrow | 17.0.0 |
| Parquet reads in the API (pip, in `log-api` image; `/results` endpoint) | pyarrow | 17.0.0 (last line with Python 3.8 wheels we use; same pin as the Spark image) |
| REST API framework (pip, in `log-api` image) | FastAPI | 0.115.6 (with `uvicorn[standard]` 0.33.0, `pydantic` 2.10.4, `kubernetes` client 31.0.0) — pinned in `docker/api/requirements.txt` |
| API load testing | Locust | latest stable |
| Shared storage | NFS v4 | kernel-shipped |
| VM hypervisor (P1 only) | VMware Workstation | latest |
| VM guest OS | Ubuntu Server | 24.04 LTS |
| Local cluster for teammates | k3d (dropped 2026-12-01; Tailscale to P1's cluster instead) | — |
| Local container runtime for teammates | Docker Desktop | latest stable |

## PySpark configuration (locked values)

See `../report/anchors/specs.md` for the full table. Key invariants:
- `spark.dynamicAllocation.enabled=true`
- `spark.dynamicAllocation.shuffleTracking.enabled=true` (required on K8s without external shuffle service)
- `spark.dynamicAllocation.maxExecutors=4` (P1 cluster); `=2` (P4 laptop)
- `spark.sql.shuffle.partitions=16` (prevents Spark's default 200 from distorting measurements)

## Docker Hub image names

`<dockerhub-user>/log-pyspark:vN`, `<dockerhub-user>/log-api:vN`, `<dockerhub-user>/log-locust:vN`. Never `:latest`.

## What is NOT in the stack (and why)

- **Spark Operator** — adds a second control plane; native `spark-submit` is simpler. See `../report/anchors/decisions.md`.
- **Hadoop / HDFS** — Spark reads directly from NFS; HDFS on K8s is operationally heavy and adds no analytical benefit at 3 GB scale.
- **Helm / Kustomize** — single environment; raw YAML is enough.
- **CI / CD pipeline** — academic scope; manual `docker push` + `kubectl apply` is sufficient.
- **Prometheus / Grafana** — out of scope; `kubectl top` and Spark UI are enough for benchmark metrics.
- **Public cloud (AWS/GCP/Azure)** — private cloud via self-hosted K3s satisfies the brief.
