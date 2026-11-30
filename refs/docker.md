# docker — current state

**Owns:** image build patterns, Docker Hub tag convention, published image names.
**Key files:** `../docker/spark/{Dockerfile,requirements.txt}`, `../Makefile` (build/push targets), `../.env.example` (`DOCKER_HUB_USER`).

## How it works now

**Phase 2 done for Spark.** `log-pyspark:v1` is published on Docker Hub as `indranx/log-pyspark:v1` and has been pulled in-cluster.

- `docker/spark/Dockerfile` — `FROM apache/spark:3.5.3-python3`; installs pinned `pyspark==3.5.3` + `pyarrow==17.0.0`; final `USER 185`.
- `docker/spark/requirements.txt` — the pinned deps.
- Builds run on `k3s-master` (Docker CE 29.10.1 installed alongside K3s's containerd — different sockets, no conflict). `k3sadmin` is in the `docker` group.
- `make build-spark` / `make push-spark` from `~/cst435/coding/` on master. Requires `DOCKER_HUB_USER` (set in `.env` on master, git-ignored).
- Docker Hub auth uses a Personal Access Token (Read & Write) created at hub.docker.com → Security. Google-SSO accounts can't use a Google password for CLI login.

Planned next images:
- `log-api:v1` (Phase 3+) — FastAPI, `python:3.11-slim`.
- `log-locust:v1` (Phase 7+) — Locust, `python:3.11-slim`.

## Contracts / invariants

- **No `:latest` tags.** Every image gets an explicit version (`v1`, `v2`, ...). Manifests reference the explicit tag.
- **`.env` is never copied into images.** Secrets come from Kubernetes Secrets at runtime.
- **The Spark image runs as non-root UID 185** (Apache Spark's default). File permissions on NFS must account for this.
- **Builds happen on master, not teammate laptops.** Master is where `docker login` holds the PAT.
- **Bumping Spark or PySpark requires bumping both** (`FROM` line + `requirements.txt`), per `tech-stack.md`.

## Known issues / watch items

- First `docker pull` on each worker node will download the full Spark base (~500 MB) + our layers. Expect ~5 min per node.
- If builds hit Docker Hub rate limits (100 pulls / 6h anonymous), authenticate before pulling.
- `pyarrow==17.0.0` isn't in `tech-stack.md` yet; add on the next tech-stack touch.
- The pushed image's `v1` digest is `sha256:6a254e189496c0800019644cb6f64a06f908eb5ff6a58d7b4e0970954c255e2a` (reference in manifests if deterministic pulls are needed).
