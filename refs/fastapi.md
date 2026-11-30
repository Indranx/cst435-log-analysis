# fastapi — current state

**Owns:** FastAPI service endpoints, `spark-submit` subprocess wrapper, Kubernetes RBAC for job submission, HPA target.
**Key files:** `../app/api/` (not yet created), `../docker/api/Dockerfile`, `../manifests/api-*.yaml`, `../manifests/spark-rbac.yaml`.

## How it works now

**Not yet implemented.** Scaffold only.

Planned shape:
- `POST /jobs` — accepts `{analysis, dataset_size}`, shells out to `spark-submit`, returns `{job_id}` where job_id is the driver pod name.
- `GET /jobs/{job_id}` — polls the Kubernetes API for the driver pod's phase (Running/Succeeded/Failed).
- `GET /results/{job_id}` — reads the Parquet result from NFS, returns a JSON summary.
- `GET /results/{job_id}?format=summary` — does the aggregation work that drives the HPA load (re-reads Parquet, computes top-N or percentile on demand). This is the endpoint Locust hits.

## Contracts / invariants

- **API pods are stateless.** No in-memory job registry; all state lives in Kubernetes labels on driver pods or in NFS files.
- **CPU `requests` must be set on the API container.** Without them, HPA cannot compute utilization.
- **The API ServiceAccount has `edit` role in the `log-analysis` namespace** and nothing more. Minimum needed to create Spark driver pods.
- **`/results/{job_id}?format=summary` must do real aggregation work.** A CPU-burner would scale under HPA but wouldn't represent production load.

## Known issues / watch items

- `spark-submit` as a subprocess can block; use `asyncio.create_subprocess_exec` to avoid serializing API requests.
- Driver pod creation can take 10-20 s. Return the job ID immediately; polling is the client's job.
- If the driver pod fails to schedule (e.g. no resource), the API should surface that as a visible job status, not a silent timeout.
