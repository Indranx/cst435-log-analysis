# fastapi — current state

**Owns:** FastAPI service endpoints, `spark-submit` subprocess wrapper, Kubernetes RBAC for job submission, HPA target.
**Key files:** `../app/api/{main.py,spark_submit.py,k8s.py,pod-templates/driver-template.yaml}`, `../docker/api/{Dockerfile,requirements.txt}`, `../manifests/api-{deployment,service,nodeport}.yaml`, `../manifests/spark-rbac.yaml`.

## How it works now

**Phase 3-5 done and verified end-to-end.** Image `indranx/log-api:v6`, deployed as `log-analysis-api` in the `log-analysis` namespace.

- `POST /jobs {analysis, dataset_size}` — builds a job id (`log-analysis-<hex10>`), fires `spark-submit` as a non-blocking async subprocess (`spark_submit.py`), returns `{job_id}` with `202 Accepted` immediately. **Validates first:** `analysis` must be in `SUPPORTED_ANALYSES` (`sparkpi` + the 5 in `PYSPARK_ANALYSES`) and `dataset_size` in `1x|2x|4x|8x`, else `400` listing the allowed values. `sparkpi` runs the Phase 3 SparkPi placeholder (kept as a smoke-test path); the others run `local:///opt/spark/app/jobs/<analysis>.py` from `log-pyspark:v4` against `file:///shared/datasets/<size>.log`, output `file:///shared/results`. `analysis`/`dataset_size` are also recorded as driver pod labels (`/results` reads the `analysis` label to find the Parquet dir). Adding an analysis = add it to `PYSPARK_ANALYSES` in `spark_submit.py` (and `results.py`, see pyspark.md).
- `GET /jobs/{job_id}` — polls the Kubernetes API (`k8s.py`, in-cluster client via `api-sa`'s token) for the driver pod's phase + node + failure reason. A pod that doesn't exist yet (spark-submit hasn't created it) maps to `{"phase":"Submitted"}`, not a bare 404 — see Contracts below.
- `GET /healthz` — liveness/readiness probe target. Returns `{"status":"ok"}`.
- `GET /results/{job_id}` — **implemented (Phase 5, `app/api/results.py`).** Plain `def` (runs in FastAPI's threadpool; blocking Parquet I/O). Resolution: validate id (`^log-analysis-[0-9a-f]{10}$`, else 404 — the id is joined into a path) → driver pod's `analysis` label via `k8s.get_driver_pod_info`; if the pod is gone, scan `/mnt/results/<analysis>/<job_id>/` → require `_SUCCESS` → read Parquet with pyarrow. Default returns `{job_id, analysis, row_count, truncated, rows}` (cap `MAX_ROWS`=5000). `?format=summary` returns `{job_id, analysis, row_count, summary}` where the summary is computed per request from all rows (`SUMMARIZERS`). Errors: unknown/malformed id → 404; pod not `Succeeded` or `_SUCCESS` missing → 409; `sparkpi` job → 400; bad `format` → 400; unknown analysis label → 500.

## Contracts / invariants

- **API pods are stateless.** No in-memory job registry; the driver pod itself (found by the name we control via `spark.kubernetes.driver.pod.name`) is the job record.
- **CPU `requests` are set on the API container** (`api-deployment.yaml`: 200m request / 500m limit). Required for Phase 7's HPA to compute utilization.
- **The API ServiceAccount (`api-sa`) has the shared `log-analysis-spark-ops` Role** — create/get/list/watch/delete on pods, configmaps, services; read on PVCs. Nothing more. Tightening to per-SA permissions is a Phase-8 cleanup (unchanged from Phase 2).
- **`GET /jobs/{id}` never bare-404s for "not yet created."** Pod-not-found maps to `{"phase":"Submitted"}` — spark-submit can take 10-20s to create the driver pod, and that is a normal, visible lifecycle stage, not an error. A true 404 would only mean the `job_id` was never a real submission.
- **`spark-submit` runs via `asyncio.create_subprocess_exec`**, never `subprocess.run` — a slow submit handshake (JVM bootstrap, ~10-20s) must not block the event loop / serialize other API requests. The subprocess is drained by a background `asyncio.create_task`, not awaited inline, because cluster-mode `spark-submit`'s own client process exits once the driver pod is accepted — it does NOT stay alive for the job's duration.
- **`spark_submit.py` is baked into the API image** — any change to it needs a `log-api` rebuild/bump (Phase 4: v3→v4), unlike the Spark job code which lives in `log-pyspark`.
- **Driver AND executors mount both PVCs** via `spark.kubernetes.{driver,executor}.volumes.persistentVolumeClaim.{datasets,results}.*` (`_volume_confs()`): `datasets-pvc` → `/shared/datasets` read-only, `results-pvc` → `/shared/results` read-write. Executors read the data, so mounting only the driver silently breaks real jobs.
- **Spark image is `indranx/log-pyspark:v4`** (`SPARK_IMAGE` constant) for driver + executors; the API's own image is the `spark-submit` client plus the `/results` reader (pyarrow).
- **The API reads results from `/mnt/results`** (its own PVC mount path; Spark pods use `/shared/results`). Override with env `RESULTS_ROOT` for local tests.
- **`spark-submit` is called by absolute path** (`/opt/spark/bin/spark-submit`), never the bare command name — `/opt/spark/bin` is not on `PATH` in the `apache/spark:3.5.3-python3` base image, and `asyncio.create_subprocess_exec` does no shell-style PATH lookup.
- **`/results/{job_id}?format=summary` does real aggregation work** (implemented Phase 5) — counts, shares, peaks over the Parquet rows on every request. This is the intended HPA/Locust load path (Phase 7/8); a CPU-burner would scale under HPA but wouldn't represent production load. Cost is small for tiny results, so expect to need many concurrent requests to push CPU past 60%.

## Driver scheduling onto the tainted master — the real mechanism

`specs.md`'s original "driver toleration" `--conf` flags (`spark.kubernetes.driver.tolerations[0].key=...` etc.) **do not exist as real Spark configuration** — confirmed by decompiling `spark-kubernetes_2.12-3.5.3.jar` and finding zero "toleration" references in any class. Vanilla Spark-on-Kubernetes (no Spark Operator) has no `--conf`-based way to set pod tolerations at all; those flags were silently ignored.

Correct mechanism, now in `spark_submit.py`:
- **Toleration** comes from a pod template file baked into the image at `app/api/pod-templates/driver-template.yaml`, referenced via `--conf spark.kubernetes.driver.podTemplateFile=/opt/api/app/api/pod-templates/driver-template.yaml`. This is the only mechanism vanilla Spark actually supports for this.
- **Placement** comes from `--conf spark.kubernetes.driver.node.selector.node-role.kubernetes.io/control-plane=true` — this one IS a real, natively-supported Spark config. On its own (without the toleration) the driver sits `Pending` forever (`didn't match node affinity/selector` + `untolerated taint`, simultaneously, since the taint is never actually tolerated).
- Both are required together. Toleration alone (no selector) lets the scheduler put the driver anywhere including untainted workers — it's a permission, not a preference.

## Known issues / watch items

- `report/anchors/specs.md`'s "Spark runtime configuration" table already has the correct driver-scheduling mechanism (fixed at Phase 3 close); `report/anchors/decisions.md` got the matching decision entry it was missing at Phase 6 close. This note is now historical context, not an open item.
- Driver pod creation can take 10-20s. The client is expected to poll; see the "never bare-404s" contract above.
- **Completed driver pods are now auto-deleted** (Phase 6) by `manifests/driver-cleanup-cronjob.yaml` — a CronJob, not Spark itself, since Spark creates bare pods with no pod-level TTL mechanism available. No more manual `kubectl delete pod` needed for routine cleanup.
- **New interaction (Phase 6, not fixed): `GET /jobs/{id}` can show `{"phase":"Submitted"}` for a job that already Succeeded**, if the Phase 6c cleanup CronJob reaps the driver pod in the gap between completion and the client's check. The pod-not-found fallback was designed for "not created yet" (Phase 3) and is ambiguous with "succeeded, then cleaned up" — both report identically. `GET /results` is unaffected (its fallback doesn't need the driver pod to still exist) and is the reliable way to confirm a job's outcome once enough time has passed for cleanup to have run. A real fix would need a secondary completion signal (e.g. a `_SUCCESS`-file check or a short-lived marker) — out of scope for Phase 6.
- `indranx/log-api:v1` and `:v2` remain pushed to Docker Hub but are superseded/buggy — do not reference them from any manifest. `v3`-`v5` are also superseded; `v6` is current.
- If the driver pod fails to schedule (e.g. no resource), `GET /jobs/{id}`'s `reason`/`message` fields surface the pod condition / container waiting reason — verified working via the `k8s.py` `get_driver_pod_detail` logic, not yet exercised by an actual scheduling failure in testing.
- **`http://192.168.50.10:30080` is only reachable from inside the cluster's VM network**, not directly from the Windows host (confirmed Phase 6). Any curl against the API from a host-side script/terminal must go over `ssh k3s-master` (or either worker).
