# kubernetes — current state

**Owns:** cluster manifests, HPA config, Spark Dynamic Allocation flags, NFS PV/PVC, RBAC.
**Key files:** `../manifests/*.yaml`, `../manifests/install-metrics-server.sh`, `../../report/anchors/specs.md` (HPA + Spark DA values).

## How it works now

**Phase 1 (cluster base) + Phase 2 (namespace, NFS PV/PVC, RBAC, Metrics Server pin) + Phase 3 (API deployment) + Phase 4 (RBAC verb, API v4) + Phase 5 (API v6, no manifest changes beyond the image tag) + Phase 6 (driver-pod cleanup CronJob) + Phase 7 (API HPA) done.**

Applied manifests in `log-analysis`:
- `namespace.yaml` — `log-analysis`
- `nfs-pv.yaml` — `datasets-pv` (20 Gi, RWX, server `192.168.50.10:/shared/datasets`) + `datasets-pvc`; `results-pv` (10 Gi, RWX, server `192.168.50.10:/shared/results`) + `results-pvc`. Both PVCs Bound.
- `spark-rbac.yaml` — ServiceAccounts `api-sa` + `spark-driver-sa` in `log-analysis`, sharing Role `log-analysis-spark-ops` (verbs on pods, services, configmaps, pods/log, pods/exec, pods/status; read + `deletecollection` on persistentvolumeclaims — the latter added Phase 4: Spark's driver issues a label-selected PVC collection delete at shutdown; without it every job logs a harmless ERROR) via RoleBindings `api-sa-spark-ops` + `spark-driver-sa-spark-ops`.
- `pvc-smoke-test.yaml` — short-lived busybox pod that mounts both PVCs as UID 185 to prove the mounts.

Metrics Server is applied by `../manifests/install-metrics-server.sh` at pinned version `v0.7.2`, patched with `--kubelet-insecure-tls`. `kubectl top nodes` returns values.

- `api-deployment.yaml` — FastAPI Deployment, 1 replica, `serviceAccountName: api-sa`, image `indranx/log-api:v6`, mounts `datasets-pvc` (ro) + `results-pvc` (rw), CPU requests 200m / limits 500m, `/healthz` readiness+liveness probes.
- `api-service.yaml` — ClusterIP `log-analysis-api` :80 → :8000, for in-cluster callers and the future HPA.
- `api-nodeport.yaml` — NodePort `log-analysis-api-nodeport`, fixed port 30080, for host-side `curl`/Locust access.
- `driver-cleanup-cronjob.yaml` (Phase 6) — ServiceAccount `driver-cleanup-sa` + its own narrow Role (`pods: list,delete` only in `log-analysis`, NOT the shared `log-analysis-spark-ops` Role) + RoleBinding + CronJob, every 5 min, image `alpine/k8s:1.30.6`. Deletes pods labeled `spark-role=driver` (Spark sets this natively) with `status.phase` in `{Succeeded,Failed}`. Spark creates bare driver pods, not Jobs, so Kubernetes' pod-level `ttlSecondsAfterFinished` doesn't apply — this CronJob is the only thing preventing unbounded driver-pod accumulation. Verified: reaped 8 pre-existing pods on first trigger, then kept the cluster at 0 driver pods across a 22-submission test loop.
- `api-hpa.yaml` (Phase 7) — `autoscaling/v2` HorizontalPodAutoscaler on `Deployment/log-analysis-api`, min 1 / max 3 replicas, CPU `averageUtilization: 60`. No `behavior:` override, so both scale-up and scale-down use Kubernetes' stock defaults (scale-down stabilization = 300s). Verified end-to-end: under load from `api-load-job.yaml`, CPU crossed 60% within ~25s and replicas reached 3 within ~45s; after the load stopped, replicas held at 3 for ~5 more minutes (matching the 300s default) before returning to 1.
- `api-load-job.yaml` (Phase 7, demo-only, not part of the deployed service) — in-cluster `busybox:1.36` load generator for the HPA demo, applied/deleted by hand or via `app/demos/hpa_demo.sh`. Hits `GET /results/<job>?format=summary` (a real Parquet read in the API pod) against the existing Phase 6 result `log-analysis-f7cb0a8a1b`, so load lands on the API, not Spark. **Must resolve the API Service's name once via `nslookup` and reuse that IP** — busybox 1.36's `wget` takes ~1.5s per request when it resolves the hostname itself on every call (confirmed by measurement: 30 by-name requests = 45s, 30 by-IP = <1s), which silently capped two earlier dry runs' throughput well below the scale-up threshold regardless of parallelism or CPU limits given to the loader pods.

## Contracts / invariants

- **HPA targets the API Deployment only.** Spark executors are governed by Spark DA, never by HPA. Utilization is measured against the container's CPU **request** (200m in `api-deployment.yaml`), not its limit — so the 60% target is a trigger at ~120m average per pod, and the request must stay set or the HPA can't compute utilization at all (noted in `api-deployment.yaml`'s own header comment since before Phase 7).
- **A load generator that forks a new process per HTTP request (e.g. busybox `wget`) must not let that process resolve a Service's DNS name itself.** Resolve once, reuse the IP. See `api-load-job.yaml` above — this cost two full dry-run cycles before being found by direct measurement.
- **Spark DA requires `shuffleTracking.enabled=true`** (we don't run an external shuffle service).
- **Driver pods are created by the API's ServiceAccount; executor pods are created by the driver's ServiceAccount.** Two distinct SAs, both scoped to `log-analysis`.
- **NFS PVC uses `ReadWriteMany`** so multiple pods can read the dataset simultaneously.
- **NFS `readOnly` is enforced at pod volumeMount, NOT at the PV source.** Setting `nfs.readOnly: true` on a PV with RWX PVCs leaves the PVC Pending (binder rejects the mismatch). Dataset consumers mount with `volumeMounts[].readOnly: true`.
- **PV `storageClassName: ""`** prevents the default StorageClass from trying to provision.
- **Metrics Server needs `--kubelet-insecure-tls`** on this cluster (lab VMs only).
- **Spark driver/executor pods get the PVCs mounted by `spark-submit` confs** (see `refs/fastapi.md`), not by a manifest — there is no manifest for Spark pods. Datasets mount is read-only, results read-write.
- **Metrics Server is pinned to `v0.7.2`** (bump via `METRICS_SERVER_VERSION` in `install-metrics-server.sh`).

## Known issues / watch items

- The master node is **tainted** (`node-role.kubernetes.io/control-plane=:NoSchedule`) so executors don't schedule there. **Correction (Phase 3):** `../../report/anchors/specs.md`'s driver-toleration `--conf` flags (`spark.kubernetes.driver.tolerations[*]`) are not real Spark configuration — confirmed by decompiling the Spark K8s jar; they were silently ignored. The driver actually lands on master via a baked-in pod template file (the only mechanism vanilla Spark supports for tolerations) PLUS a node selector (`spark.kubernetes.driver.node.selector.node-role.kubernetes.io/control-plane=true`, which IS real). See `refs/fastapi.md` → "Driver scheduling onto the tainted master" for the full story and exact mechanism. `specs.md`'s correction was applied (Phase 3) and a matching `../../report/anchors/decisions.md` entry was added at Phase 6 close — this note is now historical context, not an open item.
- Pin K3s to `v1.30.x` at install time (`INSTALL_K3S_VERSION=v1.30.6+k3s1`). v1.31 may have Fabric8 client incompatibilities with Spark's Kubernetes submission.
- PV `capacity` values (20 Gi / 10 Gi) are nominal; the real limit is master's disk (38 GB after expansion, ~20 GB free with datasets in place).
- Both SAs share one Role for now. Tightening to per-SA permissions is a Phase-8 cleanup. `driver-cleanup-sa` (Phase 6) already has its own separate, narrower Role — the first concrete step in that direction.
- `api-load-job.yaml` is a demo/test artifact, not part of the deployed service — it hardcodes a specific Phase 6 job id (`log-analysis-f7cb0a8a1b`) as its load target. If that result directory is ever cleaned up, the manifest needs a different existing job id before it will work again.
- **`kubectl`/the API's NodePort are only reachable from inside the cluster's VM network** — not directly from the Windows host (confirmed Phase 6 while testing the demos). Run cluster-facing commands over `ssh k3s-master` (or either worker).
