# kubernetes — current state

**Owns:** cluster manifests, HPA config, Spark Dynamic Allocation flags, NFS PV/PVC, RBAC.
**Key files:** `../manifests/*.yaml`, `../manifests/install-metrics-server.sh`, `../../report/anchors/specs.md` (HPA + Spark DA values).

## How it works now

**Phase 1 (cluster base) + Phase 2 (namespace, NFS PV/PVC, RBAC, Metrics Server pin) done.**

Applied manifests in `log-analysis`:
- `namespace.yaml` — `log-analysis`
- `nfs-pv.yaml` — `datasets-pv` (20 Gi, RWX, server `192.168.50.10:/shared/datasets`) + `datasets-pvc`; `results-pv` (10 Gi, RWX, server `192.168.50.10:/shared/results`) + `results-pvc`. Both PVCs Bound.
- `spark-rbac.yaml` — ServiceAccounts `api-sa` + `spark-driver-sa` in `log-analysis`, sharing Role `log-analysis-spark-ops` (verbs on pods, services, configmaps, pods/log, pods/exec, pods/status; read on persistentvolumeclaims) via RoleBindings `api-sa-spark-ops` + `spark-driver-sa-spark-ops`.
- `pvc-smoke-test.yaml` — short-lived busybox pod that mounts both PVCs as UID 185 to prove the mounts.

Metrics Server is applied by `../manifests/install-metrics-server.sh` at pinned version `v0.7.2`, patched with `--kubelet-insecure-tls`. `kubectl top nodes` returns values.

Planned next manifests (Phase 3+):
- `api-deployment.yaml` — FastAPI Deployment (uses `api-sa`, mounts both PVCs)
- `api-service.yaml` — ClusterIP service for the API
- `api-hpa.yaml` — HorizontalPodAutoscaler (min 1 / max 3, 60% CPU)

## Contracts / invariants

- **HPA targets the API Deployment only.** Spark executors are governed by Spark DA, never by HPA.
- **Spark DA requires `shuffleTracking.enabled=true`** (we don't run an external shuffle service).
- **Driver pods are created by the API's ServiceAccount; executor pods are created by the driver's ServiceAccount.** Two distinct SAs, both scoped to `log-analysis`.
- **NFS PVC uses `ReadWriteMany`** so multiple pods can read the dataset simultaneously.
- **NFS `readOnly` is enforced at pod volumeMount, NOT at the PV source.** Setting `nfs.readOnly: true` on a PV with RWX PVCs leaves the PVC Pending (binder rejects the mismatch). Dataset consumers mount with `volumeMounts[].readOnly: true`.
- **PV `storageClassName: ""`** prevents the default StorageClass from trying to provision.
- **Metrics Server needs `--kubelet-insecure-tls`** on this cluster (lab VMs only).
- **Metrics Server is pinned to `v0.7.2`** (bump via `METRICS_SERVER_VERSION` in `install-metrics-server.sh`).

## Known issues / watch items

- The master node is **tainted** (`node-role.kubernetes.io/control-plane=:NoSchedule`) so executors don't schedule there. The Spark driver has a toleration to still land on master (where the RAM is). See `../../report/anchors/specs.md` for the exact `spark-submit` flags.
- Pin K3s to `v1.30.x` at install time (`INSTALL_K3S_VERSION=v1.30.6+k3s1`). v1.31 may have Fabric8 client incompatibilities with Spark's Kubernetes submission.
- PV `capacity` values (20 Gi / 10 Gi) are nominal; the real limit is master's disk (currently 19 GB, 8× dataset already uses most of it). Expand before Phase 6.
- Both SAs share one Role for now. Tightening to per-SA permissions is a Phase-8 cleanup.
