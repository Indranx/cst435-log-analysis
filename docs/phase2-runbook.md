# Phase 2 runbook — execute on the master VM

All commands run on `k3s-master` unless noted. Source files already exist in the repo;
copy or pull the repo onto the master, then run from `coding/`.

## 0. Prep

```bash
cp .env.example .env
# edit .env: set DOCKER_HUB_USER=<your handle>
export $(grep -v '^#' .env | xargs)
docker login
```

## 1. Pin Metrics Server (carry-over from Phase 1)

```bash
bash manifests/install-metrics-server.sh
kubectl top nodes    # expect values
```

## 2. Replicate the dataset onto NFS

On the master VM, copy the raw logs from the repo onto NFS first:

```bash
sudo mkdir -p /shared/datasets/original
sudo cp data/original/NASA_access_log_Jul95 data/original/NASA_access_log_Aug95 \
   /shared/datasets/original/
sudo chown 185:185 /shared/datasets/original/*
bash data/replicate.sh
```

Expect four files in `/shared/datasets/` (1x/2x/4x/8x.log), owned by UID 185.

## 3. Namespace + NFS PV/PVC + Spark RBAC

```bash
make deploy    # namespace + nfs + rbac
kubectl -n log-analysis get pvc           # both PVCs Bound
kubectl -n log-analysis get sa            # api-sa + spark-driver-sa
```

## 4. PVC smoke test

```bash
make smoke-pvc
```

Expect `ls` to show `1x.log 2x.log 4x.log 8x.log original/` and a successful write to
`/mnt/results/smoke.txt`. On the master, `ls /shared/results/smoke.txt` confirms.

## 5. RBAC check

```bash
kubectl auth can-i create pods \
  --as=system:serviceaccount:log-analysis:spark-driver-sa -n log-analysis
# expect: yes

kubectl auth can-i create pods \
  --as=system:serviceaccount:log-analysis:api-sa -n log-analysis
# expect: yes
```

## 6. Build + push the thin Spark image

```bash
export DOCKER_HUB_USER=<your handle>
make build-spark
make push-spark
```

## 7. Cluster pull test

```bash
kubectl -n log-analysis run spark-pull-test \
  --image=${DOCKER_HUB_USER}/log-pyspark:v1 \
  --restart=Never --rm -it --overrides='{"spec":{"serviceAccountName":"spark-driver-sa"}}' \
  -- python3 -c "import pyspark; print(pyspark.__version__)"
# expect: 3.5.3
```

## 8. Final validation checklist

- [ ] `kubectl get ns log-analysis` returns the namespace
- [ ] `kubectl -n log-analysis get pvc` shows `datasets-pvc` and `results-pvc` Bound
- [ ] `kubectl -n log-analysis get sa` shows `api-sa` and `spark-driver-sa`
- [ ] `/shared/datasets/{1x,2x,4x,8x}.log` present on master; UID 185 ownership
- [ ] `log-pyspark:v1` pull test prints `3.5.3`
- [ ] `kubectl top nodes` still works
