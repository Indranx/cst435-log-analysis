#!/usr/bin/env bash
# Resumable E5 -> E6 -> E4 -> E3 matrix. E1/E2 are run by ../run_e1_e2.sh.
# Suspends the driver-cleanup CronJob for the duration (it would reap drivers before logs are read)
# and restores topology + CronJob on exit.
cd "$(dirname "$0")" || exit 1
ctx=$(kubectl config current-context); echo "kubectl context: $ctx"
restore() {
  bash topology.sh E5 >/dev/null 2>&1
  kubectl scale -n log-analysis deploy/log-locust --replicas=1 >/dev/null 2>&1
  kubectl patch cronjob driver-pod-cleanup -n log-analysis -p '{"spec":{"suspend":false}}' >/dev/null 2>&1
  echo "restored: topology E5-shape, locust replicas=1, cleanup cronjob resumed"
}
trap restore EXIT
kubectl patch cronjob driver-pod-cleanup -n log-analysis -p '{"spec":{"suspend":true}}'
for exp in ${EXPS:-E5 E6 E4 E3}; do
  bash topology.sh $exp
  for ds in ${DATASETS:-1x 2x 4x 8x}; do
    python3 run_experiment.py --experiment $exp --dataset $ds --runs 5 --warmup 1
  done
done
echo ALL_CLUSTER_DONE
