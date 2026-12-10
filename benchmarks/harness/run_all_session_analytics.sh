#!/usr/bin/env bash
# Resumable E11 -> E12 -> E10 -> E9 matrix (session_analytics workload, parallel to
# run_all.sh's E5/E6/E4/E3 popular_urls matrix). E7/E8 are run by ../run_e7_e8_session.sh.
# Suspends the driver-cleanup CronJob for the duration (it would reap drivers before logs are read)
# and restores topology + CronJob on exit.
cd "$(dirname "$0")" || exit 1
ctx=$(kubectl config current-context); echo "kubectl context: $ctx"
restore() {
  bash topology.sh E11 >/dev/null 2>&1
  kubectl scale -n log-analysis deploy/log-locust --replicas=1 >/dev/null 2>&1
  kubectl patch cronjob driver-pod-cleanup -n log-analysis -p '{"spec":{"suspend":false}}' >/dev/null 2>&1
  echo "restored: topology E11-shape, locust replicas=1, cleanup cronjob resumed"
}
trap restore EXIT
kubectl patch cronjob driver-pod-cleanup -n log-analysis -p '{"spec":{"suspend":true}}'
for exp in ${EXPS:-E11 E12 E10 E9}; do
  bash topology.sh $exp
  for ds in ${DATASETS:-1x 2x 4x 8x}; do
    python3 run_experiment.py --experiment $exp --dataset $ds --workload session_analytics --runs 5 --warmup 1
  done
done
echo ALL_CLUSTER_SESSION_DONE
