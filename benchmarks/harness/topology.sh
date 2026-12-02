#!/usr/bin/env bash
# Reshape the 3-VM cluster for E3/E4/E5/E6 by cordon/taint only (no VM reboot, NFS untouched).
# Idempotent. Usage: topology.sh E3|E4|E5|E6
set -eu
ctx=$(kubectl config current-context)
echo "context: $ctx"
TAINT=node-role.kubernetes.io/control-plane=:NoSchedule
case "${1:?E3|E4|E5|E6}" in
  E3) kubectl cordon k3s-worker-1 k3s-worker-2
      kubectl taint nodes k3s-master ${TAINT}- 2>/dev/null || true
      kubectl scale -n log-analysis deploy/log-locust --replicas=0 ;;
  E4) kubectl uncordon k3s-worker-1; kubectl cordon k3s-worker-2
      kubectl taint nodes k3s-master ${TAINT} --overwrite
      kubectl scale -n log-analysis deploy/log-locust --replicas=0 ;;
  E5|E6) kubectl uncordon k3s-worker-1 k3s-worker-2
      kubectl taint nodes k3s-master ${TAINT} --overwrite
      kubectl scale -n log-analysis deploy/log-locust --replicas=0 ;;
  *) echo "unknown topology" >&2; exit 1 ;;
esac
kubectl get nodes
kubectl describe node k3s-master | grep -i taints
