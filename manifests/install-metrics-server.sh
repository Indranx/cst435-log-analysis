#!/usr/bin/env bash
# Metrics Server (enables `kubectl top`).
# Run ON THE MASTER VM.
# Uses the upstream manifest at a PINNED release + --kubelet-insecure-tls (lab VM only; not for production).
#
# Pin history:
#   Phase 1 (2026-11-29): initially used `latest`; follow-up to pin captured in refs/kubernetes.md.
#   Phase 2 (2026-11-29): pinned to v0.7.2 for repeatable benchmarks.
#
# To bump: change METRICS_SERVER_VERSION below and re-run.
set -euo pipefail

METRICS_SERVER_VERSION="v0.7.2"

sudo k3s kubectl apply -f \
  "https://github.com/kubernetes-sigs/metrics-server/releases/download/${METRICS_SERVER_VERSION}/components.yaml"

sudo k3s kubectl patch deployment metrics-server -n kube-system --type='json' \
  -p='[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}]'

sudo k3s kubectl rollout status deployment metrics-server -n kube-system --timeout=120s
sudo k3s kubectl get pods -n kube-system -l k8s-app=metrics-server
echo
echo "Smoke test: kubectl top nodes (expect values, may take ~30s after rollout)"
sudo k3s kubectl top nodes || echo "If this fails, retry in ~30s."
