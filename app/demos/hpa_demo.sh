#!/bin/bash
# Phase 7 — HPA demo harness (API autoscaling under CPU load).
#
# Run this FROM k3s-master. It talks to the cluster directly with
# `sudo k3s kubectl` (same convention as install-metrics-server.sh).
#
# What it does:
#   1. Applies the in-cluster load Job (manifests/api-load-job.yaml). The load
#      hits GET /results/<job>?format=summary, so the CPU cost lands on the API.
#   2. Samples the HPA + API pod count every SAMPLE_S seconds into a CSV, until
#      REPLICAS reaches MAX (3) or the scale-up timeout expires. Then holds the
#      load for HOLD_S more seconds so the peak is visible.
#   3. Deletes the load Job (load stops here).
#   4. Keeps sampling until REPLICAS returns to MIN (1) or the scale-down
#      timeout expires. Default scale-down stabilization is 300s, so expect the
#      drop roughly 5 minutes after the load stops.
#
# Usage: ./hpa_demo.sh
# Output: /tmp/phase7_hpa_samples.csv (timestamp,cpu,replicas), left in place.
#
# This script does NOT take screenshots. P1 captures SS0-SS3 from their
# own terminal, per the Phase 7 screenshot protocol in the sprint plan.

set -euo pipefail

NS="log-analysis"
HPA="api-hpa"
DEPLOY="log-analysis-api"
MIN=1
MAX=3
SAMPLE_S=5
HOLD_S=60
UP_TIMEOUT_S=240
DOWN_TIMEOUT_S=600
CSV_OUT="/tmp/phase7_hpa_samples.csv"
KUBECTL="sudo k3s kubectl"
MANIFEST_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../manifests" && pwd)"

# Append one sample to the CSV and print the replica count on stdout
# (callers capture stdout with $(sample), so nothing else may go to stdout).
sample() {
  local cpu replicas
  # Read status fields directly (JSONPath): avoids column-parsing, because the
  # TARGETS column ("cpu: 1%/60%") is split across two whitespace fields.
  cpu=$($KUBECTL -n "$NS" get hpa "$HPA" -o jsonpath='{.status.currentMetrics[?(@.type=="Resource")].resource.current.averageUtilization}')
  replicas=$($KUBECTL -n "$NS" get hpa "$HPA" -o jsonpath='{.status.currentReplicas}')
  echo "$(date +%T),${cpu:-n/a}%,$replicas" >> "$CSV_OUT"
  echo "$replicas"
}

echo "timestamp,cpu,replicas" > "$CSV_OUT"

echo "=== Step 1: start load (api-load Job) ==="
$KUBECTL -n "$NS" delete job api-load --ignore-not-found >/dev/null
$KUBECTL apply -f "$MANIFEST_DIR/api-load-job.yaml"

echo "=== Step 2: sample until REPLICAS=$MAX (timeout ${UP_TIMEOUT_S}s) ==="
start=$(date +%s)
replicas=0
while [ "$replicas" -lt "$MAX" ]; do
  replicas=$(sample)
  if [ $(( $(date +%s) - start )) -ge "$UP_TIMEOUT_S" ]; then
    echo "scale-up timeout reached at replicas=$replicas" >&2
    break
  fi
  sleep "$SAMPLE_S"
done

echo "=== Step 2b: hold load ${HOLD_S}s to show the peak ==="
hold_end=$(( $(date +%s) + HOLD_S ))
while [ "$(date +%s)" -lt "$hold_end" ]; do
  sample >/dev/null
  sleep "$SAMPLE_S"
done

echo "=== Step 3: stop load ==="
stop_time=$(date +%T)
$KUBECTL -n "$NS" delete job api-load --ignore-not-found
echo "load stopped at $stop_time"

echo "=== Step 4: sample until REPLICAS=$MIN (timeout ${DOWN_TIMEOUT_S}s) ==="
start=$(date +%s)
replicas=$MAX
while [ "$replicas" -gt "$MIN" ]; do
  replicas=$(sample)
  if [ $(( $(date +%s) - start )) -ge "$DOWN_TIMEOUT_S" ]; then
    echo "scale-down timeout reached at replicas=$replicas" >&2
    break
  fi
  sleep "$SAMPLE_S"
done

echo "=== Done ==="
echo "load stopped:        $stop_time"
echo "final replicas:      $replicas"
echo "peak replicas seen:  $(awk -F, 'NR>1 {print $3}' "$CSV_OUT" | sort -n | tail -1)"
echo "sample CSV:          $CSV_OUT"
