#!/bin/bash
# Phase 6a — Spark Dynamic Allocation demo harness.
#
# Run this FROM k3s-master (it talks to the API over the cluster's own
# network — 192.168.50.10:30080 is not reachable from the Windows host
# directly, only via SSH to a cluster VM; confirmed during Phase 6
# prerequisite checks).
#
# What it does:
#   1. Submits a SMALL job (status_codes / 1x) — short-lived, low executor
#      demand. Waits for it to Succeed before moving on, so its executors
#      wind down and don't overlap with the large job's curve.
#   2. Submits a LARGE job (popular_urls / 8x) — the same analysis/size
#      combination Phase 5 already verified reaches the 4-executor ceiling
#      (baseline: "popular_urls on 8x reached 4 executors").
#   3. Starts the executor-count watcher (watch_executors.sh) right before
#      the large job, running until it Succeeds.
#
# Usage: ./da_demo.sh
# Output: /tmp/phase6_da_executor_counts.csv (timestamp,count), left in
# place for P1 to screenshot/plot (SS2).
#
# This script does NOT take screenshots. Per the sprint plan's screenshot
# protocol, P1 captures SS1 (kubectl get pods at the large-job peak)
# and SS2 (this CSV) from their own terminal while this runs.

set -euo pipefail

API="http://192.168.50.10:30080"
NAMESPACE="log-analysis"
CSV_OUT="/tmp/phase6_da_executor_counts.csv"
WATCHER_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

submit_and_wait() {
  local analysis="$1" size="$2" label="$3"
  echo "[$label] submitting analysis=$analysis dataset_size=$size..."
  local job_id
  job_id=$(curl -s -m 10 -X POST "$API/jobs" -H "Content-Type: application/json" \
    -d "{\"analysis\":\"$analysis\",\"dataset_size\":\"$size\"}" \
    | sed -E 's/.*"job_id":"([^"]+)".*/\1/')
  if [ -z "$job_id" ]; then
    echo "[$label] submit FAILED" >&2
    return 1
  fi
  echo "[$label] job_id=$job_id — polling until Succeeded/Failed..."
  echo "$job_id"  # caller captures this on stdout (last line)
  local phase
  for _ in $(seq 1 120); do
    phase=$(curl -s -m 10 "$API/jobs/$job_id" | sed -E 's/.*"phase":"([^"]+)".*/\1/')
    if [ "$phase" = "Succeeded" ] || [ "$phase" = "Failed" ]; then
      echo "[$label] $job_id -> $phase" >&2
      return 0
    fi
    sleep 5
  done
  echo "[$label] $job_id did not finish within timeout" >&2
  return 1
}

echo "=== Step 1: small job (status_codes / 1x) ==="
small_job_id=$(submit_and_wait status_codes 1x SMALL | tail -1)

echo "=== Step 2: large job (popular_urls / 8x) + watcher ==="
: > "$CSV_OUT"
"$WATCHER_DIR/watch_executors.sh" "$NAMESPACE" "$CSV_OUT" &
watcher_pid=$!

large_job_id=$(submit_and_wait popular_urls 8x LARGE | tail -1)

# Let the watcher catch a few more samples of the wind-down before stopping.
sleep 15
kill "$watcher_pid" 2>/dev/null || true
wait "$watcher_pid" 2>/dev/null || true

echo "=== Done ==="
echo "small_job_id=$small_job_id"
echo "large_job_id=$large_job_id"
echo "executor count CSV: $CSV_OUT"
echo "Peak executor count observed:"
awk -F, 'NR>1 {print $2}' "$CSV_OUT" | sort -n | tail -1
