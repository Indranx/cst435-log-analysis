#!/bin/bash
# Phase 6a/6b — polls the count of Spark executor pods and appends
# "timestamp,count" rows to a CSV until killed (SIGTERM/SIGINT).
#
# Shared by da_demo.sh (6a) and the manual 6b drain demo — both need the
# same "how many executors right now" signal, just over different windows.
#
# Usage: ./watch_executors.sh <namespace> <csv-out-path> [interval-seconds]

set -euo pipefail

NAMESPACE="${1:-log-analysis}"
CSV_OUT="${2:-/tmp/executor_counts.csv}"
INTERVAL="${3:-3}"

echo "timestamp,count" >> "$CSV_OUT"

trap 'exit 0' TERM INT

while true; do
  count=$(kubectl -n "$NAMESPACE" get pods -l spark-role=executor --no-headers 2>/dev/null | grep -c . || true)
  echo "$(date -u +%Y-%m-%dT%H:%M:%SZ),$count" >> "$CSV_OUT"
  sleep "$INTERVAL"
done
