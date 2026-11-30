#!/bin/bash
# Phase 8 — Locust HPA demo harness (API autoscaling under a real HTTP load
# tool, replacing Phase 7's busybox dry-run loader).
#
# Run this FROM k3s-master. It talks to the cluster directly with
# `sudo k3s kubectl` (same convention as hpa_demo.sh/install-metrics-server.sh)
# and to the already-running Locust pod via its own REST control API
# (manifests/locust-deployment.yaml deploys it in default/web-UI mode, not
# --headless, so it's always up and controllable — this script never applies
# or deletes the Locust Deployment itself).
#
# TUNABLES BELOW ARE MEASURED, NOT GUESSED (Phase 8 Step B4 dry-run):
#   - USER_COUNT=20 / SPAWN_RATE=5 reliably crossed the HPA's 60% CPU target
#     and reached the ceiling of 3 replicas within ~50s on this cluster.
#   - Locust's --host is the API Service's literal ClusterIP (not its DNS
#     name) baked into locust-deployment.yaml — see that manifest's comment
#     for why: a real finding, not a style choice. Do not "simplify" this
#     back to the DNS name without re-reading that comment.
#   - locustfile.py sends "Connection: close" per request (v2) so load
#     actually spreads across whichever pods exist at the time, including
#     ones HPA just added — verified: ~160-185m CPU per pod at peak with 3
#     replicas, not pinned to one.
#
# VIEWING THE LOCUST WEB UI LIVE (for SS2 — "Locust UI mid-run"):
#   The NodePort (log-locust-nodeport, 30081) is NOT reachable directly from
#   the Windows host — confirmed Phase 8 Step B3, same VMware LAN Segment
#   limitation as the API's NodePort 30080. To watch/record the
#   UI from the host, open an SSH tunnel FROM THE WINDOWS HOST (not here):
#     ssh -L 8089:192.168.50.10:30081 k3s-master
#   then browse http://localhost:8089 while this script runs. Leave that
#   tunnel's terminal open for the duration of the recording.
#
# What this script does:
#   1. Pre-flight: confirms the Locust Deployment is Ready and warns (does
#      not block) if a Spark driver pod is currently running, matching
#      the project notes' "don't run load demos during a Spark job" note.
#   2. Starts the Locust swarm via its REST API (POST /swarm).
#   3. Samples the HPA + API pod count every SAMPLE_S seconds into a CSV,
#      until REPLICAS reaches MAX (3) or the scale-up timeout expires. Holds
#      the load for HOLD_S more seconds so the peak is visible.
#   4. Stops the Locust swarm (GET /stop — Locust's API only accepts GET
#      here, not POST; confirmed directly during Step B4, do not "fix" this
#      to POST).
#   5. Keeps sampling until REPLICAS returns to MIN (1) or the scale-down
#      timeout expires. Default scale-down stabilization is 300s, so expect
#      the drop roughly 5 minutes after the load stops (same as Phase 7).
#
# Usage: ./locust_hpa_demo.sh
# Output: /tmp/phase8_locust_hpa_samples.csv (timestamp,cpu,replicas), left
# in place.
#
# This script does NOT take screenshots. P1 captures SS2-SS4 from
# their own terminal/browser, per the Phase 8 screenshot protocol in
# the sprint plan.

set -euo pipefail

NS="log-analysis"
HPA="api-hpa"
LOCUST_DEPLOY="log-locust"
LOCUST_URL="http://192.168.50.10:30081"
USER_COUNT=20
SPAWN_RATE=5
MIN=1
MAX=3
SAMPLE_S=5
HOLD_S=30
UP_TIMEOUT_S=180
DOWN_TIMEOUT_S=600
CSV_OUT="/tmp/phase8_locust_hpa_samples.csv"
KUBECTL="sudo k3s kubectl"

# Append one sample to the CSV and print the replica count on stdout
# (callers capture stdout with $(sample), so nothing else may go to stdout).
# Reads status fields directly via JSONPath, not the human-readable table
# (Phase 7's bug-fix pattern: the TARGETS column "cpu: 1%/60%" splits across
# two whitespace fields and silently breaks naive awk parsing).
sample() {
  local cpu replicas
  cpu=$($KUBECTL -n "$NS" get hpa "$HPA" -o jsonpath='{.status.currentMetrics[?(@.type=="Resource")].resource.current.averageUtilization}')
  replicas=$($KUBECTL -n "$NS" get hpa "$HPA" -o jsonpath='{.status.currentReplicas}')
  echo "$(date +%T),${cpu:-n/a}%,$replicas" >> "$CSV_OUT"
  echo "$replicas"
}

echo "=== Pre-flight ==="
if ! $KUBECTL -n "$NS" get deployment "$LOCUST_DEPLOY" -o jsonpath='{.status.readyReplicas}' | grep -q '^1$'; then
  echo "ERROR: $LOCUST_DEPLOY is not Ready. Check: $KUBECTL -n $NS get pods -l app=$LOCUST_DEPLOY" >&2
  exit 1
fi
driver_count=$($KUBECTL -n "$NS" get pods -l spark-role=driver --no-headers 2>/dev/null | wc -l)
if [ "$driver_count" -gt 0 ]; then
  echo "WARNING: $driver_count Spark driver pod(s) currently running — this demo's CPU readings may be confounded by Spark activity sharing the same worker nodes. Not blocking, but consider waiting." >&2
fi
echo "Reminder: open the SSH tunnel from the WINDOWS HOST now if you want to watch/record the Locust UI (see this script's header comment) — not from here."

echo "timestamp,cpu,replicas" > "$CSV_OUT"

echo "=== Step 1: start Locust swarm ($USER_COUNT users, spawn rate $SPAWN_RATE/s) ==="
curl -s -X POST "$LOCUST_URL/swarm" -d "user_count=$USER_COUNT&spawn_rate=$SPAWN_RATE" | grep -q '"success": *true' \
  || { echo "ERROR: failed to start Locust swarm" >&2; exit 1; }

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

echo "=== Step 3: stop Locust swarm ==="
stop_time=$(date +%T)
curl -s "$LOCUST_URL/stop" | grep -q '"success": *true' \
  || echo "WARNING: /stop did not report success — check $LOCUST_URL manually" >&2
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
