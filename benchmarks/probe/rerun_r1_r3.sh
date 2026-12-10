#!/usr/bin/env bash
# Phase 9d: re-run Run 3 (session_analytics, 8x) then Run 1 (popular_urls, 1x-32x) in one session, driven
# from the laptop (Git Bash). Plan: Phase 9d.
#
# Same code and method as the original runs (N=5 measured + 1 warm-up, Spark reads over NFS). Added:
#   - vmstat (1 s) inside every VM for each experiment  -> <run>/monitoring/vmstat/<exp>/<node>.txt
#   - a timeline in laptop local time, to match HWiNFO   -> <run>/monitoring/timeline.csv
#   - the laptop's power settings at the start          -> <run>/monitoring/host_config.txt
#
# Usage:  bash probe/rerun_r1_r3.sh                 full run (about 6 h)
#         DRY=1 bash probe/rerun_r1_r3.sh           dry run: 1x only, 1 measured run, into results/_dryrun_rerun/
# Env:    PHASES (default "R3 R1"), EXPS_R3 (default "E7 E8 E11 E12"), EXPS_R1 (default "E1 E2 E3 E4 E5 E6"),
#         R1_SIZES (default "1x 2x 4x 8x 16x 32x"), R3_SIZES (default "8x"), RUNS (5), WARMUP (1).
# Note: the Spark-local runners (E2, E8) always do 1 warm-up + 5 measured runs (hard-coded in the runner).
set -u
cd "$(dirname "$0")/.." || exit 1                          # coding/benchmarks
RUNS=${RUNS:-5}; WARMUP=${WARMUP:-1}
R1_SIZES=${R1_SIZES:-"1x 2x 4x 8x 16x 32x"}; R3_SIZES=${R3_SIZES:-8x}
PHASES=${PHASES:-"R3 R1"}
ROOT=results
if [ -n "${DRY:-}" ]; then RUNS=1; R1_SIZES=1x; R3_SIZES=1x; ROOT=results/_dryrun_rerun; fi
NODES="k3s-master k3s-worker-1 k3s-worker-2"
SSH="ssh -o BatchMode=yes -o ServerAliveInterval=30 -o ServerAliveCountMax=40"
MB=/home/k3sadmin/cst435/coding/benchmarks                  # benchmarks dir on the master

name_of() { case $1 in R3) echo run3_session_analytics_extreme ;; R1) echo run1_popular_urls_extreme ;; esac; }
exps_of() { case $1 in R3) echo "${EXPS_R3:-E7 E8 E11 E12}" ;; R1) echo "${EXPS_R1:-E1 E2 E3 E4 E5 E6}" ;; esac; }

# Command run on the master (from $MB) for one experiment. $RR = master-side result dir, relative to $MB.
cmd_for() {
  local ph=$1 e=$2 ds out=""
  case $ph:$e in
    R3:E7) for ds in $R3_SIZES; do out="$out python3 sequential/sequential_session_analytics.py --dataset $ds --runs $RUNS --warmup $WARMUP --results-csv $RR/E7.csv;"; done; echo "${out%;}" ;;
    R3:E8) echo "bash spark_local/local_runner_session_analytics.sh $RR/E8.csv $R3_SIZES" ;;
    R1:E1) for ds in $R1_SIZES; do out="$out python3 sequential/sequential_popular_urls.py --dataset $ds --runs $RUNS --warmup $WARMUP --results-csv $RR/E1.csv;"; done; echo "${out%;}" ;;
    R1:E2) echo "bash spark_local/local_runner.sh $RR/E2.csv $R1_SIZES" ;;
    R3:*|R1:*)
      local wl=popular_urls sizes=$R1_SIZES; [ "$ph" = R3 ] && { wl=session_analytics; sizes=$R3_SIZES; }
      out="cd harness && bash topology.sh $e"
      first=1; for ds in $sizes; do [ $first = 1 ] && sep=" &&" || sep=";"; first=0; out="$out$sep python3 run_experiment.py --experiment $e --dataset $ds --workload $wl --runs $RUNS --warmup $WARMUP --csv ../$RR/$e.csv"; done
      echo "$out" ;;
  esac
}

restore() {
  $SSH k3s-master "cd $MB/harness && bash topology.sh E11 >/dev/null 2>&1; \
    kubectl scale -n log-analysis deploy/log-locust --replicas=1 >/dev/null 2>&1; \
    kubectl patch cronjob driver-pod-cleanup -n log-analysis -p '{\"spec\":{\"suspend\":false}}' >/dev/null 2>&1"
  for n in $NODES; do $SSH $n "pkill -x vmstat" >/dev/null 2>&1; done
  echo "[$(date +%T)] restored: topology E11-shape, locust replicas=1, cleanup cronjob resumed, vmstat stopped"
}
trap restore EXIT

$SSH k3s-master "echo kubectl context: \$(kubectl config current-context) && \
  kubectl patch cronjob driver-pod-cleanup -n log-analysis -p '{\"spec\":{\"suspend\":true}}'" || exit 1

for ph in $PHASES; do
  NAME=$(name_of $ph); OUT=$ROOT/$NAME; RR=results/${DRY:+_dryrun_rerun/}$NAME
  mkdir -p "$OUT/logs" "$OUT/monitoring/vmstat" "$OUT/metrics"
  log() { echo "[$(date +%T)] $*" | tee -a "$OUT/logs/console.log"; }
  {
    echo "date (laptop local): $(date '+%F %T %Z')"
    powershell -NoProfile -Command "powercfg /getactivescheme; 'overlay (ded574b5... = Best performance): ' + (Get-ItemProperty 'HKLM:\SYSTEM\CurrentControlSet\Control\Power\User\PowerSchemes').ActiveOverlayAcPowerScheme; \$b=Get-CimInstance Win32_Battery; 'battery status ' + \$b.BatteryStatus + ' (2=AC), charge ' + \$b.EstimatedChargeRemaining + '%'"
    echo "MSI Center mode: Extreme Performance (set by the user, not readable from software)"
    for n in $NODES; do echo "clock $n (UTC): $($SSH $n 'date -u +%FT%T.%N')   laptop (UTC): $(date -u +%FT%T.%N)"; done
  } > "$OUT/monitoring/host_config.txt" 2>&1
  TL=$OUT/monitoring/timeline.csv
  [ -f "$TL" ] || echo "run,experiment,event,laptop_local_time,utc_time" > "$TL"
  $SSH k3s-master "mkdir -p $MB/$RR"
  log "===== $ph ($NAME) start: RUNS=$RUNS WARMUP=$WARMUP sizes=$([ $ph = R3 ] && echo $R3_SIZES || echo $R1_SIZES)"
  for e in $(exps_of $ph); do
    for n in $NODES; do
      # `;` not `&&` before nohup: with `&&` the whole list is backgrounded in a subshell that holds ssh open
      $SSH $n "pkill -x vmstat; mkdir -p /tmp/rmon; LC_ALL=C nohup vmstat -t -w 1 > /tmp/rmon/${ph}_$e.txt 2>&1 < /dev/null &"
    done
    sleep 2
    echo "$ph,$e,start,$(date '+%F %T'),$(date -u '+%F %T')" >> "$TL"
    log "=== $e start: $(cmd_for $ph $e)"
    $SSH k3s-master "cd $MB && $(cmd_for $ph $e)" 2>&1 | tee -a "$OUT/logs/console.log"
    echo "$ph,$e,end,$(date '+%F %T'),$(date -u '+%F %T')" >> "$TL"
    sleep 2
    mkdir -p "$OUT/monitoring/vmstat/$e"
    for n in $NODES; do
      $SSH $n "pkill -x vmstat" >/dev/null 2>&1
      scp -q "$n:/tmp/rmon/${ph}_$e.txt" "$OUT/monitoring/vmstat/$e/$n.txt"
    done
    log "=== $e done"
  done
  scp -q "k3s-master:$MB/$RR/*.csv" "$OUT/"
  scp -q "k3s-master:$MB/results/metrics/*" "$OUT/metrics/" 2>/dev/null && $SSH k3s-master "rm -f $MB/results/metrics/*"
  log "===== $ph done; CSVs and kubectl-top traces copied to $OUT"
done
echo "[$(date +%T)] RERUN_DONE"
