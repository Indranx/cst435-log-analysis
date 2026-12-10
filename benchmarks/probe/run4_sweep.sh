#!/usr/bin/env bash
# Run 4 monitored sweep, driven from the laptop (Git Bash). Plan: Phase 9c.
# For each config: start the laptop monitor (typeperf) + the 3 VM monitors, run the config on the master,
# stop the monitors, collect everything into results/run4_monitoring/sweep/<config>/.
# Env: DS (default 8x), RUNS (measured runs, default 3), CONFIGS (default: the full sweep below).
# Spark runs read datasets from each node's local disk (BENCH_LOCAL_DATA=1) except E11_nfs (the NFS control),
# and write Spark event logs to /shared/results/_bench/eventlog for per-task CPU accounting.
set -u
DS=${DS:-8x}; RUNS=${RUNS:-3}
CONFIGS=${CONFIGS:-"E7_start E11_local E10_local E9_local E11_nfs E7_end"}
cd "$(dirname "$0")/.." || exit 1                       # coding/benchmarks
TAG=${TAG:-}; OUT=results/run4_monitoring/${TAG:+$TAG/}sweep_$DS; mkdir -p "$OUT"
NODES="k3s-master k3s-worker-1 k3s-worker-2"
SSH="ssh -o BatchMode=yes -o ServerAliveInterval=30 -o ServerAliveCountMax=40"
MB=/home/k3sadmin/cst435/coding/benchmarks                # benchmarks dir on the master
RR=results/run4_monitoring${TAG:+/$TAG}                               # master-side CSV dir (relative to $MB)
EVCONF="spark.eventLog.enabled=true;spark.eventLog.dir=file:///shared/results/_bench/eventlog"
log() { echo "[$(date +%T)] $*" | tee -a "$OUT/console.log"; }

# --- deploy + prepare
scp -q harness/run_experiment.py k3s-master:$MB/harness/run_experiment.py
for n in $NODES; do scp -q probe/monitor_node.sh $n:/tmp/monitor_node.sh; done
$SSH k3s-master "mkdir -p $MB/$RR && sudo -n mkdir -p /shared/results/_bench/eventlog && sudo -n chmod 777 /shared/results/_bench/eventlog \
  && kubectl config current-context && kubectl patch cronjob driver-pod-cleanup -n log-analysis -p '{\"spec\":{\"suspend\":true}}'"
restore() {
  $SSH k3s-master "cd $MB/harness && bash topology.sh E11 >/dev/null 2>&1; \
    kubectl scale -n log-analysis deploy/log-locust --replicas=1 >/dev/null 2>&1; \
    kubectl patch cronjob driver-pod-cleanup -n log-analysis -p '{\"spec\":{\"suspend\":false}}' >/dev/null 2>&1"
  for n in $NODES; do $SSH $n "bash /tmp/monitor_node.sh stop" >/dev/null 2>&1; done
  taskkill //IM typeperf.exe //F >/dev/null 2>&1
  log "restored: topology E11-shape, locust replicas=1, cleanup cronjob resumed, monitors stopped"
}
trap restore EXIT
for n in $NODES; do log "clock $n: $($SSH $n 'date -u +%FT%T.%N')  laptop: $(date -u +%FT%T.%N)"; done

cmd_for() {
  case $1 in
    E7_*) echo "python3 sequential/sequential_log_analytics.py --dataset $DS --runs $RUNS --warmup 1 --experiment $1 --results-csv $RR/$1.csv" ;;
    E*_local|E*_nfs)
      exp=${1%%_*}; var=${1#*_}; loc=""; [ "$var" = local ] && loc="BENCH_LOCAL_DATA=1"
      echo "cd harness && bash topology.sh $exp >/dev/null && $loc BENCH_LABEL=$var BENCH_CONF='$EVCONF' python3 run_experiment.py --experiment $exp --dataset $DS --workload log_analytics --runs $RUNS --warmup 1 --csv ../$RR/$1.csv" ;;
  esac
}

for c in $CONFIGS; do
  d="$OUT/$c"; mkdir -p "$d"
  log "=== $c start"
  typeperf "\\Processor(*)\\% Processor Time" "\\Processor Information(_Total)\\% Processor Performance" \
    "\\Processor Information(_Total)\\% Processor Utility" "\\Processor Information(_Total)\\Processor Frequency" \
    "\\System\\Processor Queue Length" "\\Process(vmware-vmx*)\\% Processor Time" "\\Process(vmware-vmx*)\\ID Process" \
    "\\Memory\\Available MBytes" -si 1 -f CSV -y -o "$(cygpath -w "$d")\\host_typeperf.csv" >/dev/null 2>&1 &
  for n in $NODES; do $SSH $n "rm -rf /tmp/run4mon/$c; bash /tmp/monitor_node.sh start /tmp/run4mon/$c"; done
  sleep 3
  $SSH k3s-master "cd $MB && $(cmd_for $c)" 2>&1 | tee -a "$OUT/console.log"
  sleep 3
  for n in $NODES; do $SSH $n "bash /tmp/monitor_node.sh stop" >/dev/null 2>&1; mkdir -p "$d/$n"; scp -q "$n:/tmp/run4mon/$c/*" "$d/$n/"; done
  taskkill //IM typeperf.exe //F >/dev/null 2>&1; sleep 1
  log "=== $c done"
done

# --- collect CSVs, kubectl-top traces and event logs
scp -q "k3s-master:$MB/$RR/*.csv" "$OUT/" 2>/dev/null
mkdir -p "$OUT/metrics" && scp -q "k3s-master:$MB/results/metrics/*" "$OUT/metrics/" 2>/dev/null \
  && $SSH k3s-master "rm -f $MB/results/metrics/*"
$SSH k3s-master "ls -l /shared/results/_bench/eventlog" | tee -a "$OUT/console.log"
mkdir -p "$OUT/raw" && $SSH k3s-master "sudo -n tar -C /shared/results/_bench -cf - eventlog" | tar -xf - -C "$OUT/raw" \
  && [ "$(ls "$OUT/raw/eventlog" | wc -l)" -gt 0 ] && $SSH k3s-master "sudo -n rm -f /shared/results/_bench/eventlog/spark-*" \
  && log "event logs archived to $OUT/raw/eventlog and cleared on the master"
echo RUN4_SWEEP_DONE | tee -a "$OUT/console.log"
