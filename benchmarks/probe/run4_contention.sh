#!/usr/bin/env bash
# Run 4 / Step C: hardware contention control, no Spark involved.
# K identical single-threaded Python processes (sequential_log_analytics.py, 1x) run at the same time,
# placed like Spark's executor cores: K=1,2,4 on worker-1; K=8 = 4 on worker-1 + 4 on worker-2.
# If per-process time rises with K, the hardware slows each core as more are busy (clock drop,
# hyper-thread sharing, contention between VMs). It cannot be a JVM/JIT/Spark artefact.
# Laptop monitor (typeperf) runs throughout. Driven from the laptop (Git Bash).
# Env: SEQ = sequential script (default sequential_log_analytics.py, the original Step C);
#      SUFFIX = appended to the output folder name (e.g. _session);
#      LOCAL_OUT=1 = rewrite the copy's OUT_ROOT to the worker's /tmp, so result tables are not written over NFS.
set -u
cd "$(dirname "$0")/.." || exit 1
SEQ=${SEQ:-sequential_log_analytics.py}
OUT=results/run4_monitoring/${TAG:+$TAG/}stepC_contention${SUFFIX:-}; mkdir -p "$OUT"
SSH="ssh -o BatchMode=yes -o ServerAliveInterval=30 -o ServerAliveCountMax=40"
for n in k3s-worker-1 k3s-worker-2; do
  scp -q sequential/$SEQ $n:/tmp/seq_la.py
  $SSH $n "rm -rf /tmp/stepC /tmp/stepC_out; mkdir -p /tmp/stepC /tmp/stepC_out"
  [ -n "${LOCAL_OUT:-}" ] && $SSH $n "sed -i 's#^OUT_ROOT = .*#OUT_ROOT = \"/tmp/stepC_out\"#' /tmp/seq_la.py && grep -n '^OUT_ROOT' /tmp/seq_la.py"
done
echo "[$(date '+%F %T')] script=$SEQ local_out=${LOCAL_OUT:-0} (laptop local time)" | tee -a "$OUT/console.log"
typeperf "\\Processor Information(_Total)\\% Processor Performance" "\\Processor(_Total)\\% Processor Time" \
  "\\Process(vmware-vmx*)\\% Processor Time" -si 1 -f CSV -y -o "$(cygpath -w "$OUT")\\host_typeperf.csv" >/dev/null 2>&1 &
trap 'taskkill //IM typeperf.exe //F >/dev/null 2>&1' EXIT
launch() {  # node count K
  $SSH $1 "for i in \$(seq 1 $2); do nohup python3 /tmp/seq_la.py --dataset 1x --runs 3 --warmup 1 --experiment K${3}_\$(hostname)_\$i --results-csv /tmp/stepC/K${3}_\$(hostname)_\$i.csv > /dev/null 2>&1 < /dev/null & done; wait"
}
for K in 1 2 4 8; do
  echo "[$(date +%T)] K=$K start" | tee -a "$OUT/console.log"
  if [ $K -le 4 ]; then launch k3s-worker-1 $K $K
  else launch k3s-worker-1 4 8 & p=$!; launch k3s-worker-2 4 8; wait $p; fi   # wait on $p only: a bare
                                                                            # `wait` also waits for typeperf
  echo "[$(date +%T)] K=$K done" | tee -a "$OUT/console.log"
  sleep 5
done
for n in k3s-worker-1 k3s-worker-2; do scp -q "$n:/tmp/stepC/*.csv" "$OUT/" 2>/dev/null; done
echo STEP_C_DONE
