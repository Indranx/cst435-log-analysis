#!/usr/bin/env bash
# Run 4 / Step A: storage control. Is reading over NFS (Spark's path) slower than local disk (Python's)?
# Same Python script, 8x, three conditions:
#   A-local     master, local /shared/datasets (the E7 condition), 1 warm-up + 3
#   A-nfs-warm  worker-1, /shared/datasets over NFS, 1 warm-up + 3 (page cache warm, as Spark's executors get)
#   A-nfs-cold  worker-1, over NFS, drop_caches on the worker before each of 3 single runs
# The master's page cache is left warm so the cold runs isolate the NFS transfer itself.
# Runs from the laptop (Git Bash). Results land on the master in /shared/results/_bench/stepA/.
set -u
SCRIPT=benchmarks/sequential/sequential_log_analytics.py
OUT=/shared/results/_bench/stepA
SSH="ssh -o BatchMode=yes -o ServerAliveInterval=30 -o ServerAliveCountMax=40"
cd "$(dirname "$0")/../.." || exit 1

$SSH k3s-master "mkdir -p $OUT && rm -f $OUT/*.csv"
scp -q "$SCRIPT" k3s-master:/tmp/seq_la.py
scp -q "$SCRIPT" k3s-worker-1:/tmp/seq_la.py

echo "== A-local (master) $(date +%T)"
$SSH k3s-master "python3 /tmp/seq_la.py --dataset 8x --runs 3 --warmup 1 --experiment A-local --results-csv $OUT/A-local.csv"

echo "== A-nfs-warm (worker-1) $(date +%T)"
$SSH k3s-worker-1 "python3 /tmp/seq_la.py --dataset 8x --runs 3 --warmup 1 --experiment A-nfs-warm --results-csv $OUT/A-nfs-warm.csv"

for i in 1 2 3; do
  echo "== A-nfs-cold #$i (worker-1, caches dropped) $(date +%T)"
  $SSH k3s-worker-1 "sync; sudo -n sh -c 'echo 3 > /proc/sys/vm/drop_caches'; python3 /tmp/seq_la.py --dataset 8x --runs 1 --warmup 0 --experiment A-nfs-cold --results-csv $OUT/A-nfs-cold.csv"
done

echo "== results"
$SSH k3s-master "cat $OUT/A-local.csv; tail -n +2 $OUT/A-nfs-warm.csv; tail -n +2 $OUT/A-nfs-cold.csv"
echo STEP_A_DONE
