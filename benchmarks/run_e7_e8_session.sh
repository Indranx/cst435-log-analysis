#!/usr/bin/env bash
# E7 then E8 for session_analytics (sequential, never concurrent).
# Mirrors run_e1_e2_pu.sh for the second (E7-E12) workload set.
# Usage: run_e7_e8.sh [dataset...]   (default: 1x 2x 4x 8x)
cd /home/k3sadmin/cst435/coding/benchmarks || exit 1
R=results
DATASETS=${*:-1x 2x 4x 8x}
for ds in $DATASETS; do
  python3 sequential/sequential_session_analytics.py --dataset $ds --runs 5 --warmup 1 --results-csv $R/E7.csv
done
bash spark_local/local_runner_session_analytics.sh $R/E8.csv $DATASETS
echo ALL_E7_E8_SESSION_DONE
