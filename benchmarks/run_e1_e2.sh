#!/usr/bin/env bash
# E1 then E2 on the master VM (sequential, never concurrent: they compete for the same 4 vCPU).
cd /home/k3sadmin/cst435/coding/benchmarks || exit 1
R=results
for ds in 1x 2x 4x 8x; do
  python3 sequential/sequential_status_codes.py --dataset $ds --runs 5 --warmup 1 --results-csv $R/E1.csv
done
bash spark_local/local_runner.sh $R/E2.csv 1x 2x 4x 8x
echo ALL_E1_E2_DONE
