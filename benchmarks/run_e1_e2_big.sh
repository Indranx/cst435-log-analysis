#!/usr/bin/env bash
# E1 then E2 for the 16x / 32x datasets (appends to results/E1.csv, E2.csv).
# Sequential, never concurrent with the cluster runs: they share master's 4 vCPU.
cd /home/k3sadmin/cst435/coding/benchmarks || exit 1
R=results
for ds in 16x 32x; do
  python3 sequential/sequential_popular_urls.py --dataset $ds --runs 5 --warmup 1 --results-csv $R/E1.csv
done
bash spark_local/local_runner.sh $R/E2.csv 16x 32x
echo ALL_E1_E2_BIG_DONE
