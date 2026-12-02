#!/usr/bin/env bash
# E1 then E2 for popular_urls (sequential, never concurrent).
cd /home/k3sadmin/cst435/coding/benchmarks || exit 1
R=results
for ds in 1x 2x 4x 8x; do
  python3 sequential/sequential_popular_urls.py --dataset $ds --runs 5 --warmup 1 --results-csv $R/E1_pu.csv
done
bash spark_local/local_runner.sh $R/E2_pu.csv 1x 2x 4x 8x
echo ALL_E1_E2_PU_DONE
