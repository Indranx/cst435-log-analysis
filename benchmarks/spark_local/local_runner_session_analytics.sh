#!/usr/bin/env bash
# E8 - Spark local mode on the master VM host (single JVM, local[*], no K8s).
# session_analytics workload (second set, parallel to E2/local_runner.sh's popular_urls).
# One spark-submit (inside the pinned log-pyspark image) per run; 1 warm-up + 5 measured.
# Usage: local_runner_session_analytics.sh <results.csv> [dataset...]   (default: 1x 2x 4x 8x)
set -u
CSV=${1:?results csv}; shift
DATASETS=${*:-1x 2x 4x 8x}
IMAGE=indranx/log-pyspark:v4
[ -f "$CSV" ] || echo "experiment,dataset,run_idx,elapsed_sec,status,records,timestamp" > "$CSV"
for ds in $DATASETS; do
  for i in 0 1 2 3 4 5; do
    tag="E8_${ds}_${i}"
    out=$(docker run --rm --user 185 -v /shared:/shared "$IMAGE" /opt/spark/bin/spark-submit \
      --master "local[*]" --driver-memory 4g \
      --conf spark.sql.shuffle.partitions=16 --conf spark.jars.ivy=/tmp/ivy --conf spark.ui.enabled=false \
      local:///shared/results/_bench/bench_session_analytics.py \
      --input "file:///shared/datasets/${ds}.log" --output file:///shared/results/_bench/out --tag "$tag" 2>&1)
    line=$(echo "$out" | grep '^\[bench\]' | tail -1)
    el=$(echo "$line" | sed -n 's/.*elapsed_sec=\([0-9.]*\).*/\1/p')
    n=$(echo "$line" | sed -n 's/.*records=\([0-9]*\).*/\1/p')
    if [ -z "$el" ]; then st=failed; el=NaN; n=0; else st=ok; [ "$i" = 0 ] && st=warmup; fi
    echo "E8,$ds,$i,$el,$st,$n,$(date +%Y-%m-%dT%H:%M:%S)" >> "$CSV"
    echo "E8 $ds run=$i elapsed=$el status=$st"
    sudo rm -rf "/shared/results/_bench/out/$tag"
  done
done
