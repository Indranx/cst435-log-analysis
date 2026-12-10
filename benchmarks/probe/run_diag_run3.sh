#!/usr/bin/env bash
# Run 3 root-cause diagnostics (2026-12-08). Runs on the master VM from /tmp/diag (scripts copied there).
# Python and Spark never run concurrently. Output: /tmp/diag/diag.log
set -u
D=/tmp/diag
IMG=indranx/log-pyspark:v4
mkdir -p $D/ev $D/out && chmod -R 777 $D
cd $D
cat /shared/datasets/2x.log /shared/datasets/8x.log > /dev/null
spark() {
  docker run --rm --user 185 -v /shared:/shared -v $D:/diag $IMG /opt/spark/bin/spark-submit \
    --master "local[*]" --driver-memory 4g --conf spark.sql.shuffle.partitions=16 --conf spark.jars.ivy=/tmp/ivy \
    --conf spark.ui.enabled=false "$@" 2>&1 | grep -E "^\[phase\]|^\[bench\]|^COL|Exception|Error" | head -40
}
for ds in 2x 8x; do
  echo "== PY phases $ds"
  python3 diag_run3_py_phases.py --dataset $ds --runs 1 --warmup 0 --results-csv $D/py.csv --experiment DIAG
done
for ds in 2x 8x; do
  echo "== SPARK local phases $ds"
  spark --conf spark.eventLog.enabled=true --conf spark.eventLog.dir=file:///diag/ev \
    local:///diag/diag_run3_spark_phases.py --input file:///shared/datasets/$ds.log --output file:///diag/out --tag DIAG_$ds
  echo "== SPARK event log $ds"
  python3 diag_eventlog.py "$(ls -t $D/ev/* | head -1)"
done
echo "== SPARK column cost 2x"
for v in c0 c1 c2 c3 c4 c5; do
  spark local:///diag/diag_run3_spark_columns.py $v file:///shared/datasets/2x.log
done
echo DIAG_DONE
