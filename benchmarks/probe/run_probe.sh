cd /tmp/probe
cat /shared/datasets/2x.log > /dev/null
for v in loop parse ts_strptime ts_fast regex sess_list sess_array; do python3 probe_py.py $v /shared/datasets/2x.log; done
for v in count parse ts regex sess; do
  docker run --rm --user 185 -v /shared:/shared -v /tmp/probe:/probe:ro indranx/log-pyspark:v4 /opt/spark/bin/spark-submit \
    --master "local[*]" --driver-memory 4g --conf spark.sql.shuffle.partitions=16 --conf spark.jars.ivy=/tmp/ivy \
    --conf spark.ui.enabled=false local:///probe/probe_spark.py $v file:///shared/datasets/2x.log 2>&1 | grep -E "^SP|Error|Exception" | head -5
done
echo PROBE_DONE
