# log-pyspark image.
# v1 (Phase 2): thin base — Apache Spark 3.5.3 (Python) + our Python deps. No app code yet.
# v2+ (Phase 6): will COPY in app/spark/ for the five analysis jobs.
#
# Build context is the repo root (coding/):
#   docker build -t <user>/log-pyspark:v1 -f docker/spark/Dockerfile .
#
# Runs as UID 185 (Apache Spark's non-root default). NFS files must be readable by 185.
FROM apache/spark:3.5.3-python3

USER root

# Minimal runtime deps for Spark + Parquet I/O.
# Pinned PySpark matches the base (Spark 3.5.3) so spark-submit + driver versions agree.
COPY docker/spark/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
 && rm /tmp/requirements.txt

USER 185
WORKDIR /opt/spark/work-dir
