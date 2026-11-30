# log-pyspark image.
# v1 (Phase 2): thin base — Apache Spark 3.5.3 (Python) + our Python deps. No app code yet.
# v2 (Phase 4): COPYs app/spark/ to /opt/spark/app/ (jobs/, dependencies/, configs/).
#   Driver and executors both run this image, so the job script is referenced as
#   local:///opt/spark/app/jobs/<analysis>.py. The tree is baked in, so any new
#   job needs a new tag.
# v3 (Phase 5): adds popular_urls, traffic_over_time, http_methods,
#   data_transfer + dependencies/runner.py (shared job scaffolding).
# v4 (Phase 5): http_methods keeps only valid method tokens (drops garbled lines).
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

COPY app/spark/ /opt/spark/app/
RUN chmod -R a+rX /opt/spark/app

USER 185
WORKDIR /opt/spark/work-dir
