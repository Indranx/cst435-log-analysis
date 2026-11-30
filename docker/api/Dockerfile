# log-api image.
# v1 (Phase 3): FastAPI service + spark-submit client.
#
# FROM apache/spark:3.5.3-python3 (not python:3.11-slim) — see the sprint plan
# Step 2 decision: sharing the base with log-pyspark guarantees the spark-submit
# client here and the Spark driver/executors it launches are the same version
# (3.5.3), eliminating the most common Spark-on-K8s footgun (client/server
# version drift). Image is larger (~1 GB) but correctness wins over size here.
#
# Build context is the repo root (coding/):
#   docker build -t <user>/log-api:v1 -f docker/api/Dockerfile .
#
# Runs as UID 185 (Apache Spark's non-root default) so NFS mounts (owned by
# 185) are readable/writable without extra fsGroup juggling.
FROM apache/spark:3.5.3-python3

USER root

COPY docker/api/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
 && rm /tmp/requirements.txt

# Preserve the app/api/ package structure (main.py uses relative imports:
# `from . import k8s, spark_submit`) so uvicorn can load it as a module.
WORKDIR /opt/api
COPY app/api/ /opt/api/app/api/
RUN touch /opt/api/app/__init__.py

ENV PYTHONPATH=/opt/api
EXPOSE 8000

USER 185

CMD ["python3", "-m", "uvicorn", "app.api.main:app", "--host", "0.0.0.0", "--port", "8000"]
