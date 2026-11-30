# log-api image.
# v1 (Phase 3, superseded): FastAPI service + spark-submit client. Driver had
#   only a toleration for the master's taint, which ALLOWS scheduling there
#   but doesn't PREFER it — the scheduler put the driver on a worker instead
#   (observed in Step 7 testing). Do not use v1.
# v2 (Phase 3, superseded): added spark.kubernetes.driver.node.selector...
#   for placement, but the toleration itself was set via
#   --conf spark.kubernetes.driver.tolerations[0].key=... — a config key
#   vanilla Spark 3.5.3 does not recognize at all (confirmed by decompiling
#   spark-kubernetes_2.12-3.5.3.jar: zero "toleration" references). Silently
#   ignored, so the node selector alone left the driver Pending forever
#   (no untainted node matches the selector, and master's taint was never
#   actually tolerated). Do not use v2.
# v3 (Phase 3): toleration now comes from a baked-in pod template file
#   (app/api/pod-templates/driver-template.yaml), the only mechanism vanilla
#   Spark-on-K8s actually supports for this. Paired with the node selector,
#   the driver lands on master as specs.md intends.
# v4 (Phase 4): real status_codes submission + PVC mounts for driver/executors.
# v5 (Phase 5): 5 analyses submittable; real GET /results (pyarrow added).
# v6 (Phase 5): /results row cap 1000 -> 5000 (traffic_over_time has 1,369 rows).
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
# pod-templates/ comes along under the same COPY, ending up readable by
# spark-submit at /opt/api/app/api/pod-templates/driver-template.yaml
# (see spark_submit.py's DRIVER_POD_TEMPLATE constant).
WORKDIR /opt/api
COPY app/api/ /opt/api/app/api/
RUN touch /opt/api/app/__init__.py

ENV PYTHONPATH=/opt/api
EXPOSE 8000

USER 185

CMD ["python3", "-m", "uvicorn", "app.api.main:app", "--host", "0.0.0.0", "--port", "8000"]
