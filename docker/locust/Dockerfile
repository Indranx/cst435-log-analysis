# log-locust image.
# v1 (Phase 8): first version. Thin python:3.11-slim base — unlike log-pyspark/
# log-api, Locust has no reason to share the apache/spark base (it never talks
# to spark-submit; it only sends HTTP requests to the API). Locust 2.46.1
# requires Python >=3.10, so 3.11 is a safe choice (tech-stack.md).
#
# Build context is the repo root (coding/):
#   docker build -t <user>/log-locust:v1 -f docker/locust/Dockerfile .
#
# Runs as a non-root UID (1000) by convention; unlike log-api/log-pyspark it
# never touches the NFS-backed PVCs (no UID-185 requirement).
FROM python:3.11-slim

COPY docker/locust/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
 && rm /tmp/requirements.txt \
 && useradd --create-home --uid 1000 locust

WORKDIR /opt/locust
COPY app/locust/ /opt/locust/

USER 1000

EXPOSE 8089

# No ENTRYPOINT/CMD args baked in — the Deployment manifest supplies --host,
# --locustfile, and web-UI-vs-headless mode, so the same image works for both
# the interactive demo and (later, if needed) a headless CI-style run.
ENTRYPOINT ["locust", "-f", "/opt/locust/locustfile.py"]
