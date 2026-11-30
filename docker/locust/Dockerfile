# log-locust image.
# v1 (Phase 8): first version. Thin python:3.11-slim base — unlike log-pyspark/
# log-api, Locust has no reason to share the apache/spark base (it never talks
# to spark-submit; it only sends HTTP requests to the API). Locust 2.46.1
# requires Python >=3.10, so 3.11 is a safe choice (tech-stack.md).
# v2 (Phase 8): locustfile.py now sends "Connection: close" per request — a
# real B4 dry-run finding, not cosmetic: a ClusterIP Service load-balances
# per TCP connection, and requests.Session's keep-alive was pinning most
# simulated users to whichever single API pod existed when their connection
# first opened, so CPU landed almost entirely on one pod instead of spreading
# across the replicas HPA added. See locustfile.py's docstring for the full
# finding. requirements.txt unchanged (locust==2.46.1).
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
