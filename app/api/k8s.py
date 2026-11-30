"""
Thin wrapper around the Kubernetes API for reading driver pod status.

No in-memory job registry (see refs/fastapi.md invariant: API pods are
stateless). The driver pod itself — found by its name, which we control via
spark.kubernetes.driver.pod.name — IS the job record.
"""

from typing import Optional

from kubernetes import client, config

NAMESPACE = "log-analysis"

# NOTE: the apache/spark:3.5.3-python3 base image (which log-api:v1 is built
# FROM, see docker/api/Dockerfile) ships Python 3.8.10, NOT the 3.11 recorded
# in tech-stack.md. That row describes the teammates' k3d/local tooling
# Python, not this image's runtime. Flagged for a tech-stack.md correction at
# sprint close (the sprint plan Step 8). Until then: no PEP 604 `X | None`
# unions or bare-generic `list[str]`/`dict[str, ...]` subscripting anywhere
# in app/api/ — use typing.Optional / typing.List / typing.Dict instead.
_core_v1: Optional[client.CoreV1Api] = None


def _get_core_v1() -> client.CoreV1Api:
    """
    Lazy singleton. Loads in-cluster config (the ServiceAccount token /
    CA cert projected into the pod at the standard path) on first use —
    not at import time, so unit tests/local dev can import this module
    without a cluster present.
    """
    global _core_v1
    if _core_v1 is None:
        config.load_incluster_config()
        _core_v1 = client.CoreV1Api()
    return _core_v1


def get_driver_pod_phase(job_id: str) -> Optional[str]:
    """
    Returns the driver pod's phase (Pending/Running/Succeeded/Failed/
    Unknown), or None if the pod doesn't exist yet.

    None is expected and NORMAL right after POST /jobs — spark-submit can
    take 10-20s to create the driver pod (see refs/fastapi.md). The caller
    (main.py) maps None to a "Submitted" status rather than a bare 404, so
    a client polling immediately after submission sees a coherent job
    lifecycle instead of a transient error.
    """
    core_v1 = _get_core_v1()
    try:
        pod = core_v1.read_namespaced_pod(name=job_id, namespace=NAMESPACE)
    except client.ApiException as exc:
        if exc.status == 404:
            return None
        raise
    return pod.status.phase


def get_driver_pod_info(job_id: str) -> Optional[dict]:
    """
    Phase + `analysis` label of the driver pod, or None if the pod is gone.
    Used by GET /results to map job_id -> analysis -> Parquet directory.
    """
    core_v1 = _get_core_v1()
    try:
        pod = core_v1.read_namespaced_pod(name=job_id, namespace=NAMESPACE)
    except client.ApiException as exc:
        if exc.status == 404:
            return None
        raise
    labels = pod.metadata.labels or {}
    return {"phase": pod.status.phase, "analysis": labels.get("analysis")}


def get_driver_pod_detail(job_id: str) -> Optional[dict]:
    """
    Richer status for GET /jobs/{id}: phase + container-level reason if the
    pod failed to schedule or crashed (so a scheduling failure is visible,
    not a silent timeout — see refs/fastapi.md known issue).
    """
    core_v1 = _get_core_v1()
    try:
        pod = core_v1.read_namespaced_pod(name=job_id, namespace=NAMESPACE)
    except client.ApiException as exc:
        if exc.status == 404:
            return None
        raise

    detail: dict = {
        "phase": pod.status.phase,
        "node": pod.spec.node_name,
    }

    # Surface the most useful "why" when the pod isn't simply Running/Succeeded.
    conditions = pod.status.conditions or []
    for cond in conditions:
        if cond.status != "True" and cond.reason:
            detail["reason"] = cond.reason
            detail["message"] = cond.message
            break

    container_statuses = pod.status.container_statuses or []
    for cs in container_statuses:
        if cs.state and cs.state.waiting:
            detail["reason"] = cs.state.waiting.reason
            detail["message"] = cs.state.waiting.message
        elif cs.state and cs.state.terminated and cs.state.terminated.exit_code != 0:
            detail["reason"] = cs.state.terminated.reason
            detail["message"] = cs.state.terminated.message

    return detail
