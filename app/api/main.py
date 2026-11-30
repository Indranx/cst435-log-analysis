"""
FastAPI service — Phase 3 skeleton.

Endpoints (see refs/fastapi.md for the full contract):
  POST /jobs              -> submit a Spark job (sparkpi | status_codes), returns {job_id}
  GET  /jobs/{job_id}     -> poll driver pod status via the Kubernetes API
  GET  /healthz           -> liveness/readiness probe target
  GET  /results/{job_id}  -> 501 Not Implemented (deferred to Phase 6: needs real
                              analysis output on NFS)

Stateless: no in-memory job registry. The driver pod IS the job record.
"""

from typing import Optional

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from . import k8s, spark_submit

# NOTE: apache/spark:3.5.3-python3 (this image's base, see docker/api/Dockerfile)
# ships Python 3.8.10, not 3.11 (tech-stack.md's "Python 3.11" row describes
# teammate k3d/local tooling, not this runtime — flagged for correction at
# sprint close). No PEP 604 `X | None` unions below; use typing.Optional.

app = FastAPI(title="log-analysis-api", version="0.4.0")


class JobRequest(BaseModel):
    analysis: str
    dataset_size: str


class JobSubmitResponse(BaseModel):
    job_id: str


class JobStatusResponse(BaseModel):
    job_id: str
    phase: str
    node: Optional[str] = None
    reason: Optional[str] = None
    message: Optional[str] = None


@app.get("/healthz")
async def healthz() -> dict:
    return {"status": "ok"}


@app.post("/jobs", response_model=JobSubmitResponse, status_code=202)
async def create_job(request: JobRequest) -> JobSubmitResponse:
    """
    Accepts an analysis request and shells out to spark-submit. Returns the
    job id (= driver pod name) immediately — spark-submit runs in the
    background (see spark_submit.py) and the driver pod can take 10-20s to
    appear. The client is expected to poll GET /jobs/{job_id}.
    """
    if request.analysis not in spark_submit.SUPPORTED_ANALYSES:
        raise HTTPException(
            status_code=400,
            detail=f"Unsupported analysis '{request.analysis}'. "
                   f"Supported: {spark_submit.SUPPORTED_ANALYSES}",
        )
    if request.dataset_size not in spark_submit.SUPPORTED_DATASET_SIZES:
        raise HTTPException(
            status_code=400,
            detail=f"Unsupported dataset_size '{request.dataset_size}'. "
                   f"Supported: {spark_submit.SUPPORTED_DATASET_SIZES}",
        )
    job_id = spark_submit.new_job_id()
    await spark_submit.submit_job(
        job_id=job_id,
        analysis=request.analysis,
        dataset_size=request.dataset_size,
    )
    return JobSubmitResponse(job_id=job_id)


@app.get("/jobs/{job_id}", response_model=JobStatusResponse)
async def get_job(job_id: str) -> JobStatusResponse:
    """
    Polls the driver pod's status. A pod that doesn't exist yet is reported
    as phase "Submitted" rather than a bare 404 — spark-submit creating the
    driver pod is an expected, visible stage of the job lifecycle, not an
    error (see refs/fastapi.md).
    """
    detail = k8s.get_driver_pod_detail(job_id)
    if detail is None:
        return JobStatusResponse(job_id=job_id, phase="Submitted")
    return JobStatusResponse(job_id=job_id, **detail)


@app.get("/results/{job_id}")
async def get_results(job_id: str, format: Optional[str] = None):
    """
    Deferred to Phase 6 — needs a real analysis job writing Parquet to NFS
    before this can read anything back. Stubbed as 501 so Phase 3's
    end-to-end smoke test can confirm the route exists and fails loudly
    (not silently) rather than 404-ing as if it were never built.
    """
    raise HTTPException(
        status_code=501,
        detail=(
            f"GET /results/{job_id} (format={format!r}) is not implemented yet. "
            "Deferred to Phase 6 (real analyses) / Phase 7 (summary aggregation "
            "endpoint for Locust/HPA load) — see the sprint plan history."
        ),
    )
