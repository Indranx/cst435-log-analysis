"""
FastAPI service.

Endpoints (see refs/fastapi.md for the full contract):
  POST /jobs              -> submit a Spark job (sparkpi or one of the 5 analyses), returns {job_id}
  GET  /jobs/{job_id}     -> poll driver pod status via the Kubernetes API
  GET  /healthz           -> liveness/readiness probe target
  GET  /results/{job_id}  -> rows from the job's Parquet output; ?format=summary
                              returns a computed summary

Stateless: no in-memory job registry. The driver pod IS the job record.
"""

from typing import Optional

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from . import k8s, results, spark_submit

# NOTE: apache/spark:3.5.3-python3 (this image's base, see docker/api/Dockerfile)
# ships Python 3.8.10, not 3.11 (tech-stack.md's "Python 3.11" row describes
# teammate k3d/local tooling, not this runtime — flagged for correction at
# sprint close). No PEP 604 `X | None` unions below; use typing.Optional.

app = FastAPI(title="log-analysis-api", version="0.5.0")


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
def get_results(job_id: str, format: Optional[str] = None) -> dict:
    """
    Reads a finished job's Parquet output from the shared results volume.

    Plain `def` (not async): it does blocking file I/O + CPU work, so FastAPI
    runs it in its threadpool instead of stalling the event loop.

    Default: rows as JSON (capped at results.MAX_ROWS).
    ?format=summary: a real reduction over the rows (counts, shares, peaks) -
    deliberately does work per request; it is the load path for Phase 7 HPA.

    job_id -> analysis via the driver pod's `analysis` label; if the pod has
    been cleaned up, fall back to scanning the results volume.
    """
    if format not in (None, "summary"):
        raise HTTPException(status_code=400, detail="format must be omitted or 'summary'")
    if not results.is_valid_job_id(job_id):
        raise HTTPException(status_code=404, detail=f"Unknown job '{job_id}'")

    analysis: Optional[str] = None
    info = k8s.get_driver_pod_info(job_id)
    if info is not None:
        if info["phase"] != "Succeeded":
            raise HTTPException(
                status_code=409,
                detail=f"Job {job_id} is {info['phase']}; results are available once it Succeeded",
            )
        analysis = info["analysis"]
        if analysis == "sparkpi":
            raise HTTPException(status_code=400, detail="sparkpi jobs produce no results")
    else:
        analysis = results.find_analysis_by_scan(job_id)
        if analysis is None:
            raise HTTPException(status_code=404, detail=f"No job or results found for '{job_id}'")

    if analysis not in results.ANALYSES:
        raise HTTPException(status_code=500, detail=f"Job {job_id} has unknown analysis label {analysis!r}")

    path = results.result_dir(analysis, job_id)
    if not results.is_complete(path):
        raise HTTPException(status_code=409, detail=f"Results for {job_id} are not fully written yet")

    rows = results.read_rows(path)
    if format == "summary":
        return {
            "job_id": job_id,
            "analysis": analysis,
            "row_count": len(rows),
            "summary": results.summarize(analysis, rows),
        }
    return {
        "job_id": job_id,
        "analysis": analysis,
        "row_count": len(rows),
        "truncated": len(rows) > results.MAX_ROWS,
        "rows": rows[: results.MAX_ROWS],
    }
