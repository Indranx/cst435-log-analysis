"""
Read side of the pipeline: locate a job's Parquet output on the shared results
volume and turn it into rows or a summary.

The API pod mounts results-pvc at /mnt/results (api-deployment.yaml); Spark
pods mount the same volume at /shared/results, so the layout below it is
<analysis>/<job_id>/*.parquet + _SUCCESS.

Python 3.8 runtime: typing.* generics only.
"""

import glob
import os
import re
from typing import Any, Callable, Dict, List, Optional

import pyarrow.parquet as pq

RESULTS_ROOT = os.environ.get("RESULTS_ROOT", "/mnt/results")

# Analyses that write Parquet (sparkpi writes nothing). Keep in step with
# spark_submit.PYSPARK_ANALYSES.
ANALYSES = [
    "status_codes",
    "popular_urls",
    "traffic_over_time",
    "http_methods",
    "data_transfer",
]

# job ids come from spark_submit.new_job_id(); anything else never reaches the
# filesystem (the id is joined into a path below).
JOB_ID_RE = re.compile(r"^log-analysis-[0-9a-f]{10}$")

# traffic_over_time on the full dataset has 1,369 hourly rows (found in Phase 5
# cluster testing), so the cap must sit above that; popular_urls etc. are tiny.
MAX_ROWS = 5000

Row = Dict[str, Any]


def is_valid_job_id(job_id: str) -> bool:
    return JOB_ID_RE.match(job_id) is not None


def find_analysis_by_scan(job_id: str) -> Optional[str]:
    """Fallback when the driver pod is gone: look for <analysis>/<job_id>/."""
    for analysis in ANALYSES:
        if os.path.isdir(os.path.join(RESULTS_ROOT, analysis, job_id)):
            return analysis
    return None


def result_dir(analysis: str, job_id: str) -> str:
    return os.path.join(RESULTS_ROOT, analysis, job_id)


def is_complete(path: str) -> bool:
    """_SUCCESS is written only after every task committed."""
    return os.path.isfile(os.path.join(path, "_SUCCESS"))


def read_rows(path: str) -> List[Row]:
    files = sorted(glob.glob(os.path.join(path, "*.parquet")))
    if not files:
        return []
    rows: List[Row] = []
    for f in files:
        rows.extend(pq.read_table(f).to_pylist())
    return rows


# ---- summaries: real reductions over the result rows ----------------------

def _summ_status_codes(rows: List[Row]) -> Dict[str, Any]:
    total = sum(r["count"] for r in rows)
    classes: Dict[str, int] = {}
    for r in rows:
        key = str(r["status"] // 100) + "xx"
        classes[key] = classes.get(key, 0) + r["count"]
    top = max(rows, key=lambda r: r["count"])
    errors = classes.get("4xx", 0) + classes.get("5xx", 0)
    return {
        "total_requests": total,
        "distinct_status_codes": len(rows),
        "most_common_status": top["status"],
        "most_common_share": round(top["count"] / total, 4) if total else 0.0,
        "by_class": classes,
        "error_rate": round(errors / total, 4) if total else 0.0,
    }


def _summ_popular_urls(rows: List[Row]) -> Dict[str, Any]:
    total = sum(r["count"] for r in rows)
    ranked = sorted(rows, key=lambda r: r["count"], reverse=True)
    top10 = ranked[:10]
    return {
        "urls_listed": len(rows),
        "requests_in_listed_urls": total,
        "top_url": ranked[0]["url"],
        "top_url_requests": ranked[0]["count"],
        "top10_share_of_listed": round(sum(r["count"] for r in top10) / total, 4) if total else 0.0,
        "top10": top10,
    }


def _summ_traffic_over_time(rows: List[Row]) -> Dict[str, Any]:
    total = sum(r["count"] for r in rows)
    peak = max(rows, key=lambda r: r["count"])
    busiest_hour_of_day: Dict[int, int] = {}
    for r in rows:
        h = r["hour"].hour
        busiest_hour_of_day[h] = busiest_hour_of_day.get(h, 0) + r["count"]
    top_hod = max(busiest_hour_of_day.items(), key=lambda kv: kv[1])
    return {
        "hours_with_traffic": len(rows),
        "total_requests": total,
        "first_hour": min(r["hour"] for r in rows).isoformat(),
        "last_hour": max(r["hour"] for r in rows).isoformat(),
        "peak_hour": peak["hour"].isoformat(),
        "peak_hour_requests": peak["count"],
        "avg_requests_per_active_hour": round(total / len(rows), 1),
        "busiest_hour_of_day_utc": top_hod[0],
    }


def _summ_http_methods(rows: List[Row]) -> Dict[str, Any]:
    total = sum(r["count"] for r in rows)
    top = max(rows, key=lambda r: r["count"])
    return {
        "total_requests": total,
        "distinct_methods": len(rows),
        "dominant_method": top["method"],
        "dominant_share": round(top["count"] / total, 4) if total else 0.0,
        "counts": {r["method"]: r["count"] for r in rows},
    }


def _summ_data_transfer(rows: List[Row]) -> Dict[str, Any]:
    requests = sum(r["requests"] for r in rows)
    total_bytes = sum(r["total_bytes"] or 0 for r in rows)
    top = max(rows, key=lambda r: r["total_bytes"] or 0)
    return {
        "total_requests": requests,
        "total_bytes": total_bytes,
        "total_gb": round(total_bytes / 1024 ** 3, 3),
        "avg_bytes_per_request": round(total_bytes / requests, 1) if requests else 0.0,
        "status_with_most_bytes": top["status"],
        "status_with_most_bytes_share": round((top["total_bytes"] or 0) / total_bytes, 4) if total_bytes else 0.0,
    }


SUMMARIZERS: Dict[str, Callable[[List[Row]], Dict[str, Any]]] = {
    "status_codes": _summ_status_codes,
    "popular_urls": _summ_popular_urls,
    "traffic_over_time": _summ_traffic_over_time,
    "http_methods": _summ_http_methods,
    "data_transfer": _summ_data_transfer,
}


def summarize(analysis: str, rows: List[Row]) -> Dict[str, Any]:
    if not rows:
        return {"note": "result is empty"}
    return SUMMARIZERS[analysis](rows)
