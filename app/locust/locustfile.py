"""
Locust load generator for the Phase 7/8 HPA demo.

Target: GET /results/{job_id}?format=summary — chosen for the same reason as
Phase 7's busybox dry-run loader (manifests/api-load-job.yaml, now superseded
by this file): it performs a real Parquet read + per-request aggregation
*inside the API pod* (app/api/results.py's SUMMARIZERS), so load lands on the
API's CPU, not on Spark. POST /jobs would spawn real Spark jobs and load the
workers instead (wrong bottleneck); GET /healthz is too cheap to push CPU
past the HPA's ~120m/pod trigger (60% of the 200m request, api-deployment.yaml).

job_id is hardcoded to a known-good Phase 6 result (popular_urls, 8x dataset —
100 rows, confirmed non-trivial aggregation). If this result directory is ever
cleaned up under /shared/results/, swap in another existing job id (see
the project notes' note on this same caveat for the Phase 7 artifact this replaces).

--host is supplied at runtime (locust-deployment.yaml), not hardcoded here, so
the same image works against the in-cluster Service DNS name without a rebuild.
"""

from locust import HttpUser, task, between

# A Phase 6 popular_urls/8x result, verified present at Phase 8 planning time
# (2026-12-01): 100 rows, ~19.6M requests counted across the top-100 URLs.
LOAD_TARGET_JOB_ID = "log-analysis-f7cb0a8a1b"


class ApiResultsUser(HttpUser):
    # Short wait so a modest number of simulated users drives real concurrent
    # load; tuned empirically in Phase 8 Step B4 against the actual cluster,
    # not guessed — see the sprint plan's dry-run note for the value that
    # worked and why.
    wait_time = between(0.1, 0.3)

    @task
    def get_results_summary(self):
        self.client.get(f"/results/{LOAD_TARGET_JOB_ID}?format=summary")
