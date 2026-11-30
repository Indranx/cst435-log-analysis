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

v2 finding (Phase 8 B4 dry-run): a ClusterIP Service load-balances per TCP
CONNECTION (iptables picks a backend pod when the connection opens), not per
HTTP request. requests.Session (what HttpUser uses) keeps a connection alive
and reuses it, so most simulated users stayed pinned to whichever single pod
existed when their connection first opened — observed directly: one pod
carried ~392m CPU while the other two sat near idle (~2m) during a real HPA
scale-up. Fix: send "Connection: close" on every request so each one opens a
fresh connection and gets re-load-balanced. Trade-off: Locust's reported RPS
drops a bit per user (every request pays a fresh handshake) - that's the
realistic per-request-balanced picture, not a loss of correctness.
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
        # Connection: close (v2 fix, see module docstring) - forces a fresh
        # TCP connection per request so Kubernetes' per-connection load
        # balancing actually spreads requests across all current API pods,
        # including ones HPA just added, instead of pinning to whichever pod
        # existed when a kept-alive connection first opened.
        self.client.get(
            f"/results/{LOAD_TARGET_JOB_ID}?format=summary",
            headers={"Connection": "close"},
        )
