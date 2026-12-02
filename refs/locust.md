# locust — current state

**Owns:** the Locust load-testing harness for the Phase 7 HPA demo. Replaces
`manifests/api-load-job.yaml` (kept but marked superseded) as the real load source.
**Key files:** `../docker/locust/{Dockerfile,requirements.txt}`, `../app/locust/locustfile.py`,
`../manifests/locust-{deployment,service,nodeport}.yaml`, `../app/demos/locust_hpa_demo.sh`.

## How it works now

**Phase 8 done and verified end-to-end.** Image `indranx/log-locust:v2`, deployed as
`log-locust` in the `log-analysis` namespace, always running (not a one-shot Job) in its
default web-UI mode on `:8089`.

- `locustfile.py` defines one `HttpUser` with one task: `GET /results/<job_id>?format=summary`
  against a known Phase 6 result (`log-analysis-f7cb0a8a1b`, `popular_urls`/8x). Same load
  path Phase 7 chose and for the same reason — it's a real Parquet read + per-request
  aggregation inside the API pod, so CPU cost lands on the API, not Spark.
- `locust-deployment.yaml`'s `--host` is the API Service's literal **ClusterIP**
  (`10.43.102.219` as of Phase 8 close), not its DNS name — see the Contracts section below,
  this is load-bearing, not a style choice.
- The web UI (`:8089`) is reachable in-cluster and via NodePort `30081` from any cluster
  node, but **not directly from the Windows host** (same VMware LAN Segment limitation as
  the API's NodePort `30080` — confirmed Phase 8 Step B3). View/record it via an SSH tunnel
  from the host: `ssh -L 8089:192.168.50.10:30081 k3s-master`, then browse
  `http://localhost:8089`.
- `app/demos/locust_hpa_demo.sh` drives the swarm via Locust's own REST API
  (`POST /swarm`, `GET /stop` — note `/stop` only accepts GET, confirmed directly), samples
  the HPA/replica count into a CSV, and never applies/deletes the Locust Deployment itself
  (it's always running). Tunables (`USER_COUNT=20`, `SPAWN_RATE=5`) are measured against the
  real cluster, not guessed — see the script's header comment and the sprint plan's B4/B5
  record for the full numbers.

## Contracts / invariants

- **`--host` MUST be the ClusterIP, not the Service DNS name.** Real Phase 8 finding: once
  `locustfile.py` sends `Connection: close` per request (needed for the load-distribution
  fix below), every request opens a fresh TCP connection, and a fresh connection means a
  fresh DNS lookup. Measured directly inside the Locust pod: resolving
  `log-analysis-api.log-analysis.svc.cluster.local` took ~2000ms on 4 of 5 lookups — this
  alone turned 60 users into ~6 RPS with multi-second response times. This is the *same
  root-cause class* as Phase 7's busybox/wget DNS finding, recurring through a
  different client. Using the ClusterIP directly skips DNS while keeping per-connection load
  balancing (iptables DNAT operates on the destination address, not how the client obtained
  it). **Caveat:** ClusterIPs are stable only for the Service's lifetime — if
  `log-analysis-api`'s Service is ever deleted and recreated, re-check the IP
  (`kubectl -n log-analysis get svc log-analysis-api -o jsonpath='{.spec.clusterIP}'`) and
  update `locust-deployment.yaml`.
- **`locustfile.py` sends `Connection: close` on every request (v2, not v1).** Real Phase 8
  finding: a `ClusterIP` Service load-balances per TCP *connection*; `requests.Session`'s
  default keep-alive pinned most simulated users to whichever single API pod existed when
  their connection first opened, so CPU landed almost entirely on one pod (~392m) while two
  freshly-scaled-up pods sat idle (~2m) — the HPA's *average*-CPU target still triggered
  correctly, but the evidence of balanced load would have been misleading. Fixed by closing
  the connection after every request so each one gets freshly load-balanced. Trade-off:
  lower achievable RPS per user (every request pays a fresh handshake) — compensated by
  raising `USER_COUNT`, not by reverting the fix.
- **`locustfile.py` is baked into the image** (`COPY app/locust/` in the Dockerfile) — any
  change to it needs a `log-locust` rebuild/bump (Phase 8: v1→v2), unlike `--host` and the
  swarm tunables, which are runtime args/API calls and need no rebuild.
- **Locust's REST control API only accepts `GET /stop`, not `POST /stop`** (confirmed
  directly: `POST /stop` returns `405 Method Not Allowed`). `POST /swarm` to start is
  correct as documented.
- **No ServiceAccount, no PVC mounts.** Locust only makes HTTP calls to the API's `:80`
  Service port — it never touches the Kubernetes API or the shared datasets/results PVCs
  directly, unlike `api-sa`/`spark-driver-sa` (see `fastapi.md`).
- **CPU request kept small** (100m request / 300m limit, `locust-deployment.yaml`) so the
  Locust pod itself doesn't compete with API replicas for worker CPU during the demo — same
  reasoning as the project notes' "don't run load demos during a Spark job" note, applied to
  Locust's own footprint too.

## Known issues / watch items

- **`manifests/api-load-job.yaml` (Phase 7's busybox loader) is kept, not deleted**, marked
  "SUPERSEDED" in its own header comment — it's the exact artifact the archived Phase 7 demo
  and its screenshots (`report/figures/phase7/`) were captured against. Do not reference it
  from any new manifest or demo script; use the Locust harness instead.
- **The API's own `stderr[-2000:]` truncation** (`app/api/spark_submit.py`) made the Phase 8
  A3 RBAC dry-run's real error message undiagnosable from deployed pod logs alone (every
  truncated message cut off at the identical point in a generic fabric8/okhttp stack trace,
  regardless of which resource/verb actually failed). Worked around by exec'ing into the API
  pod and running `spark-submit` manually with full output — the truncation logic itself was
  not changed, since that's a separate fix outside Phase 8's scope.
- **100 users is untested** — Phase 8 only verified 20 and 60 simulated users. If a future
  benchmark (Phase 9) needs heavier sustained load, re-measure RPS/CPU-per-pod rather than
  assuming linear scaling from these two data points.
- **The `log-locust` Deployment can end up scaled to 0 replicas unexpectedly** — observed
  directly (2026-12-01, during/after Phase 9's cluster topology work): `kubectl get
  deployment log-locust` showed `0/0` with a `ScalingReplicaSet ... to 0 from 1` event, no
  pod running, Service/NodePort objects still present (so a connection attempt hangs/returns
  empty rather than a clean "connection refused" — easy to misread as a networking problem).
  Cause not confirmed (likely incidental to Phase 9's cordon/taint toggling, not a Locust bug
  itself). **Before any demo or sharing session, check it's actually running first:**
  `kubectl -n log-analysis get deployment log-locust` (expect `1/1`); if `0/0`,
  `kubectl -n log-analysis scale deployment log-locust --replicas=1` and wait for rollout.
- **Sharing the Locust UI with someone outside the cluster's VM network** (a teammate, not
  just the Windows host) works over Tailscale, but `localhost` in the browser always means
  the *viewer's own machine* — Tailscale does not redirect that. The viewer must open the
  **sharing machine's own Tailscale IP** (e.g. `http://100.x.y.z:8089`), found via `tailscale
  status` on the sharing machine. The SSH tunnel feeding that port
  (`ssh -L 8089:192.168.50.10:30081 k3s-master`, run on the Windows host) binds to loopback
  only by default, which blocks everyone but the local machine itself — either bind it
  explicitly (`ssh -L 0.0.0.0:8089:...`) plus allow it through Windows Firewall, or (cleaner)
  leave the tunnel on loopback and run `tailscale serve --bg 8089` on the Windows host, which
  gives a proper tailnet HTTPS URL without manual firewall/bind-address work.
