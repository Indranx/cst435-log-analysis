"""
spark-submit command builder + async launcher.

Phase 3 scope: only the SparkPi placeholder workload is wired up (see
the sprint plan Step 1). `analysis` and `dataset_size` are accepted and
recorded as pod labels now so the request/response contract doesn't change
when Phase 6 swaps in the real jobs/<analysis>.py entry points.

All Spark config values below come from ../../../report/anchors/specs.md
("Spark runtime configuration" table) — do not hand-edit without updating
that table too (see tech-stack.md locked-values rule).
"""

import asyncio
import uuid
from typing import List

# NOTE: apache/spark:3.5.3-python3 (this image's base, see docker/api/Dockerfile)
# ships Python 3.8.10, not 3.11 (tech-stack.md's "Python 3.11" row describes
# teammate k3d/local tooling, not this runtime — flagged for correction at
# sprint close). No bare `list[str]` generic subscripting below (PEP 585,
# 3.9+); use typing.List.

NAMESPACE = "log-analysis"
DRIVER_SERVICE_ACCOUNT = "spark-driver-sa"
SPARK_IMAGE = "indranx/log-pyspark:v4"

# Absolute path, NOT a bare "spark-submit" command: /opt/spark/bin is not on
# PATH in the apache/spark:3.5.3-python3 base image (confirmed by `which
# spark-submit` returning nothing inside the built log-api:v1 image — Phase 3
# Step 6 smoke test). asyncio.create_subprocess_exec does not do a shell
# PATH lookup the way a shell invocation would, so a bare command name here
# fails with FileNotFoundError every time, not just in ad-hoc testing.
SPARK_SUBMIT_BIN = "/opt/spark/bin/spark-submit"

# Baked into the image at this path by docker/api/Dockerfile. See the file
# itself for why a pod template is required (vanilla Spark has no --conf
# key for tolerations).
DRIVER_POD_TEMPLATE = "/opt/api/app/api/pod-templates/driver-template.yaml"

# In-cluster Kubernetes API endpoint (standard DNS name inside any pod).
K8S_MASTER = "k8s://https://kubernetes.default.svc"

# SparkPi ships inside the apache/spark:3.5.3-python3 base image that
# log-pyspark:v1 is built FROM — no app code required for this placeholder.
SPARKPI_JAR = "local:///opt/spark/examples/jars/spark-examples_2.12-3.5.3.jar"
SPARKPI_CLASS = "org.apache.spark.examples.SparkPi"
SPARKPI_ARG = "1000"  # number of Monte Carlo slices; keeps the job running ~10-20s


# Phase 4: real PySpark entry points baked into log-pyspark:v2 at this path.
SPARK_APP_DIR = "local:///opt/spark/app"

# analysis name -> job script (relative to SPARK_APP_DIR). "sparkpi" is the
# Phase 3 placeholder, kept as a smoke-test path for the benchmark harness.
PYSPARK_ANALYSES = {
    "status_codes": "jobs/status_codes.py",
    "popular_urls": "jobs/popular_urls.py",
    "traffic_over_time": "jobs/traffic_over_time.py",
    "http_methods": "jobs/http_methods.py",
    "data_transfer": "jobs/data_transfer.py",
}
SUPPORTED_ANALYSES = ["sparkpi"] + sorted(PYSPARK_ANALYSES)

# dataset_size -> file under the datasets PVC (mounted at DATASETS_MOUNT).
DATASET_FILES = {"1x": "1x.log", "2x": "2x.log", "4x": "4x.log", "8x": "8x.log"}
SUPPORTED_DATASET_SIZES = sorted(DATASET_FILES)

DATASETS_MOUNT = "/shared/datasets"
RESULTS_MOUNT = "/shared/results"


def new_job_id() -> str:
    """Pod-name-safe job id, e.g. 'log-analysis-3f9a2c1b8e'."""
    return f"log-analysis-{uuid.uuid4().hex[:10]}"


def _volume_confs() -> List[str]:
    """PVC mounts for BOTH driver and executors (executors read the data)."""
    confs: List[str] = []
    for role in ("driver", "executor"):
        for name, claim, path, ro in (
            ("datasets", "datasets-pvc", DATASETS_MOUNT, "true"),
            ("results", "results-pvc", RESULTS_MOUNT, "false"),
        ):
            base = f"spark.kubernetes.{role}.volumes.persistentVolumeClaim.{name}"
            confs += [
                "--conf", f"{base}.options.claimName={claim}",
                "--conf", f"{base}.mount.path={path}",
                "--conf", f"{base}.mount.readOnly={ro}",
            ]
    return confs


def build_spark_submit_argv(job_id: str, analysis: str, dataset_size: str) -> List[str]:
    """
    Builds the full spark-submit argv list. analysis="sparkpi" runs the
    placeholder; any key of PYSPARK_ANALYSES runs that PySpark job against
    DATASET_FILES[dataset_size]. Callers must validate both values first
    (main.py returns 400 on unsupported ones).

    job_id becomes both the Spark app --name and the driver pod name
    (spark.kubernetes.driver.pod.name), so the caller knows the pod to poll
    before spark-submit's subprocess has returned.
    """
    if analysis == "sparkpi":
        target = ["--class", SPARKPI_CLASS]
        payload = [SPARKPI_JAR, SPARKPI_ARG]
    else:
        target = []
        payload = [
            f"{SPARK_APP_DIR}/{PYSPARK_ANALYSES[analysis]}",
            "--input", f"file://{DATASETS_MOUNT}/{DATASET_FILES[dataset_size]}",
            "--output", f"file://{RESULTS_MOUNT}",
            "--job-id", job_id,
        ]

    return [
        SPARK_SUBMIT_BIN,
        "--master", K8S_MASTER,
        "--deploy-mode", "cluster",
        "--name", job_id,
        *target,
        "--conf", f"spark.kubernetes.namespace={NAMESPACE}",
        "--conf", f"spark.kubernetes.container.image={SPARK_IMAGE}",
        "--conf", f"spark.kubernetes.authenticate.driver.serviceAccountName={DRIVER_SERVICE_ACCOUNT}",
        "--conf", f"spark.kubernetes.driver.pod.name={job_id}",
        # Traceability labels — let `kubectl get pods -l job-id=...` find this run,
        # and record which placeholder analysis/dataset_size were requested.
        "--conf", "spark.kubernetes.driver.label.app=log-analysis",
        "--conf", f"spark.kubernetes.driver.label.job-id={job_id}",
        "--conf", f"spark.kubernetes.driver.label.analysis={analysis}",
        "--conf", f"spark.kubernetes.driver.label.dataset-size={dataset_size}",
        # Driver scheduling onto the tainted master (specs.md intent):
        # - podTemplateFile supplies the TOLERATION (allows scheduling there).
        #   Vanilla Spark 3.5.3 has NO --conf key for tolerations at all —
        #   confirmed by decompiling spark-kubernetes_2.12-3.5.3.jar; the
        #   `spark.kubernetes.driver.tolerations[0].key=...` flags specs.md
        #   originally listed are silently ignored. See
        #   app/api/pod-templates/driver-template.yaml for the full story.
        # - node.selector supplies the PLACEMENT (actually picks that node).
        #   This one IS natively supported; without it the toleration alone
        #   only lifts the restriction and the scheduler is still free to
        #   put the driver on an untainted worker (observed in Step 7
        #   testing before this fix — SparkPi landed on k3s-worker-1).
        "--conf", f"spark.kubernetes.driver.podTemplateFile={DRIVER_POD_TEMPLATE}",
        "--conf", "spark.kubernetes.driver.node.selector.node-role.kubernetes.io/control-plane=true",
        # Resource + Dynamic Allocation config — locked values from specs.md.
        "--conf", "spark.driver.memory=2g",
        "--conf", "spark.driver.cores=2",
        "--conf", "spark.executor.memory=1500m",
        "--conf", "spark.executor.cores=2",
        "--conf", "spark.kubernetes.executor.request.cores=1500m",
        "--conf", "spark.kubernetes.executor.limit.cores=2",
        "--conf", "spark.dynamicAllocation.enabled=true",
        "--conf", "spark.dynamicAllocation.shuffleTracking.enabled=true",
        "--conf", "spark.dynamicAllocation.minExecutors=1",
        "--conf", "spark.dynamicAllocation.initialExecutors=1",
        "--conf", "spark.dynamicAllocation.maxExecutors=4",
        "--conf", "spark.dynamicAllocation.executorIdleTimeout=60s",
        "--conf", "spark.sql.shuffle.partitions=16",
        *_volume_confs(),
        *payload,
    ]


async def submit_job(job_id: str, analysis: str, dataset_size: str) -> None:
    """
    Fires spark-submit as an async subprocess and returns as soon as the
    driver pod has been accepted by the Kubernetes API — NOT when the Spark
    job finishes. The driver pod itself is the job's lifecycle record from
    here on; the caller polls it via the Kubernetes API (see k8s.py).

    Uses asyncio.create_subprocess_exec (never subprocess.run) so a slow
    spark-submit (JVM bootstrap + cluster-mode submit handshake, ~10-20s)
    never blocks the event loop / serializes other API requests.

    cluster-mode spark-submit's own client process exits once the driver
    pod is created (it does not stay alive for the job's duration), so we
    drain it in a background task instead of leaving an unreaped/zombie
    process or an "exception never retrieved" asyncio warning.
    """
    argv = build_spark_submit_argv(job_id, analysis, dataset_size)
    process = await asyncio.create_subprocess_exec(
        *argv,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )

    async def _drain() -> None:
        stdout, stderr = await process.communicate()
        if process.returncode != 0:
            # spark-submit failed before/while creating the driver pod.
            # GET /jobs/{id} will then 404 from the Kubernetes API — that's
            # the visible signal to the client. Logged here for `kubectl
            # logs` on the API pod / local debugging.
            print(f"[spark-submit] job {job_id} exited {process.returncode}: "
                  f"{stderr.decode(errors='replace')[-2000:]}")

    asyncio.create_task(_drain())
