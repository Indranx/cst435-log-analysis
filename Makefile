# Makefile — common commands
# Populated per phase. `make help` lists what's live now.

# --- Configuration ---
DOCKER_HUB_USER ?= change-me
VERSION         ?= v1
NAMESPACE       ?= log-analysis

# --- Images ---
IMAGE_SPARK  = $(DOCKER_HUB_USER)/log-pyspark:$(VERSION)
IMAGE_API    = $(DOCKER_HUB_USER)/log-api:$(VERSION)
IMAGE_LOCUST = $(DOCKER_HUB_USER)/log-locust:$(VERSION)

.PHONY: help \
        build build-spark build-api build-locust \
        push  push-spark  push-api  push-locust \
        deploy deploy-namespace deploy-nfs deploy-rbac smoke-pvc \
        submit bench clean

help:
	@echo "Available targets:"
	@echo "  build-spark          - build $(IMAGE_SPARK) from docker/spark/Dockerfile"
	@echo "  push-spark           - docker push $(IMAGE_SPARK) (run docker login first)"
	@echo "  build / push         - aggregate: all images (api + locust pending Phase 3+)"
	@echo "  deploy-namespace     - kubectl apply -f manifests/namespace.yaml"
	@echo "  deploy-nfs           - kubectl apply -f manifests/nfs-pv.yaml"
	@echo "  deploy-rbac          - kubectl apply -f manifests/spark-rbac.yaml"
	@echo "  smoke-pvc            - run pvc-smoke-test pod + tail logs"
	@echo "  deploy               - deploy-namespace + deploy-nfs + deploy-rbac"
	@echo "  submit               - (Phase 5) spark-submit wrapper"
	@echo "  bench                - (Phase 8) benchmarks/harness/run_experiment.py"
	@echo ""
	@echo "Vars: DOCKER_HUB_USER=$(DOCKER_HUB_USER)  VERSION=$(VERSION)  NAMESPACE=$(NAMESPACE)"

# --- Docker: Spark image (Phase 2) ---

build-spark:
	@test "$(DOCKER_HUB_USER)" != "change-me" || (echo "Set DOCKER_HUB_USER (export or make arg)"; exit 1)
	docker build -t $(IMAGE_SPARK) -f docker/spark/Dockerfile .

push-spark: build-spark
	docker push $(IMAGE_SPARK)

# API and Locust images are added in later phases (require app code).
build-api:
	@echo "TODO: Phase 3+ (requires app/api/)"
build-locust:
	@echo "TODO: Phase 7+ (requires app/locust/)"

build: build-spark
push:  push-spark

# --- Kubernetes manifests (Phase 2) ---

deploy-namespace:
	kubectl apply -f manifests/namespace.yaml

deploy-nfs: deploy-namespace
	kubectl apply -f manifests/nfs-pv.yaml

deploy-rbac: deploy-namespace
	kubectl apply -f manifests/spark-rbac.yaml

deploy: deploy-namespace deploy-nfs deploy-rbac

smoke-pvc:
	kubectl apply -f manifests/pvc-smoke-test.yaml
	kubectl -n $(NAMESPACE) wait --for=condition=Ready pod/pvc-smoke-test --timeout=60s || true
	kubectl -n $(NAMESPACE) logs pvc-smoke-test
	kubectl -n $(NAMESPACE) delete pod pvc-smoke-test

# --- Later phases ---

submit:
	@echo "TODO: spark-submit wrapper (Phase 5)"

bench:
	@echo "TODO: benchmarks/harness/run_experiment.py (Phase 8)"

clean:
	@echo "TODO: teardown commands"
