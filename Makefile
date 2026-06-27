# Makefile for unified-kv local testing and kind-based benchmarking.
# Requires: Rust/Cargo, Docker, kind, kubectl, envsubst.

SHELL         := /bin/bash
CARGO         := source $(HOME)/.cargo/env && cargo
CONFIG_DIR    := configs
CLIENT        := ./target/debug/client
CLIENT_CFG    := $(CONFIG_DIR)/client.json
KIND_CLUSTER  := unified-kv
NAMESPACE     := unified-kv

PROTOCOL      ?= multi
BENCH_WORKERS  ?= 8
BENCH_DURATION ?= 20
BENCH_WARMUP   ?= 15
BENCH_TARGET_RATE ?= 20000

RESULTS_DIR   := ./results/$(PROTOCOL)

export PROTOCOL BENCH_WORKERS BENCH_DURATION BENCH_WARMUP BENCH_TARGET_RATE

.PHONY: help all build clean \
        docker-build-server docker-build-bench docker-build \
        kind-up kind-down kind \
        deploy undeploy \
        bench-throughput bench-latency bench-results bench-clean \
        local-up local-down local-status local-logs \
        prom-up prom-down \
        k8s-status k8s-logs

help:
	@echo "unified-kv build / deploy / benchmark helpers"
	@echo ""
	@echo "Cluster lifecycle:"
	@echo "  make kind-up                  create kind cluster, build images, load them"
	@echo "  make kind-down                delete kind cluster"
	@echo ""
	@echo "Deploy a protocol:"
	@echo "  make deploy PROTOCOL=omni     deploy OmniPaxos StatefulSet"
	@echo "  make deploy PROTOCOL=multi    deploy Multi-Paxos StatefulSet"
	@echo "  make undeploy                 remove all server StatefulSets"
	@echo ""
	@echo "Benchmark (deploys + runs + extracts results):"
	@echo "  make bench-throughput PROTOCOL=omni      closed-loop throughput benchmark"
	@echo "  make bench-latency    PROTOCOL=omni      open-loop latency benchmark"
	@echo "  make bench-results    PROTOCOL=omni      copy results from PVC to ./results/<protocol>/"
	@echo "  make bench-clean                         delete any running benchmark job"
	@echo ""
	@echo "Variables: PROTOCOL={multi|omni}, BENCH_WORKERS, BENCH_DURATION, BENCH_WARMUP, BENCH_TARGET_RATE"
	@echo ""
	@echo "Local debugging (no Kubernetes):"
	@echo "  make local-up   PROTOCOL=omni   start 3 local servers"
	@echo "  make local-down PROTOCOL=omni   stop local servers"
	@echo "  make local-status               show local server processes"
	@echo "  make local-logs                 tail local server logs"
	@echo ""
	@echo "Other:"
	@echo "  make build                      cargo build workspace"
	@echo "  make clean                      cargo clean"
	@echo "  make docker-build               build server + bench Docker images"
	@echo "  make prom-up / make prom-down   Prometheus + Grafana stack"
	@echo "  make k8s-status / make k8s-logs inspect Kubernetes pods"

all: build

build:
	$(CARGO) build --workspace

clean:
	$(CARGO) clean

# ---------------------------------------------------------------------------
# Docker images
# ---------------------------------------------------------------------------
docker-build-server:
	docker build -f Dockerfile.server -t unified-kv-server:latest .

docker-build-bench:
	docker build -f Dockerfile.bench -t unified-kv-bench:latest .

docker-build: docker-build-server docker-build-bench

# ---------------------------------------------------------------------------
# kind cluster
# ---------------------------------------------------------------------------
kind-up: docker-build
	kind create cluster --config kind-config.yaml --name $(KIND_CLUSTER) 2>/dev/null || true
	kind load docker-image unified-kv-server:latest --name $(KIND_CLUSTER)
	kind load docker-image unified-kv-bench:latest --name $(KIND_CLUSTER)
	kubectl create namespace $(NAMESPACE) --dry-run=client -o yaml | kubectl apply -f -
	kubectl apply -f k8s/configmap.yaml -n $(NAMESPACE)
	kubectl apply -f k8s/headless-service.yaml -n $(NAMESPACE)
	kubectl apply -f k8s/client-services.yaml -n $(NAMESPACE)
	kubectl apply -f k8s/bench-pvc.yaml -n $(NAMESPACE)

kind-down:
	kind delete cluster --name $(KIND_CLUSTER)

kind: kind-up

# ---------------------------------------------------------------------------
# Protocol validation (internal)
# ---------------------------------------------------------------------------
_check-protocol:
	@if [ "$(PROTOCOL)" != "multi" ] && [ "$(PROTOCOL)" != "omni" ]; then \
		echo "ERROR: PROTOCOL must be 'multi' or 'omni' (got '$(PROTOCOL)')"; \
		exit 1; \
	fi

# ---------------------------------------------------------------------------
# Deploy protocols
# ---------------------------------------------------------------------------
deploy: _check-protocol undeploy
	kubectl apply -f k8s/statefulset-$(PROTOCOL).yaml -n $(NAMESPACE)
	kubectl rollout status statefulset/unified-kv -n $(NAMESPACE) --timeout=120s

undeploy:
	kubectl delete -f k8s/statefulset-multi.yaml -n $(NAMESPACE) --ignore-not-found=true
	kubectl delete -f k8s/statefulset-omni.yaml -n $(NAMESPACE) --ignore-not-found=true

# ---------------------------------------------------------------------------
# Benchmark harness
# ---------------------------------------------------------------------------
bench-throughput: _check-protocol deploy
	kubectl delete job unified-kv-bench -n $(NAMESPACE) --ignore-not-found=true
	@envsubst < k8s/bench-job.yaml | kubectl apply -n $(NAMESPACE) -f -
	kubectl wait --for=condition=complete job/unified-kv-bench -n $(NAMESPACE) --timeout=300s
	$(MAKE) bench-results

bench-latency: _check-protocol deploy
	kubectl delete job unified-kv-bench -n $(NAMESPACE) --ignore-not-found=true
	@envsubst < k8s/bench-job-open.yaml | kubectl apply -n $(NAMESPACE) -f -
	kubectl wait --for=condition=complete job/unified-kv-bench -n $(NAMESPACE) --timeout=300s
	$(MAKE) bench-results

bench-results: _check-protocol
	@mkdir -p $(RESULTS_DIR)
	@kubectl delete pod bench-results-extractor -n $(NAMESPACE) --ignore-not-found=true >/dev/null 2>&1
	@kubectl apply -f k8s/bench-results-pod.yaml -n $(NAMESPACE) >/dev/null
	@kubectl wait --for=condition=ready pod/bench-results-extractor -n $(NAMESPACE) --timeout=60s >/dev/null
	@kubectl cp $(NAMESPACE)/bench-results-extractor:/app/results/. $(RESULTS_DIR)/
	@kubectl delete pod bench-results-extractor -n $(NAMESPACE) --ignore-not-found=true >/dev/null
	@echo "Results copied to $(RESULTS_DIR)/"

bench-clean:
	kubectl delete job unified-kv-bench -n $(NAMESPACE) --ignore-not-found=true

# ---------------------------------------------------------------------------
# Local debugging helpers (delegates to scripts/local-cluster.sh)
# ---------------------------------------------------------------------------
local-up: _check-protocol build
	@./scripts/local-cluster.sh $(PROTOCOL) start

local-down: _check-protocol
	@./scripts/local-cluster.sh $(PROTOCOL) stop

local-status:
	@./scripts/local-cluster.sh $(PROTOCOL) status

local-logs:
	@./scripts/local-cluster.sh $(PROTOCOL) logs

# ---------------------------------------------------------------------------
# Prometheus + Grafana
# ---------------------------------------------------------------------------
prom-up:
	helm repo add prometheus-community https://prometheus-community.github.io/helm-charts --force-update 2>/dev/null || true
	helm repo update
	helm upgrade --install kube-prometheus-stack prometheus-community/kube-prometheus-stack \
		--namespace monitoring --create-namespace --wait
	kubectl port-forward svc/kube-prometheus-stack-prometheus -n monitoring 9090:9090 >/dev/null 2>&1 &
	kubectl port-forward svc/kube-prometheus-stack-grafana -n monitoring 3000:80 >/dev/null 2>&1 &
	@echo "Prometheus: http://localhost:9090"
	@echo "Grafana:    http://localhost:3000 (admin / prom-operator)"

prom-down:
	helm uninstall kube-prometheus-stack -n monitoring 2>/dev/null || true
	kubectl delete namespace monitoring --ignore-not-found=true

# ---------------------------------------------------------------------------
# Kubernetes helpers
# ---------------------------------------------------------------------------
k8s-status:
	kubectl get pods -n $(NAMESPACE)
	kubectl top pod -n $(NAMESPACE) 2>/dev/null || echo "kubectl top not available yet"

k8s-logs:
	@for pod in $$(kubectl get pods -n $(NAMESPACE) -l app=unified-kv -o name); do \
		echo "=== $$pod ==="; \
		kubectl logs -n $(NAMESPACE) $$pod --tail=30; \
	done
