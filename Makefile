# Vigil — one entry point for local dev and CI. `make help` lists targets.
SHELL := /usr/bin/env bash
.SHELLFLAGS := -euo pipefail -c
.DEFAULT_GOAL := help

COMPOSE := docker compose -f deploy/compose/compose.yaml --env-file .env
MYPY_PATHS := libs/python services/rca-agent/src services/perf-agent/src evals/src contracts/generated/python
export NEXT_TELEMETRY_DISABLED := 1
export DOTNET_CLI_TELEMETRY_OPTOUT := 1
export DOTNET_NOLOGO := 1
# Group of the Docker socket, for the executor's socket proxy (deploy/compose: docker-proxy).
export DOCKER_GID ?= $(shell stat -c %g /var/run/docker.sock 2>/dev/null || echo 0)

.PHONY: help
help: ## List targets
	@grep -hE '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

# ---------------------------------------------------------------- setup
.PHONY: env
env: ## Create .env from .env.example (fills API keys from Codespaces secrets / env vars)
	@if [[ -f .env ]]; then echo ".env exists; leaving it alone"; else \
	  python3 scripts/make-env.py && echo "wrote .env"; fi

.PHONY: bootstrap
bootstrap: ## Install all toolchain dependencies (uv, npm, dotnet restore)
	uv sync --all-packages --frozen
	npm ci
	dotnet restore Vigil.slnx

# ---------------------------------------------------------------- contracts
.PHONY: contracts
contracts: ## Regenerate C#/Python/TS contract code from contracts/schemas
	contracts/codegen/generate.sh

.PHONY: contracts-check
contracts-check: contracts ## Fail if committed generated code is out of date
	@git diff --exit-code -- contracts/generated || { echo "Generated contracts are stale: run 'make contracts' and commit."; exit 1; }
	@untracked="$$(git ls-files --others --exclude-standard -- contracts/generated)"; \
	  if [[ -n "$$untracked" ]]; then echo "Untracked generated files:"; echo "$$untracked"; exit 1; fi

# ---------------------------------------------------------------- build / test / lint
.PHONY: build
build: ## Build .NET and Node projects
	dotnet build Vigil.slnx --no-restore
	npm run build

.PHONY: test
test: test-dotnet test-python test-node ## Run all tests

.PHONY: test-dotnet
test-dotnet:
	dotnet test --solution Vigil.slnx

.PHONY: test-python
test-python:
	uv run --frozen pytest

.PHONY: test-node
test-node:
	npm run build -w @vigil/contracts
	npm test

.PHONY: lint
lint: ## Lint + format checks for all languages
	dotnet format Vigil.slnx --verify-no-changes
	uv run --frozen ruff check .
	uv run --frozen ruff format --check .
	uv run --frozen mypy $(MYPY_PATHS)
	npm run build -w @vigil/contracts
	npm run typecheck
	npm run lint
	npm run format:check

.PHONY: format
format: ## Auto-format all languages
	dotnet format Vigil.slnx
	uv run --frozen ruff check --fix .
	uv run --frozen ruff format .
	npm run format

.PHONY: ci
ci: lint build test contracts-check ## Everything CI runs

# ---------------------------------------------------------------- lite stack (Docker Compose)
.PHONY: up
up: ## Start the lite stack and register schemas
	@[[ -f .env ]] || { echo "No .env: run 'make env' first"; exit 1; }
	$(COMPOSE) up -d --wait kafka postgres apicurio litellm lgtm alertmanager
	$(COMPOSE) up kafka-init --exit-code-from kafka-init
	scripts/register-schemas.sh
	$(MAKE) --no-print-directory images
	$(COMPOSE) up -d --wait shopflow mcp-tools rca-agent dlq-agent orchestrator console
	@echo "Grafana :3000 · Prometheus :9090 · Tempo :3200 · Loki :3100 · Alertmanager :9093 · LiteLLM :4000 · Apicurio :8081 · shopflow :8090 · mcp-tools :8003/mcp · rca-agent :8001 · dlq-agent :8002 · orchestrator :8080 · console :3001 · Kafka :9092 · Postgres :5432"

# Host network for builds: in Codespaces the build sandbox lacks tcp_mtu_probing and package
# downloads stall (docs/dev-notes.md). Compose's builder refuses network=host without extra grants.
IMAGES := shopflow:demo/shopflow/Dockerfile mcp-tools:services/mcp-tools/Dockerfile \
          rca-agent:services/rca-agent/Dockerfile dlq-agent:services/dlq-agent/Dockerfile \
          orchestrator:services/orchestrator/Dockerfile \
          console:services/console/Dockerfile
.PHONY: images
images: ## Build the service images (host network; Docker layer cache keeps it fast)
	@for spec in $(IMAGES); do name=$${spec%%:*}; file=$${spec#*:}; \
	  echo "building vigil/$$name:dev"; \
	  docker build --network host -q -f $$file -t vigil/$$name:dev . >/dev/null || exit 1; done

.PHONY: down
down: ## Stop the lite stack (keeps volumes)
	$(COMPOSE) down

.PHONY: ps
ps: ## Show stack status
	$(COMPOSE) ps

.PHONY: logs
logs: ## Follow stack logs (SERVICE=name to filter)
	$(COMPOSE) logs -f $(SERVICE)

.PHONY: mem
mem: ## Memory use per container
	docker stats --no-stream --format 'table {{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}'

.PHONY: smoke
smoke: ## Check the running lite stack is healthy
	scripts/smoke-lite.sh

# ---------------------------------------------------------------- demo app + alerting
DURATION ?= 3m
VUS ?= 10
.PHONY: traffic
traffic: ## Drive shopflow with k6 (DURATION=3m VUS=10)
	docker run --rm -i --network vigil_default -e DURATION=$(DURATION) -e VUS=$(VUS) grafana/k6:2.4.0 run - < deploy/k6/shopflow-traffic.js

FAULT ?= slow_query
.PHONY: fault-on fault-off faults
fault-on: ## Enable a shopflow fault (FAULT=slow_query|memory_leak|poison_message|n_plus_one|bad_pool_size|slow_downstream|consumer_bug)
	curl -fsS -X PUT -H 'Content-Type: application/json' -H "X-Admin-Token: $${SHOPFLOW_ADMIN_TOKEN:-}" -d '{"enabled": true}' http://localhost:8090/admin/faults/$(FAULT); echo
fault-off: ## Disable all shopflow faults
	curl -fsS -X DELETE -H "X-Admin-Token: $${SHOPFLOW_ADMIN_TOKEN:-}" http://localhost:8090/admin/faults; echo "faults reset"
faults: ## Show shopflow fault state
	curl -fsS -H "X-Admin-Token: $${SHOPFLOW_ADMIN_TOKEN:-}" http://localhost:8090/admin/faults; echo

.PHONY: alerts
alerts: ## Show active alerts in Alertmanager
	@curl -fsS 'http://localhost:9093/api/v2/alerts?active=true' | python3 -c 'import sys,json; [print(a["labels"]["alertname"], "-", a["annotations"].get("summary","")) for a in json.load(sys.stdin)] or print("no active alerts")'

.PHONY: rules-test
rules-test: ## Validate alert rules + Alertmanager config, run promtool rule unit tests
	docker run --rm -v "$$PWD/deploy/alertmanager/rules:/rules:ro" -w /rules --entrypoint promtool prom/prometheus:v3.16.0 check rules shopflow.rules.yml
	docker run --rm -v "$$PWD/deploy/alertmanager/rules:/rules:ro" -w /rules --entrypoint promtool prom/prometheus:v3.16.0 test rules shopflow.rules.test.yml
	docker run --rm -v "$$PWD/deploy/grafana:/c:ro" -v "$$PWD/deploy/alertmanager/rules:/otel-lgtm/rules:ro" --entrypoint promtool prom/prometheus:v3.16.0 check config /c/prometheus.yaml
	docker run --rm -v "$$PWD/deploy/alertmanager:/c:ro" --entrypoint amtool prom/alertmanager:v0.35.0 check-config /c/alertmanager.yml

.PHONY: demo-phase1
demo-phase1: ## Phase 1 acceptance: fault -> alert -> slow trace in Tempo (FAULT, ALERT optional)
	scripts/demo-phase1.sh $(FAULT) $(or $(ALERT),ShopflowHighLatency)

.PHONY: demo-phase2
demo-phase2: ## Phase 2 acceptance: an MCP client calls all mcp-tools tools on the live stack (~1.5 min)
	node scripts/demo-phase2.mjs $(or $(MCP_URL),http://localhost:8003/mcp)

.PHONY: demo-phase3
demo-phase3: ## Phase 3 acceptance: OOM -> alert -> Diagnosis; orchestrator kill mid-run resumes; one trace .NET -> Python -> Node (~8 min, needs an LLM key)
	scripts/demo-phase3.sh

.PHONY: demo-phase4
demo-phase4: ## Phase 4 acceptance: OOM -> proposal -> orchestrator kill while awaiting approval -> approve -> executor fix -> verified (~10 min, asks before using the LLM; DECISION=rejected to test rejection)
	scripts/demo-phase4.sh

.PHONY: demo-phase5
demo-phase5: ## Phase 5 acceptance: 5 DLQ scenarios (seed → triage → approve in console → replay → 0 duplicates) (~25 min, REAL LLM, asks first; SCENARIOS="dlq-mixed ...")
	uv run --frozen python scripts/demo-phase5.py $(SCENARIOS)

.PHONY: decide
decide: ## Approve/reject an incident's proposal from the CLI (ID=inc-... DECISION=approved|rejected)
	scripts/decide.sh $(ID) $(or $(DECISION),approved)

.PHONY: e2e
e2e: ## Playwright smoke test of the console against the running lite stack (make up first)
	npm run e2e -w @vigil/console

.PHONY: incidents
incidents: ## List incidents (orchestrator API)
	@curl -fsS http://localhost:8080/incidents | python3 -m json.tool

.PHONY: mcp-logs
mcp-logs: ## Follow mcp-tools logs
	$(COMPOSE) logs -f mcp-tools

.PHONY: up-full
up-full: ## kind + Helm full profile (Phase 8)
	@echo "The full profile arrives in Phase 8."; exit 1
