# Vigil — one entry point for local dev and CI. `make help` lists targets.
SHELL := /usr/bin/env bash
.SHELLFLAGS := -euo pipefail -c
.DEFAULT_GOAL := help

COMPOSE := docker compose -f deploy/compose/compose.yaml --env-file .env
MYPY_PATHS := libs/python services/rca-agent/src services/perf-agent/src evals/src contracts/generated/python
export NEXT_TELEMETRY_DISABLED := 1
export DOTNET_CLI_TELEMETRY_OPTOUT := 1
export DOTNET_NOLOGO := 1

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
	$(COMPOSE) up -d --wait kafka postgres apicurio litellm lgtm
	$(COMPOSE) up kafka-init --exit-code-from kafka-init
	scripts/register-schemas.sh
	@echo "Grafana http://localhost:3000 · LiteLLM http://localhost:4000 · Apicurio http://localhost:8081 · Kafka localhost:9092 · Postgres localhost:5432"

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

.PHONY: up-full
up-full: ## kind + Helm full profile (Phase 8)
	@echo "The full profile arrives in Phase 8."; exit 1
