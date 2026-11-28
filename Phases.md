# Phases

Build log for Vigil, one phase per session (plan in CLAUDE.md §12). Updated at the end of
every phase. Status: ✅ done · 🚧 in progress · ⏳ not started.

| Phase | Deliverable | Status |
|---|---|---|
| 0 | Monorepo skeleton, contracts + codegen, Makefile, Compose `lite`, CI | 🚧 built and passing locally; CI green pending first push |
| 1 | shopflow + OTel → LGTM + Alertmanager, seedable bugs | ⏳ |
| 2 | mcp-tools (Node) with all 4 tool namespaces | ⏳ |
| 3 | orchestrator ingest + durable workflow + rca-agent over A2A | ⏳ |
| 4 | Policy + executor + console approvals | ⏳ |
| 5 | dlq-agent (.NET) + replay ledger | ⏳ |
| 6 | perf-agent (Python) + k6 | ⏳ |
| 7 | Console polish (3 screens, SSE) | ⏳ |
| 8 | kind + Helm + Strimzi + Chaos Mesh `full` profile | ⏳ |
| 9 | Eval suites + results | ⏳ |
| 10 | README, architecture, ADRs, demo | ⏳ |

---

## Phase 0: skeleton (2026-11-28)

**Done-when (CLAUDE.md §12):** all three toolchains build and test in CI.

### Delivered
- **Dev containers**: `.devcontainer/dev` (2-core) and `.devcontainer/full` (4-core, kind/Helm/k6). See CLAUDE.md §16.1.
- **Contracts**: 9 contracts (6 Kafka events + 3 A2A results) as JSON Schema 2020-12, with
  valid/invalid examples. One bundler and three generators produce C# (NJsonSchema),
  Python (Pydantic v2) and TS (zod 4, custom generator) with identical type names. Conformance
  tests in all three languages; CI fails on stale generated code.
- **Service skeletons** for all 6 services plus the `evals/` CLI: health endpoints
  (`/health/live`, `/health/ready`), JSON logs, graceful shutdown, env config. Shared scaffolding in
  `libs/dotnet/Vigil.ServiceDefaults` and `libs/python/vigil-service`.
- **Compose `lite` profile**: Kafka 4.4 (KRaft), Postgres 18, Apicurio 3.3, LiteLLM (Groq →
  Gemini → OpenRouter failover), Grafana LGTM. Topics are created with explicit retention; schemas
  registered in Apicurio; `make smoke` verifies everything.
- **Makefile**: `bootstrap`, `contracts`, `build`, `test`, `lint`, `format`, `ci`, `up`, `down`, `smoke`, `mem`.
- **CI**: `dotnet.yml`, `python.yml`, `node.yml`, `contracts.yml` (drift + compose config), actions pinned by SHA.

### Decisions
- OTel wiring moved to Phase 1, whose deliverable is "OTel → LGTM". Phase 0 services have no telemetry yet.
- zod schemas come from a small in-repo generator. `json-schema-to-zod` emits zod 3 syntax.
- TypeScript 6.0.3 because typescript-eslint 8.72 supports TS < 6.1 only.
- xunit.v3 4.x runs on Microsoft.Testing.Platform v2, so `global.json` sets `test.runner`.
- KafkaJS is replaced by `@confluentinc/kafka-javascript` (approved).
- A2A .NET packages are preview only; they'll go behind a thin wrapper (approved).

### Known gaps
- No Dockerfiles yet (they arrive with each service's first deployable build, Phase 1+).
- C# contract deserialization doesn't enforce `required`/`additionalProperties`. A boundary validator comes in Phase 3.
- LiteLLM response caching and spend tracking (Postgres) come in Phase 9.
- Ollama isn't in the Compose stack yet (CPU-only Codespace; added when needed as a last-resort fallback).
- Dev containers are validated as JSON only; they haven't been rebuilt in a Codespace yet.
