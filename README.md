# Vigil

**An autonomous, polyglot AI on-call engineer for Kubernetes + Kafka.** It detects incidents,
investigates them with real tools, proposes a fix, waits for approval, applies it safely, and
verifies the result. Every step is traced and measured.

> **Status: Phase 1 of 10 complete.** Contracts, codegen, the local stack, CI, and the `shopflow`
> demo app with seedable bugs, OpenTelemetry and symptom-based alerting are in place. No agent
> behaviour exists yet. Progress and next steps: [Phases.md](Phases.md).

```mermaid
flowchart TB
  human([On-call human]) --> console["6 · console<br/>Next.js · UI, BFF, approvals"]
  signals([Alertmanager / DLQ]) --> orch
  console <-->|REST + Kafka| orch["1 · orchestrator<br/>.NET · ingest, durable workflow,<br/>policy, deterministic executor"]
  orch -->|A2A| rca["2 · rca-agent<br/>Python · LangGraph"]
  orch -->|A2A| dlq["3 · dlq-agent<br/>.NET · Agent Framework"]
  orch -->|A2A| perf["4 · perf-agent<br/>Python · LangGraph + stats"]
  rca & dlq & perf -->|MCP| tools["5 · mcp-tools<br/>Node/TS · read-only"]
  rca & dlq & perf -.->|LLM calls| litellm[(LiteLLM proxy)]
  orch ==>|only writer| k8s[(Kubernetes)]
```

## Benchmarks

No results yet. This table will be filled from `evals/results/latest.md` once real eval runs
exist (Phase 9). Numbers here only ever come from committed raw results.

## Skills

| Skill | Trigger | Agent |
|---|---|---|
| Incident RCA | Alertmanager alert | `rca-agent` (Python) |
| DLQ triage | Messages in a Kafka dead-letter topic | `dlq-agent` (.NET) |
| Perf tuning | Manual or SLO-burn alert | `perf-agent` (Python) |

**Safety:** agents and the tool server are read-only. Only the orchestrator's deterministic
executor (no LLM in that path, allow-listed actions, approval required) can change the cluster.

## Quickstart (lite profile, Docker Compose)

Run this in a Codespace using `.devcontainer/dev`, or on any machine with Docker, .NET 10,
Node 24 and uv:

```bash
make env        # creates .env (picks up GROQ/GEMINI/OPENROUTER keys from your environment)
make bootstrap  # uv sync + npm ci + dotnet restore
make up         # Kafka, Postgres, Apicurio, LiteLLM, Grafana LGTM, Alertmanager + shopflow demo app
make smoke      # verifies every component
make demo-phase1  # inject a bug -> watch the alert fire -> find the slow trace in Tempo
```

Grafana :3000 · Prometheus :9090 · Tempo :3200 · Alertmanager :9093 · LiteLLM :4000 · Apicurio :8081 · shopflow :8090

### The demo target: shopflow

[`demo/shopflow`](demo/shopflow/README.md) is a small orders service (Postgres + Kafka) with six
runtime-toggleable bugs: slow query, N+1, bad pool size, memory leak, poison message, slow
downstream. `make fault-on FAULT=slow_query` breaks it, and Vigil's job is to notice, diagnose and fix
it. Fault state is deliberately invisible to telemetry, so agents must reason from symptoms.

## Development

```bash
make ci         # lint + build + test (all languages) + contract drift check
make contracts  # regenerate C#/Python/TS types after editing contracts/schemas
make help       # all targets
```

| Area | Stack |
|---|---|
| .NET | .NET 10, ASP.NET Core minimal APIs, xUnit v3 |
| Python | Python 3.13, uv, FastAPI, Pydantic v2, ruff, mypy (strict) |
| Node | Node 24, TypeScript 6 (strict), Next.js 16, Tailwind 4, zod 4, Vitest |
| Infra | Kafka 4.4 (KRaft), Postgres 18, Apicurio Registry 3.3, LiteLLM, Grafana LGTM (Prometheus 3, Loki, Tempo), Alertmanager, k6 |

Contracts and topic conventions: [contracts/README.md](contracts/README.md).
