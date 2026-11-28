# Vigil

**An autonomous, polyglot AI on-call engineer for Kubernetes + Kafka.** It detects incidents,
investigates them with real tools, proposes a fix, waits for approval, applies it safely, and
verifies the result. Every step is traced and measured.

> **Status: Phase 0 (skeleton).** The repo has contracts, codegen, service skeletons, the local
> infrastructure stack and CI. No agent behaviour exists yet. See [Phases.md](Phases.md).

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
make up         # Kafka, Postgres, Apicurio, LiteLLM, Grafana LGTM; registers schemas
make smoke      # verifies every component
```

Grafana: http://localhost:3000 · LiteLLM: http://localhost:4000 · Apicurio: http://localhost:8081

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
| Infra | Kafka 4.4 (KRaft), Postgres 18, Apicurio Registry 3.3, LiteLLM, Grafana LGTM |

Contracts and topic conventions: [contracts/README.md](contracts/README.md).
