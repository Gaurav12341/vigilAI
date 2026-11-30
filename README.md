# Vigil

**An autonomous, polyglot AI on-call engineer for Kubernetes + Kafka.** It detects incidents,
investigates them with real tools, proposes a fix, waits for approval, applies it safely, and
verifies the result. Every step is traced and measured.

> **Status: Phase 4 of 10 complete.** Contracts, codegen, the local stack, CI, the `shopflow` demo
> app, `mcp-tools` (18 read-only MCP tools), the `orchestrator` (alert ingest, durable incident
> workflow, approval policy, deterministic executor), `rca-agent` (LangGraph over MCP, served over
> A2A) and the `console` (live incidents, step timeline, approvals) are in place. In the Phase 4
> acceptance run an injected memory leak was diagnosed as `oom`, the orchestrator was killed while
> the proposal waited for approval, Approve was clicked in the console, and the executor dry-ran,
> applied and verified the change → Resolved, using 3,744 LLM tokens
> ([raw result](docs/acceptance/phase4-20261130T191549Z.json)). Honest caveat: in that run shopflow
> was OOM-restarted before the patch landed, and in the lite profile a restart clears the fault, so
> it shows the loop, not that the patch fixed the leak. A first run was stopped by the executor's
> dry run ([raw result](docs/acceptance/phase4-20261130T190358Z.json)).
> Progress and next steps: [Phases.md](Phases.md).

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
make up         # Kafka, Postgres, Apicurio, LiteLLM, Grafana LGTM, Alertmanager, shopflow, mcp-tools
make smoke      # verifies every component (including that Loki really ingests logs)
make demo-phase1  # inject a bug -> watch the alert fire -> find the slow trace in Tempo
make demo-phase2  # an MCP client calls all 18 mcp-tools tools against the live stack
make demo-phase3  # memory leak -> alert -> rca-agent Diagnosis; orchestrator killed mid-run resumes (needs an LLM key)
make demo-phase4  # memory leak -> proposal -> orchestrator killed while awaiting approval -> approve in the console -> fix -> verified (asks before using the LLM; MANUAL=1 to click Approve yourself)
make decide ID=inc-... DECISION=approved   # approve/reject from the CLI instead of the console
make incidents    # list incidents from the orchestrator API
```

Grafana :3000 · Prometheus :9090 · Tempo :3200 · Alertmanager :9093 · LiteLLM :4000 · Apicurio :8081 · shopflow :8090 · mcp-tools :8003/mcp · rca-agent :8001 · orchestrator :8080 · **console :3001**

### The demo target: shopflow

[`demo/shopflow`](demo/shopflow/README.md) is a small orders service (Postgres + Kafka) with six
runtime-toggleable bugs: slow query, N+1, bad pool size, memory leak, poison message, slow
downstream. `make fault-on FAULT=slow_query` breaks it, and Vigil's job is to notice, diagnose and fix
it. Fault state is deliberately invisible to telemetry, so agents must reason from symptoms.

### The agents' eyes: mcp-tools

[`services/mcp-tools`](services/mcp-tools/README.md) is one MCP server (official TypeScript SDK v2,
Streamable HTTP) with four tool namespaces: `k8s.*` (pods, logs, events, deployments), `obs.*`
(PromQL, LogQL, TraceQL, alerts), `kafka.*` (topics, consumer lag, a dead-letter peek that never
commits, schema lookup) and `load.*` (allow-listed k6 runs). It is read-only by construction and
by test. Logs, payloads and span attributes come back labelled as untrusted data, and likely
prompt injections are flagged. Results are size-capped and time-windowed. Each tool call is a
span that joins the caller's trace.

### The durable core: orchestrator

`services/orchestrator` (.NET 10) turns Alertmanager webhooks into fingerprinted, deduplicated
`Signal`s and runs each incident as a **Microsoft Agent Framework workflow** (triage → investigate
→ propose) whose checkpoints live in Postgres. Every state change and agent step is written to
Postgres together with its CloudEvent in a transactional outbox, before the next step runs, then
published to Kafka. Kill the process mid-investigation and the restarted orchestrator resumes from
the last checkpoint. It re-attaches to the same A2A task (by task id, or by `contextId` if it died
right after sending) and records no step twice. Budgets (steps, tokens, wall time) end in
`Escalated`, never in a loop. Inbound and outbound messages are validated against the JSON Schema
contracts.

### The only writer: policy + deterministic executor

A `Diagnosis` becomes a `RemediationProposal`. The agent picks only the action and its parameters.
Risk, blast radius, rollback plan and the PromQL verification check come from a fixed catalog in
code, so the LLM never writes the check that decides success. Proposals that leave the allow-list
(wrong namespace, unknown parameters, more than 5 replicas, more than ±50% on resources) are
escalated. Humans approve everything by default. With `AUTO_APPROVE=true`, low-risk actions in
`shopflow` are approved by policy and published as an `ApprovalDecision` like any other.

The approval wait is an Agent Framework **`RequestPort`**, so the pending request lives in the
Postgres checkpoint and survives a `kill -9`. A decision is stored first (idempotent on `ce_id`,
first decision wins), then the workflow resumes.

The executor has no LLM in it. It re-validates the action, snapshots the target, dry-runs,
applies, waits out the verification window, evaluates the check and rolls back when it fails.
Each phase is persisted before the next, and a half-finished apply is detected rather than
repeated.

In the lite profile the orchestrator never holds the Docker socket. It talks to a
[socket proxy](deploy/compose/compose.yaml) that allows only *inspect / restart / update* of the
shopflow container, only from the orchestrator, on an internal network. On kind (Phase 8) the same
adapter interface is backed by a namespace-scoped Kubernetes role.

### The human in the loop: console

[`services/console`](services/console) (Next.js App Router, Tailwind, shadcn-style components) at
`http://localhost:3001` has three screens. **Incidents** is a live list. **Incident detail** shows
the state rail, a step timeline streamed over SSE from Kafka (coloured by service: .NET, Python,
Node), the diagnosis and evidence, the proposal card with **Approve / Reject**, the action result,
the audit trail and a "View trace" link into Tempo. **Benchmarks** shows committed eval results
(empty until Phase 9). The BFF writes the audit row and the `ApprovalDecision` outbox row in one
Postgres transaction, so a decision is never published without its audit entry. A Playwright smoke
test covers all three screens; the Phase 4 demo uses Playwright to click Approve.

### The investigator: rca-agent

`services/rca-agent` (Python) is an **A2A v1 server**. A LangGraph loop forms hypotheses over the
eight RCA categories, picks the read-only MCP call that best separates them, updates, and stops
when confident or out of budget. It returns a `Diagnosis` validated against the generated contract
model, and its evidence may only cite tools it actually called. Tool output that mcp-tools marks as
untrusted is passed to the LLM as quoted data with its boundary, never as instructions. LLM calls
go through LiteLLM with OpenTelemetry GenAI spans, and the trace continues into mcp-tools, so one
Tempo trace crosses .NET → Python → Node.

## Development

```bash
make ci         # lint + build + test (all languages) + contract drift check
make contracts  # regenerate C#/Python/TS types after editing contracts/schemas
make help       # all targets
```

| Area | Stack |
|---|---|
| .NET | .NET 10, ASP.NET Core minimal APIs, Microsoft Agent Framework workflows, A2A .NET (preview, wrapped), Npgsql, Confluent.Kafka, Polly, xUnit v3 + Testcontainers |
| Python | Python 3.13, uv, FastAPI, A2A Python SDK, MCP Python SDK, LangGraph, Pydantic v2, ruff, mypy (strict) |
| Node | Node 24, TypeScript 6 (strict), Next.js 16, Tailwind 4, zod 4, Vitest |
| Infra | Kafka 4.4 (KRaft), Postgres 18, Apicurio Registry 3.3, LiteLLM, Grafana LGTM (Prometheus 3, Loki, Tempo), Alertmanager, k6 |

Contracts and topic conventions: [contracts/README.md](contracts/README.md).
