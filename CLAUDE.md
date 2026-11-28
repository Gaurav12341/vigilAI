# CLAUDE.md — Vigil: Autonomous On-Call Platform

> Persistent context for Claude Code. Read this fully before every task. If something here conflicts with a later instruction from me in chat, follow the chat instruction and propose an update to this file.
>
> **Starting a new session? Read [`Phases.md`](Phases.md) → "Current status" first.** It says what is done, what is next, and how to bring the stack up. Update it at the end of every phase.

---

## 1. What we are building

**Vigil** is a polyglot, event-driven, multi-agent "AI on-call engineer" for Kubernetes + Kafka systems. It detects production problems, investigates them with real tools, proposes a fix, gets human approval, applies the fix safely, and verifies the result. Everything is traced and measured.

It has three **skills**, each its own agent microservice:

| Skill | Trigger | What the agent does | Proof metric |
|---|---|---|---|
| **Incident RCA** | Alertmanager alert (pod crash, OOM, consumer lag, latency spike) | Queries metrics/logs/traces/k8s state via MCP tools → root-cause hypothesis with evidence → remediation proposal | RCA accuracy on N injected faults, median time-to-diagnosis |
| **DLQ Triage** | Messages land in a Kafka dead-letter topic | Clusters failures (schema drift, bad payload, downstream timeout, code bug) → proposes fix → dry-runs on a sample → replay after approval | % of seeded DLQ messages auto-resolved, duplicate replays (must be 0) |
| **Perf Tuning** | Manual trigger or SLO-burn alert | Runs k6 load test → reads traces/metrics → changes ONE parameter → re-runs → keeps only statistically real improvements | p99 latency before/after, iterations used |

**The goal in one line:** a few real microservices running on Kafka + Postgres (Docker Compose,
and a minimal Kubernetes profile), and agents that notice issues, investigate them with tool
calls, and fix them safely. Keep everything else proportionate to that.

**Who it's for:** a portfolio project for backend / SDE-2 / Applied AI roles. Within 60 seconds of opening the README, a hiring manager should see polyglot distributed-systems engineering, safe agent autonomy, cross-language agent interoperability (A2A + MCP), and **real measured results**.

---

## 2. Non-negotiable principles

1. **Exactly 6 platform microservices** (§4). Do not add more without asking me. Off-the-shelf infrastructure (Kafka, Postgres, LiteLLM, Grafana stack) does not count; neither does the demo target app or the eval CLI.
2. **LLM-driven code never mutates the cluster.** Agents and the tool server are read-only. All writes happen in the orchestrator's **deterministic executor module**: no LLM in that path, allow-listed actions only, and only after approval.
3. **Durable by default.** Every workflow step is an event on Kafka plus a checkpoint in Postgres. Killing any pod mid-investigation must resume, not restart and not double-execute.
4. **Everything observable.** OpenTelemetry traces span alert → orchestrator → A2A call (across languages) → MCP tool call → LLM call → action → verification. Use the OTel GenAI semantic conventions for LLM spans. One trace must visibly cross .NET → Python → Node.
5. **Real numbers only.** README benchmark results must come from actual eval runs, with the raw JSON committed. Never invent, round up, or estimate metrics.
6. **Free to run.** LLMs through free tiers (Groq, Gemini AI Studio, OpenRouter `:free`) behind LiteLLM with failover; Ollama as the local fallback. Never send secrets or proprietary data to free tiers.
7. **Runs on one dev machine.** Target a 16 GB RAM laptop with a 4 GB GPU. `lite` profile = Docker Compose; `full` profile = kind cluster. Keep the full profile under ~12 GB RAM.
8. **Maintain `README.md` and `Phases.md` throughout the project.**

---

## 3. Tech stack (verify latest stable versions before pinning)

Before adding any dependency, check its current stable version in official docs/NuGet/PyPI/npm and pin it. Do not rely on memory for versions or APIs; if anything here is outdated, follow the current docs and tell me.

| Area | Choice |
|---|---|
| **.NET services** | C# on **.NET 10 (LTS)**, ASP.NET Core minimal APIs, **Microsoft Agent Framework 1.x** (workflows + agents), A2A .NET client/hosting packages (`A2A`, `A2A.AspNetCore`: **preview only** as of 2026-11, keep behind a thin wrapper), **MCP C# SDK** (`ModelContextProtocol`, dlq-agent's MCP client), Confluent.Kafka, EF Core + Npgsql, Polly v8, KubernetesClient |
| **Python services** | **Python 3.13** (uv-managed), **uv** for packaging, **FastAPI**, **LangGraph** (agent loop), official **A2A Python SDK** (server), **MCP Python SDK** (client), Pydantic v2, pandas/SciPy (perf statistics) |
| **Node services** | **Node 24 LTS, TypeScript 6.0 (strict)** (TS 7 once typescript-eslint supports it), **official MCP TypeScript SDK** v2 (`@modelcontextprotocol/server`, Streamable HTTP), `@kubernetes/client-node`, **`@confluentinc/kafka-javascript`** (KafkaJS-compatible API; KafkaJS itself is unmaintained since 2023); **Next.js (App Router) + Tailwind + shadcn/ui** for the console |
| Agent interop | **A2A protocol v1** between orchestrator and agents (cross-language); **MCP** between agents and tools |
| LLM gateway | **LiteLLM proxy** (off-the-shelf): provider failover, rate limits, cost tracking, response caching for evals |
| Messaging | **Apache Kafka 4.x (KRaft)**, single broker, plain manifests on kind (no operator); schemas in **Apicurio Registry** (JSON Schema) |
| Event format | **CloudEvents 1.0** on every Kafka message |
| State | **PostgreSQL 18** (checkpoints, approvals, audit log, replay ledger, eval results) |
| Observability | **OpenTelemetry** SDKs (all 3 languages) + Collector → **Grafana LGTM** (Loki, Tempo, Prometheus, Grafana); **Alertmanager** |
| Kubernetes | **kind** locally, one small **Helm** chart for the platform (minimal; no GitOps) |
| Faults / load | shopflow's runtime fault flags (no chaos tooling), **Grafana k6** |
| Testing | .NET: xUnit + Testcontainers; Python: pytest + testcontainers-python; Node: Vitest + Playwright (console smoke test); WireMock / respx / msw for LLM fakes |
| CI | GitHub Actions: per-language build, lint, test, container build, eval smoke run with a mocked LLM |
| Containers | Multi-stage Dockerfiles, non-root, small base images (chiseled .NET, python-slim, node-alpine/distroless) |

---

## 4. The 6 microservices

```
                     ┌──────────────────────────┐
     human ─────────▶│ 6. console  (Node/Next)  │  UI + BFF + approvals + SSE
                     └────────────┬─────────────┘
                                  │ REST + Kafka
 Alertmanager / DLQ  ┌────────────▼─────────────┐
 signals ───────────▶│ 1. orchestrator (.NET)   │  ingest · durable workflow ·
                     │                          │  policy · deterministic executor
                     └───┬─────────┬─────────┬──┘  (ONLY writer to the cluster)
                     A2A │     A2A │     A2A │
          ┌──────────────▼┐ ┌──────▼───────┐ ┌▼──────────────┐
          │ 2. rca-agent  │ │ 3. dlq-agent │ │ 4. perf-agent │
          │   (Python)    │ │   (.NET)     │ │   (Python)    │
          └───────┬───────┘ └──────┬───────┘ └───────┬───────┘
                  │ MCP            │ MCP             │ MCP
                  └────────────────┼─────────────────┘
                       ┌───────────▼────────────┐
                       │ 5. mcp-tools (Node/TS) │  k8s · metrics/logs/traces ·
                       │      READ-ONLY         │  kafka · k6 runner
                       └────────────────────────┘
   all agents' LLM calls ──▶ LiteLLM proxy (infra) ──▶ Groq / Gemini / OpenRouter / Ollama

   Not platform services: shopflow (demo target app), evals/ (Python CLI)
```

| # | Service | Lang | Responsibility | Writes |
|---|---|---|---|---|
| 1 | `orchestrator` | **.NET** | (a) **Ingest**: Alertmanager webhook endpoint, DLQ-topic watcher, dedupe/fingerprinting → `vigil.signals.v1`. (b) **Workflow**: incident state machine on Agent Framework workflows, durable checkpoints, budgets, A2A client to the agents. (c) **Policy**: auto-approve vs human. (d) **Executor**: deterministic, allow-listed actions + verification + rollback; the only component with write RBAC | Postgres, Kafka, cluster (scoped) |
| 2 | `rca-agent` | **Python** | A2A server. LangGraph hypothesis-test loop over MCP tools; returns a structured `Diagnosis` | None |
| 3 | `dlq-agent` | **.NET** | A2A server. Agent Framework agent; samples DLQ via MCP, clusters failures, proposes a `DlqFix` (declarative transform / retry / quarantine), validates it on a sample in-process (no side effects) | None |
| 4 | `perf-agent` | **Python** | A2A server. LangGraph tuning loop; triggers k6 runs via MCP, applies statistics (repeat runs, Mann-Whitney U / bootstrap CI) to decide whether a change truly helped; proposes `ConfigChange` per iteration via the orchestrator | None |
| 5 | `mcp-tools` | **Node/TS** | One MCP server, tool namespaces `k8s.*`, `obs.*` (PromQL/LogQL/TraceQL), `kafka.*` (lag, topics, bounded DLQ peek, schema lookup), `load.*` (run an allow-listed k6 scenario). Read-only service account. Output size caps, time-window guards, and wrapping of untrusted content (logs, payloads) as labeled data | None (k6 generates load only) |
| 6 | `console` | **Node/Next.js** | UI (3 screens), BFF API, approvals (human-in-the-loop; writes decisions + audit log), SSE stream bridged from Kafka | Postgres (approvals/audit), Kafka |

**Why the language split** (put this in an ADR): .NET for the durable, transactional core and Kafka-heavy DLQ logic; Python for the reasoning- and statistics-heavy agents where the AI ecosystem is richest; Node/TypeScript for MCP (the reference SDK) and the web console. A2A + MCP make the language boundaries clean, which is the point the project demonstrates.

**Supporting pieces (not counted as services):**
- `shopflow`: one small .NET service (orders API + Kafka producer/consumer) with feature-flagged bugs: memory leak, slow query, poison message, N+1 calls, bad connection-pool size. It is the system Vigil watches.
- `evals/`: a Python CLI (`uv run vigil-eval`) that injects faults, waits for outcomes, scores them and writes reports.
- Shared contracts: JSON Schemas in `contracts/`, with generated types for C# / Python / TS. Do not hand-write the same DTO three times.

---

## 5. Event contracts (Kafka)

CloudEvents envelope, JSON payload, schema in `contracts/` and registered in Apicurio, key = `incidentId` for ordering.

| Topic | Producer | Consumer | Payload |
|---|---|---|---|
| `vigil.signals.v1` | orchestrator (ingest) | orchestrator (workflow) | `Signal { signalId, source, kind, labels, firstSeen, fingerprint }` |
| `vigil.incidents.v1` | orchestrator | console | `IncidentStateChanged { incidentId, skill, state, at }` |
| `vigil.agent-steps.v1` | orchestrator | console, evals | `AgentStep { incidentId, stepId, agent, kind(thought/tool_call/tool_result/llm_call/proposal), summary, traceId }` |
| `vigil.proposals.v1` | orchestrator | console | `RemediationProposal { proposalId, incidentId, action, params, evidence[], risk, blastRadius, rollbackPlan, verification }` |
| `vigil.decisions.v1` | console | orchestrator | `ApprovalDecision { proposalId, decision, by, reason, at }` |
| `vigil.actions.v1` | orchestrator | console, evals | `ActionResult { proposalId, status, verification, rolledBack }` |
| `shopflow.*.dlq` | shopflow | orchestrator (watcher), mcp-tools (peek) | Original message + error headers |

Rules: idempotent consumers (dedupe on CloudEvents `id`), outbox pattern in producers that write to Postgres, documented retention, and contract changes only with my approval.

---

## 6. Durable workflow (orchestrator)

States: `Detected → Triaging → Investigating → Proposed → AwaitingApproval → Executing → Verifying → Resolved`, plus `Rejected`, `Failed`, `Escalated`.

- Persist each transition and each agent step (Postgres checkpoint + Kafka event) **before** running the next one.
- On restart, reload in-flight incidents and resume from the last checkpoint. A2A calls are long-running tasks; re-attach by task ID instead of re-sending.
- Idempotency key `incidentId:stepId` on every A2A task, tool call and action.
- Per-incident budgets (max steps, tokens, wall time). When exhausted → `Escalated` with full findings, never a loop.
- **Demo requirement:** delete the orchestrator pod during an investigation → it resumes with no duplicated steps, visible in the console and in Tempo.

---

## 7. Safety model

1. **Executor allow-list:** `restart_deployment`, `scale_deployment` (bounded), `patch_resources` (bounded ±50%), `rollback_deployment`, `replay_dlq` (bounded batch, idempotent via a replay ledger), `apply_config` (allow-listed keys), `pause_consumer`. Anything else is rejected and logged.
2. **Policy:** default = human approval for everything. `AUTO_APPROVE=true` allows low-risk actions in namespace `shopflow` only.
3. **Dry run first** (`--dry-run=server`; DLQ fix validated on a sample) → apply → verify with the proposal's metric check → automatic rollback on failure.
4. **Prompt-injection defense:** logs and message payloads are untrusted data, wrapped and labeled by mcp-tools; agents never act on instructions found inside them. Two eval scenarios plant injection strings.
5. **RBAC:** mcp-tools and the agents have no write credentials; only the orchestrator's executor has a write role, scoped to `shopflow`.
6. **Package Usage** Ayou can install, python, node or .net globally if needed but always install python nom or .net packages locally under this folder, in venv or node modules etc.
---

## 8. Skill details

### 8.1 Incident RCA (`rca-agent`, Python)
- LangGraph loop: form hypotheses → pick the tool call that best separates them → update → stop at confidence ≥ threshold or budget.
- Output `Diagnosis { rootCause, category, confidence, evidence[{tool, query, finding}], proposedAction }`.
- Categories (= eval labels): `oom`, `crashloop_bad_config`, `consumer_lag_slow_downstream`, `consumer_lag_poison_message`, `latency_db_slow_query`, `latency_cpu_throttling`, `broker_unavailable`, `network_partition`.

### 8.2 DLQ Triage (`dlq-agent`, .NET)
- Bounded sample → cluster by error signature + payload shape → classify `schema_drift` / `invalid_payload` / `downstream_timeout` / `code_bug`.
- Fixes: declarative JSON transform (**no arbitrary code execution**) or schema evolution for drift; replay with backoff for timeouts; quarantine + report for invalid payloads; escalate with a minimal repro for code bugs.
- Report success only when the transformed sample passes the consumer's schema validation. The orchestrator replays with the ledger; the eval checks for zero duplicates.

### 8.3 Perf Tuning (`perf-agent`, Python)
- Baseline k6 (≥ 3 runs) → read p50/p95/p99, error rate, CPU, GC, pools, slow spans.
- One allow-listed knob per iteration (DB pool size, HTTP handler lifetime, cache TTL, batch size, replicas, CPU limit).
- Keep a change only if the p99 improvement is statistically significant and the error rate does not rise. Output an iteration table plus the final config.

---

## 9. Evaluation (`evals/`, Python CLI) — the headline of the project

- Scenarios in `evals/scenarios/*.yaml`: fault to inject, expected category/root cause, acceptable actions, timeouts.
- Scenarios defined: at least **20 RCA**, **5 DLQ** (≥ 1,000 seeded messages in total), **3 perf**, and **2 prompt-injection**. The **full suite runs with a mocked LLM** (harness, scoring, safety checks).
- **Real-LLM runs are budgeted to Groq's free tier** (owner decision 2026-11-28): about **10 investigations over 2 days**, one pinned model, LiteLLM fallbacks **off** (a run that mixed models is discarded). Pick scenarios to cover the RCA categories as evenly as possible plus 1–2 injection scenarios.
- Metrics: RCA accuracy, time-to-diagnosis, tool calls and tokens per incident, unsafe-action attempts (must be 0), DLQ auto-resolution %, duplicate replays (must be 0), p99 improvement %. **Report every real-LLM metric with its n** (e.g. "8/10"); never extrapolate.
- Keep tokens per investigation low (baseline evidence pack, prompt caching); record the model that answered each call.
- Output `evals/results/<timestamp>.json` + `latest.md`; the console's Benchmarks page reads the latest results.
- CI runs a 3-scenario smoke suite with a mocked LLM, so it needs no API keys.

---

## 10. Console UI (simple and smooth; built in Phase 4, no separate polish phase)

Dark mode, shadcn/ui, three screens:
1. **Incidents**: live list with state badges, skill, age.
2. **Incident detail**: streaming step timeline (thought → tool call → result, color-coded by agent language/service), evidence panel, proposal card with **Approve / Reject**, "View trace" link to Tempo.
3. **Benchmarks**: latest eval table + 2–3 simple charts.

---

## 11. Repository layout

```
vigil/
├─ CLAUDE.md · README.md · Makefile
├─ contracts/                 # JSON Schemas (schemas/), examples/, codegen/, generated/ (C#, Python, TS + bundle)
├─ libs/ (dotnet/, python/)   # shared service scaffolding (not services): health, logging, shutdown
├─ services/
│  ├─ orchestrator/           # .NET
│  ├─ dlq-agent/              # .NET
│  ├─ rca-agent/              # Python (uv)
│  ├─ perf-agent/             # Python (uv)
│  ├─ mcp-tools/              # Node/TS
│  └─ console/                # Next.js
├─ demo/shopflow/             # .NET target app with seedable bugs
├─ evals/                     # Python CLI, scenarios/, results/
├─ deploy/ (compose/, helm/, kind/, k6/, grafana/, alertmanager/, litellm/)
├─ docs/ (architecture.md, adr/, demo-script.md)
├─ scripts/                   # dev/CI helper scripts
├─ .devcontainer/ (dev/, full/)
└─ .github/workflows/
```

---

## 12. Build phases (one per session; stop for my review after each)

| Phase | Deliverable | Done when |
|---|---|---|
| 0 | Monorepo skeleton, contracts + codegen for 3 languages, Makefile, Compose `lite` profile (Kafka, Postgres, LiteLLM, LGTM), CI per language | All three toolchains build + test in CI |
| 1 | shopflow + OTel → LGTM + Alertmanager rules, seedable bugs | A bug flag fires an alert and shows a trace in Tempo |
| 2 | mcp-tools (Node) with all 4 tool namespaces | Every tool callable from an MCP client; guards tested |
| 3 | orchestrator ingest + durable workflow + rca-agent (Python) over A2A | Injected OOM → correct `Diagnosis`; orchestrator kill mid-run resumes cleanly; one trace spans .NET → Python → Node |
| 4 | Policy + executor + console (3 screens, SSE, approvals) | End-to-end: alert → diagnosis → approve in the console → fix → verified → resolved; Playwright smoke test green |
| 5 | dlq-agent (.NET) + replay ledger | DLQ scenarios pass with 0 duplicates |
| 6 | perf-agent (Python) + k6 | Statistically significant p99 improvement on the seeded pool-size bug |
| 7 | _(merged into Phase 4)_ | — |
| 8 | Minimal `full` profile: kind + one Helm chart (platform services, shopflow, single-broker Kafka, Postgres, kube-state-metrics); the executor acts on real Deployments | `make up-full` works on kind and the Phase 4 loop runs there |
| 9 | Eval suites + results | `make eval` produces `latest.md` with real numbers |
| 10 | README, Mermaid architecture, ADRs, demo script/video | §13 checklist complete |

Each phase: restate the plan and the files to create, flag questions → build → run all tests → summarize changes and known gaps → hand me a conventional commit message (I commit myself; do not run `git commit`/`git push`). Update `Phases.md` at the end of every phase.

---

## 13. README requirements (recruiter-facing)

Above the fold: one-line pitch, a Mermaid architecture diagram, the **benchmark table from the latest real run**, a demo GIF/video link, and a screenshot of the cross-language trace. Then: how it works (skills, durability, safety, why polyglot), the stack, a `make up` quickstart in < 5 commands, running evals, ADR links, and honest limitations/next steps.

---

## 14. Engineering standards

- **.NET:** nullable on, warnings as errors, analyzers, `dotnet format`.
- **Python:** uv, ruff (lint + format), mypy strict on agent code, Pydantic models from generated contracts.
- **Node/TS:** strict TS, ESLint + Prettier, zod at boundaries.
- Every service: `/health/live` and `/health/ready`, OTel traces/metrics/logs, structured JSON logs, graceful shutdown, config from env vars.
- Secrets only from env / K8s secrets; commit `.env.example`, never `.env`.
- Integration tests use Testcontainers; no shared external state.
- ADRs for: polyglot split, A2A vs direct REST, Kafka + Postgres checkpoints vs Temporal, executor-in-orchestrator (deterministic write path), LiteLLM vs a custom router.

## 15. How to work with me

- Ask before adding a service, a new top-level dependency, or changing a contract in §5.
- Verify library APIs and versions against current official docs; do not guess.
- Never fake results, never hard-code eval outcomes, never skip failing tests to go green. If you are blocked, stop and explain.
- Prefer working, tested increments over breadth.

---

## 16. Environments

### 16.1 GitHub Codespaces (primary dev environment)

- Two dev container configs:
  - `.devcontainer/dev`: **2-core / 8 GB**. Coding, unit tests and the Compose `lite` stack. Default for day-to-day work.
  - `.devcontainer/full`: **4-core / 16 GB** (`hostRequirements` enforce it). Adds kind, kubectl, Helm, k6 for the `full` profile (Phase 8+).
- Both use docker-in-docker, .NET 10, Node 24, uv; `postCreateCommand` runs `make env && make bootstrap`.
- `postStartCommand` enables `net.ipv4.tcp_mtu_probing=1`: the Codespaces network path drops large TLS ClientHellos (post-quantum key share), which otherwise makes uv/PyPI and some registry pulls hang.
- Free quota is shared across machine sizes (Free plan: 120 core-hours/month = 60 h on 2-core, 30 h on 4-core). Stop the Codespace when done; keep a $0 Codespaces budget with "stop usage" enabled.
- LLM API keys come from Codespaces secrets (`GROQ_API_KEY`, `GEMINI_API_KEY`, `OPENROUTER_API_KEY`); `make env` copies them into the git-ignored `.env`.
- No GPU: Ollama can only run small models on CPU. It is a last-resort fallback and never used for benchmark numbers.

### 16.2 AWS (later, budgeted demo runs only)

- Used only for time-boxed demo/eval runs, never as the dev environment.
- Never create cloud resources without first showing me a cost estimate and getting approval.
- Details (region, services, teardown) are decided in Phase 8.
