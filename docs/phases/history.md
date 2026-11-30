# Phase history

Detailed build logs (what was delivered, measured and decided) for each finished phase. The
current handoff is in [Phases.md](../../Phases.md); this file is reference material.

---

## Phase 4b: console + live acceptance (2026-11-30)

- Console (Next.js 16, Tailwind v4, zod, pg, `@confluentinc/kafka-javascript` 1.11.0, Playwright
  1.65.1): 3 screens, SSE from a per-process Kafka consumer (latest offsets), approvals through a
  `console_outbox` + `audit_log` transaction. UI motion follows the emil-design-eng skill (CSS only,
  custom ease-out, press scale, `@starting-style` entrances, reduced-motion respected).
- Live run 1 ([phase4-20261130T190358Z.json](../acceptance/phase4-20261130T190358Z.json), 2,850
  tokens): `patch_resources` with `cpuLimit` → dry run refused (shopflow had no CPU limit, so ±50%
  is undefined) → Failed, nothing applied. Fix: compose sets `cpus: 1.0` on shopflow.
- Live run 2 ([phase4-20261130T191549Z.json](../acceptance/phase4-20261130T191549Z.json), 3,744
  tokens): 11/11 checks, `patch_resources` memory 384Mi→576Mi applied via the socket proxy,
  verification 144.7 MiB < 250 MiB over 120 s → Resolved. Confounded: shopflow was OOM-restarted
  (which clears lite fault flags) 36 s before the apply.
- Ops: the Codespace rebooted mid-session (services came back unordered; `make up` fixes it); image
  rebuilds filled the disk to 100% twice (`docker builder prune -af`).

---

## Phase 4a: policy + deterministic executor (2026-11-28)

**Done-when (4a share):** proposal → approval → executor → verified → resolved, rollback on failed
verification, pending approval survives a kill. ✅ in integration tests (Testcontainers Postgres +
Kafka, fake cluster + fake Prometheus); live run (`make demo-phase4`) pending the owner's LLM OK.

- Workflow is now triage → investigate → propose → `approval` RequestPort → execute. States
  `Proposed → AwaitingApproval → Executing → Verifying → Resolved | Failed`, or `Rejected`.
- Decisions: lite executor via `wollomatic/socket-proxy:1.13.2` (1.14.0 was < 2 weeks old;
  tecnativa's proxy can't allow `update` without allowing container create); deterministic
  proposal catalog; AUTO_APPROVE = low risk in shopflow; RequestPort + Postgres decision record.
- Verification checks mirror the alert thresholds (working set < 250 MiB, lag < 100, p99 < 500 ms,
  else 5xx rate + "is reporting") over a 120 s window, evaluated 15 s after it closes.
- Found while building: RequestPort responses need a second watch pass; incompatible checkpoints
  throw `InvalidDataException`; Docker API needs PascalCase JSON (see dev-notes).
- Tests: 89 orchestrator tests in total, new ones: catalog bounds, policy, Docker adapter wire format,
  Prometheus parsing, and 9 end-to-end remediation scenarios (Kafka approval → resolved, failed
  verification → rollback, restart while awaiting approval, kill mid-apply → no double apply,
  rejection, first decision wins, auto-approve scope, allow-list refusal, unsupported action).

---

## After Phase 3: plan simplification and token budget (2026-11-28)

- Owner decisions: Argo CD, Strimzi and Chaos Mesh dropped; minimal kind profile; console polish
  merged into Phase 4; Groq free tier only, real-LLM evals ~10 investigations (CLAUDE.md §9).
- rca-agent token reduction: a **baseline evidence pack** (9 fixed read-only queries via
  mcp-tools, no LLM: memory per process instance, p99 and 5xx per route, error-log counts and
  newest lines, consumer lag, topics, firing alerts), k8s tools hidden in lite, a static
  prompt prefix (rules, categories, actions, tool catalog, alert, baseline) for provider prompt
  caching, terse planning JSON that may carry the final Diagnosis (saves the conclusion call),
  `reasoning_effort` low for planning / medium for conclusion, max 6 tool calls and 60K tokens
  per investigation, conclusion at confidence ≥ 0.8. First planning prompt measured at ~2.0K
  tokens including all baseline evidence (live stack, no LLM). Tokens per investigation still to
  be measured with a real run (was ~42K).

---

## Phase 3: orchestrator + rca-agent over A2A (2026-11-28)

**Done-when:** an injected OOM produces a correct `Diagnosis`; killing the orchestrator mid-run
resumes cleanly; one trace spans .NET → Python → Node.

| Criterion | Status |
|---|---|
| Injected OOM → correct Diagnosis | ✅ `make demo-phase3` (real Groq/LiteLLM, 2026-11-28 16:07): `ShopflowMemoryHigh` → incident in 2m39s → `oom`, confidence 0.92. The agent found the earlier OOM kill (working set ~78 → ~402 MiB, new `service_instance_id`) and proposed `restart_deployment shopflow/shopflow`. 42,856 LLM tokens, 44 steps |
| Kill mid-investigation resumes, no duplicated steps | ✅ same run: orchestrator SIGKILLed after 5 steps, restarted, re-attached to the **same** A2A task (`reattachCount` 1); 44 steps, 44 Kafka `agent-step` events with 44 distinct `ce_id`s; transitions Detected → Triaging → Investigating → Proposed once each. Also covered by tests (cancel mid-run, lost task id, agent lost the task) |
| One trace .NET → Python → Node | ✅ same run: orchestrator (dotnet, 58 spans) → rca-agent (python) → mcp-tools (nodejs, 31). Polls used to join the trace (200 of 245 Python spans); fixed by detaching `Activity.Current` during polls (regression test `A2AWireTests`, verified to fail without the fix) |

Earlier runs, kept honestly: the first real run (15:30, `docs/acceptance/phase3-20261128T153039Z.json`)
also passed all checks, but was scored by hand with the verdict script after the demo script crashed
on a connection reset (fixed: retries). That run hit "end is in the future" three times because
the prompt had no current time (fixed) and concluded at confidence 0.73. One later run failed
before starting because the earlier Proposed incident absorbed the new alert (fixed: escalate
endpoint + dedupe after close), and one because LiteLLM had been SIGTERMed (fixed: restart policy).

### Delivered
- **orchestrator (.NET 10)** `services/orchestrator`:
  - Ingest: `POST /webhooks/alertmanager` → stable label fingerprint, deterministic signal id
    (an Alertmanager retry is a no-op), a 10-minute dedupe window → `Signal` via the outbox → `vigil.signals.v1`.
  - Workflow: the signal consumer dedupes on `ce_id` and opens an incident (one open incident per
    fingerprint; repeats bump `signal_count`). It runs on **Microsoft Agent Framework Workflows
    1.28** (triage → investigate → propose) with a `PostgresCheckpointStore : JsonCheckpointStore`.
    `IncidentRunner` resumes every in-flight incident from its latest checkpoint on startup,
    retries a failed run twice, then marks it `Failed`.
  - Durability: each transition and step is written to Postgres together with its CloudEvent in the
    **transactional outbox** (deterministic event ids), and published to Kafka in binary mode with
    `traceparent`. Every write is idempotent (`incident_id, step_id` keys, guarded transitions).
  - A2A: `IAgentClient` wraps the preview A2A .NET SDK 1.0.0-preview4 (one file references it;
    Polly retries; SDK errors are mapped to wrapper exceptions). contextId = `incidentId:investigate`;
    re-attach by saved task id → `ListTasks(contextId)` → send only if none; `TaskNotFound` → re-send.
  - Budgets: wall time (600 s), steps (80), LLM tokens (backstop at 120% of 120k) → cancel the
    task and `Escalated` with the reason. Skills without an agent yet (dlq, perf) → `Escalated`.
  - Boundary validation: `ContractValidator` (NJsonSchema over the contract bundle) on every
    inbound Signal, AgentStep, Diagnosis and every outbound event (closes the Phase 0 gap).
  - API: `GET /incidents`, `GET /incidents/{id}` (transitions, steps, diagnosis, A2A task, traceId).
  - Chiseled image (246 MB), compose service `orchestrator` (:8080, 384 MB limit).
- **rca-agent (Python 3.13)** `services/rca-agent`:
  - A2A v1 server (a2a-sdk 1.3.0, `DefaultRequestHandlerV2`, JSON-RPC at `/a2a`, agent card).
    One long-running task per investigation. Every step is its own artifact (`step-NNNN`, an
    `AgentStep` with cumulative token metadata), so a re-attaching client reads the full ordered
    list. The final artifact is `diagnosis`.
  - LangGraph 1.2.21 loop: plan (hypotheses + the next call that best separates them) → act (one
    MCP call) → … → conclude. Stops when confident (≥ 0.85), when no useful or only a repeated call
    is proposed, or at the tool, token or time budget. The `Diagnosis` is validated against the
    generated Pydantic model (one repair retry); evidence citing tools that were not called is dropped.
  - MCP client (mcp 2.3.0) with an allow-list (`obs.*`, `k8s.*`, `kafka.*`; no `load.*`),
    `execute_tool` spans, and `traceparent` injected via an httpx2 hook. Untrusted blocks are
    presented as data with their quoted boundary; injection flags are reported in steps.
  - LLM via LiteLLM (OpenAI-compatible, temperature 0, JSON mode) with GenAI-semconv `chat` spans.
  - Image (python:3.13.17-slim, 345 MB, non-root), compose service `rca-agent` (:8001, 384 MB).
- Contract `InvestigationRequest` (+ `AlertContext`, `InvestigationBudget`) with valid/invalid
  examples (conformance tests in all three languages).
- `make demo-phase3` (`scripts/demo-phase3.sh` + `demo-phase3-verdict.py`, raw result →
  `docs/acceptance/phase3-*.json`), `scripts/trace-summary.py`, `make incidents`, smoke checks for
  the new services, CI image jobs (orchestrator build; rca-agent build + health/card smoke).
- Also: `POST /incidents/{id}/escalate` (Proposed → Escalated hand-off); ingest dedupe accepts a
  re-fire after the fingerprint's incident closed; prompts state the current UTC time; prompt
  budget (only the 2 newest tool results in full, older ones as the agent's finding + 300 chars);
  LiteLLM fallbacks updated to models that exist (Groq Qwen, OpenRouter Nemotron).
- **Tests:** orchestrator 27 (unit; A2A wire format + trace propagation against a fake JSON-RPC server; store idempotency; workflow happy path, kill/resume, lost task id,
  agent lost the task, budget, agent failure, no-agent skill, resume-after-finish; webhook → Kafka
  → Proposed end to end; dedupe; boundary rejection; health). rca-agent 16 (graph with a scripted
  LLM over an in-process MCP server; A2A JSON-RPC round trip incl. ListTasks by contextId,
  rejection, failure; traceparent reaches a real HTTP MCP server).

### Decisions
- **OOM in lite relies on obs.\* alone; no Docker-socket adapter.** A real leak run showed the working set
  climb to 356 MiB (limit 384 MiB), a new `service_instance_id` (restart), startup logs repeating
  and `ShopflowMemoryHigh` firing. That separates `oom` from the other categories. The
  `OutOfMemoryException` log lines never reach Loki (the dying process can't export), which is
  realistic and documented.
- **Agent Framework workflow for orchestration, Postgres for domain state.** Checkpoints carry ids
  only; executors re-read Postgres and skip recorded work, so replaying a superstep after a crash is safe.
- **Polling `tasks/get`** instead of streaming for re-attach. The task's artifact list is the
  replayable step log; polls are untraced to keep the trace readable.
- **Raw Npgsql + embedded SQL migrations** (advisory-locked) instead of EF Core: the outbox needs
  explicit transactions, and the schema is small.
- **LLM through LiteLLM's OpenAI-compatible API with a small httpx client** (no new LLM SDK). JSON
  mode instead of native tool-calling, so every fallback model works the same way.
- **One trace per incident:** the incident stores the `traceparent` of the span that opened it;
  workflow spans after a restart parent to it.
- Python transitive deps now obey the 2-week rule through uv `exclude-newer`.

---

## Phase 2: mcp-tools (2026-11-28)

**Done-when:** every tool is callable from an MCP client; guards tested. ✅ Locally verified:
`make ci` green, and `make demo-phase2` on the live stack had an MCP client call all 18 tools.
`obs.logql_query` returned 20 real shopflow "Dead-lettered" error lines; `obs.traceql_search` found
shopflow traces; `kafka.peek_dlq` read a 221-message DLQ without committing; `load.start_run` ran
k6 (4 VUs, 20 s: 374 requests, p99 145 ms). The caller's trace id came back from Tempo with 76
mcp-tools spans.

### Delivered
- **`services/mcp-tools`** (Node 24, TS 6 strict): MCP TypeScript SDK **v2.4.0**
  (`createMcpHandler` + `toNodeHandler`, stateless Streamable HTTP; serves 2026-07-28 and 2025-era
  clients) on plain `node:http` next to the health endpoints. 18 tools:
  - `k8s.*` (5, `@kubernetes/client-node` 2.0.2): pods with last-termination reason, describe
    (env values never returned), logs (`previous`), events, deployments. Namespace allow-list.
  - `obs.*` (6): PromQL instant/range (range series summarised + downsampled), LogQL, TraceQL
    search, get trace (span tree), active alerts.
  - `kafka.*` (4, `@confluentinc/kafka-javascript` 1.11.0): topics, consumer lag, DLQ peek
    (assign-only consumer: no group join, no commit), Apicurio schema lookup.
  - `load.*` (3): allow-listed k6 scenarios, async start/poll, one at a time, idempotency key.
- **Guards** (`guards.ts`, `toolkit.ts`): 32 KB result cap (trims the largest arrays and keeps valid
  JSON), 2 KB per untrusted item, untrusted-data blocks with random boundary and injection flags,
  ≤ 6 h windows and ≤ 72 h look-back, input bounds in every schema, Host-header check, 1 MiB
  body limit, upstream timeouts and size cap. Read-only RBAC manifest `deploy/kind/rbac/`.
- **Node OTel** (SDK 3.x line): SERVER span per `/mcp` request continuing the caller's
  `traceparent`; `execute_tool <name>` spans (GenAI conventions); undici spans for upstream calls;
  tool metrics; OTLP logs with trace ids.
- **Image + stack:** `services/mcp-tools/Dockerfile` (node:24-alpine + k6 2.4.0 binary, non-root,
  npm removed, 449 MB: node 126 MB, k6 63 MB). Compose service `mcp-tools` (:8003, 512 MB limit)
  started by `make up`. CI job `mcp-tools-image` builds and smoke-tests it.
- **Tooling:** `make demo-phase2`, `make mcp-logs`; `make smoke` gained a Loki write/read probe, a
  disk check and mcp-tools readiness.
- **Tests (105, Vitest):** guards (unit); obs against fake Prometheus/Loki/Tempo/Alertmanager;
  k8s against a fake Kubernetes API; kafka unit tests plus **Testcontainers Kafka 4.4** integration
  (lag, peek newest/earliest, binary payloads, peek moves no offsets and creates no group); load
  via a fake k6 executable through the real spawn path; an end-to-end test over real HTTP (tools
  list, every tool callable, Host 403, 413, trace propagation into tool spans); static read-only
  checks of source and RBAC.

### Decisions
- **Stateless** MCP endpoint (fresh server per request, per the SDK v2 guidance). Simple to scale
  and restart; nothing to resume.
- **Async load runs** (`start_run` → `get_run`): a multi-minute k6 run would exceed MCP client
  request timeouts.
- **k6 bundled in the mcp-tools image** instead of a k6 sidecar or Docker-in-Docker: no Docker socket, and
  agents can only choose a scenario id and bounded VUs/duration.
- **No Docker-backed `k8s.*` in lite:** it would need the Docker socket (root-equivalent).
- **Injection phrases are flagged, not removed:** removing them would hide evidence; the
  `possible_prompt_injection` flag feeds the Phase 9 injection evals.
- Manual W3C context extraction in `server.ts` instead of `instrumentation-http`, which avoids
  ESM loader hooks.
- `apiError` reports the client's message for non-network failures (a plain-HTTP kubeconfig was
  being misreported as "unreachable").

### Found and fixed in the environment
- Disk at 98% made Loki drop every log while reporting ready (see "Things a new session must
  know"). Pruned 3.8 GB of Docker build cache; added smoke checks.

---

## Phase 1: shopflow, OTel, alerting (2026-11-28)

**Done-when:** a bug flag fires an alert and shows a trace in Tempo. ✅ CI green. Verified with `make demo-phase1`:
`slow_query` → `ShopflowHighLatency` (only on `/orders/{id}`) in about 80 s → Tempo trace with an
801 ms `pg_sleep` DB span.

### Delivered
- **`demo/shopflow`** (.NET 10): orders API on Postgres (seeded with 50k orders), Kafka
  producer, fulfillment consumer, DLQ with `x-*` error headers, trace context across Kafka. Six
  runtime faults: `slow_query`, `n_plus_one`, `bad_pool_size`, `memory_leak`, `poison_message`
  (`schema_drift` | `invalid_payload`), `slow_downstream`. Chiseled image (236 MB). See `demo/shopflow/README.md`.
- **OTel:** `Vigil.ServiceDefaults` exports traces, metrics and logs over OTLP (enabled when
  `OTEL_EXPORTER_OTLP_ENDPOINT` is set). `vigil-service` (Python) does the same, with FastAPI
  instrumentation that excludes health probes.
- **Alerting:** Prometheus 3 (inside LGTM) evaluates `deploy/alertmanager/rules/shopflow.rules.yml`
  (5 symptom-only alerts) → Alertmanager → orchestrator webhook (Phase 3). There are 6 promtool unit
  tests (each alert fires on its symptom and stays quiet when healthy).
- **Stack:** Alertmanager v0.35.0 and shopflow added to Compose. Prometheus, Loki and Tempo ports are
  published for mcp-tools. Topics `shopflow.orders.v1` and `shopflow.orders.dlq`.
- **Tooling:** `make traffic`, `fault-on`/`fault-off`/`faults`, `alerts`, `rules-test`, `demo-phase1`.
  New CI: `observability.yml` (rule checks and tests) and a shopflow image build in `dotnet.yml`.
- **Tests:** 18 shopflow tests (unit tests plus Testcontainers Postgres 18 + Kafka 4.4 integration:
  fulfillment, DLQ headers, slow query, N+1 parity, pool cap, admin API), plus a Python tracing test.

### Measured (2-core Codespace, k6 8 VUs, 4 min, no faults)
8,716 requests, 0 failed checks, p99 103.8 ms overall; worst route p99 193 ms (`POST /orders`);
**no alerts fired**. This baseline confirms the 500 ms latency threshold doesn't false-positive on healthy traffic.

### Decisions
- Alert rules are Prometheus rules evaluated by LGTM's Prometheus. Grafana-managed alerts were
  rejected because the same rule files become `PrometheusRule`s in Phase 8.
- `slow_query` uses a deterministic server-side `pg_sleep` (reproducible evals). The delay is visible
  as a slow DB span, which is the evidence an RCA agent should find.
- `slow_downstream` was added (not in the original list) to cover the `consumer_lag_slow_downstream` category.
- Node OTel moved to Phase 2, where mcp-tools first does real work.
- `memory_leak` default is 32 KB per request, so the working-set alert (for: 1m) fires before the OOM kill.

---

## Phase 0: skeleton (2026-11-28) ✅

**Done-when:** all three toolchains build and test in CI. ✅ CI green after push.

- Dev containers (`dev` 2-core, `full` 4-core). Contracts: 9 JSON Schemas → C#/Python/TS codegen
  with identical type names, cross-language conformance tests, CI drift check.
- Skeletons for all 6 services plus the evals CLI. Compose `lite` stack. Makefile. Per-language CI.
- Decisions: zod generator in-repo (json-schema-to-zod emits zod 3); TS 6.0.3; xunit.v3 on MTP;
  KafkaJS → `@confluentinc/kafka-javascript`; A2A .NET preview packages behind a wrapper.
