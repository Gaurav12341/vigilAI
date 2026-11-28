# Phases

Build log and **session handoff** for Vigil. A new Claude session should read the
"Current status" section first, then CLAUDE.md. Updated at the end of every phase.

---

## Current status (handoff)

_Last updated: 2026-11-28, end of Phase 3 (local `make lint build test` green; `make demo-phase3` passed with a real LLM; CI result pending the owner's push)._

| | |
|---|---|
| **Done** | Phase 0 ✅, Phase 1 ✅, Phase 2 ✅, **Phase 3 ✅**: orchestrator + rca-agent over A2A. `make demo-phase3` passed all 7 checks with a real LLM (`docs/acceptance/phase3-20261128T160752Z.json`) |
| **Next** | **Phase 4: policy + executor + console approvals** (see "Next phase"). Also add the NVIDIA build API key to `.env` (`NVIDIA_API_KEY`) to get a third LiteLLM provider |
| **Where to develop** | Locally (preferred, no Codespaces quota) or Codespaces. Codespaces: 2-core is enough through Phase 7; 4-core from Phase 8 |

### How to resume (new chat / fresh Codespace)

```bash
make env && make bootstrap   # once per Codespace (postCreate does this in the dev containers)
make up                      # infra + shopflow + mcp-tools + rca-agent + orchestrator
make smoke                   # infra + service health (21 checks)
make demo-phase1             # fault -> alert -> slow trace in Tempo (~2 min)
make demo-phase2             # MCP client calls all 18 mcp-tools tools (~1.5 min)
make demo-phase3             # memory_leak -> alert -> Diagnosis, orchestrator SIGKILL + resume, trace check (~6-10 min, needs an LLM key)
make incidents               # orchestrator API: list incidents (GET /incidents/{id} for steps + diagnosis)
make ci                      # lint + build + test, all languages (contracts-check needs a clean git tree)
```

Endpoints (lite stack): Grafana :3000 · Prometheus :9090 · Loki :3100 · Tempo :3200 ·
Alertmanager :9093 · LiteLLM :4000 · Apicurio :8081 · shopflow :8090 · mcp-tools :8003/mcp ·
rca-agent :8001 (A2A JSON-RPC at `/a2a`, card at `/.well-known/agent-card.json`) ·
orchestrator :8080 (`/webhooks/alertmanager`, `/incidents`) · Kafka :9092 · Postgres :5432.

### Local development (no Codespaces hours)

Option A, same environment as Codespaces: install Docker Desktop (on Windows, with the WSL2
backend; clone the repo inside WSL), then open the repo in VS Code → "Dev Containers: Reopen in
Container" → `.devcontainer/dev` (or `full` for kind). `hostRequirements` only apply to Codespaces.

Option B, native: Docker, .NET SDK 10.0.4xx, Node 24, uv 0.13.x (`uv` installs Python 3.13), GNU
make. Then `make env && make bootstrap && make up`.

Either way, put the LLM keys in `.env` (git-ignored). The `tcp_mtu_probing` fix is Codespaces-only
and its failure elsewhere is harmless. A 16 GB machine runs the lite stack (~3 GB with the Phase 3
services) and later the full kind profile.

### Working agreements (owner preferences)

- **Never run `git commit` / `git push`.** Finish the phase, then give the owner a conventional
  commit message (with the `Co-Authored-By` trailer). The owner commits and pushes.
- One phase per session; plan → build → test → summarize → update this file → commit message.
- Pin every dependency to a version **published ≥ 2 weeks ago**, verified against the registry.
  Python: `pyproject.toml` has a uv `exclude-newer` cutoff (move it forward when adding deps);
  the Phase-0 packages listed under `exclude-newer-package` keep their locked versions.
- Integration tests must not depend on test order (xUnit doesn't guarantee it). Give each test its own data.
- Ask before adding a service, a new top-level dependency, or changing a §5 contract.

### Things a new session must know

- **Codespaces network quirk:** TLS handshakes with post-quantum key shares hang unless
  `net.ipv4.tcp_mtu_probing=1` is set. `.devcontainer/post-start.sh` sets it. If `uv sync` or
  Docker pulls hang in the default image, run `sudo sysctl -w net.ipv4.tcp_mtu_probing=1`.
- **Eval integrity:** shopflow fault state must never be visible to agents. No fault metrics, no
  toggle logs, `/admin` and `/health` excluded from traces and HTTP metrics, symptom-only alerts.
  Keep it that way. mcp-tools must not expose shopflow's `/admin` API to agents. The rca-agent
  prompt describes what each category looks like in telemetry, never which fault is injected.
- Contracts: edit `contracts/schemas`, run `make contracts`; never hand-edit generated code.
- xunit.v3 runs on Microsoft.Testing.Platform (`dotnet test --solution Vigil.slnx`).
- TypeScript is pinned to 6.0.x until typescript-eslint supports TS 7.
- **Memory on the 2-core Codespace (7.7 GB):** with the full lite stack up, type-aware ESLint gets
  SIGTERMed (exit 143) during `make lint`. Run `make down` before `make ci`, then `make up`.
  Interrupted test runs can leave Testcontainers behind; `docker ps` and remove non-`vigil-*` ones.
- **Disk space:** the Codespace disk is 32 GB. It was 87% at the start of Phase 3. At ≥ 90% Loki
  silently drops logs (see Phase 2). Each image build regrows ~1–2 GB of build cache:
  `docker builder prune -af` after building.
- **npm 11 `allowScripts`:** install scripts are opt-in (root `package.json`). Only
  `@confluentinc/kafka-javascript` is allowed; a new native dependency needs `npm install-scripts approve <pkg>`.
- **OTel JS SDK 3.x** (`sdk-node` 0.301.x): `SimpleSpanProcessor({ exporter })` takes an options
  object, and logs live in `@opentelemetry/api` (`logs`), not `api-logs`.
- mcp-tools is consumed over MCP Streamable HTTP at `http://mcp-tools:8003/mcp` (compose network) or
  `http://localhost:8003/mcp`. The Host allow-list (`MCP_ALLOWED_HOSTS`) must include the name the agents use.
- **Phase 3 gotchas (all handled in code, keep them in mind):**
  - Agent Framework checkpoints must be stored **verbatim** (`text`, not `jsonb`): jsonb reorders
    keys and System.Text.Json polymorphism needs `$type` first.
  - The framework reports a cancelled executor as an `ExecutorFailedEvent`, not an exception;
    `IncidentRunner` rethrows on cancellation so a shutdown is never mistaken for a failure.
  - A2A data parts are protobuf `Value`s: **every number arrives as a double** (`4000.0`). The
    orchestrator reads token counts with `GetDouble()`; Pydantic (lax) turns `10.0` back into `10`.
  - mcp 2.x uses **httpx2**, not httpx: the OTel httpx instrumentation doesn't see MCP requests,
    so `McpToolbox` injects `traceparent` with an httpx2 request hook.
  - The MCP client's anyio task group wraps errors raised inside `async with` in an
    `ExceptionGroup`; `McpToolbox.__aexit__` unwraps the caller's own exception.
  - Generated C# enums carry their JSON converter on properties, not the type: use
    `IncidentStore.Wire()` for wire strings.
  - The A2A Python SDK traces its own internals (~200 spans per task);
    `OTEL_INSTRUMENTATION_A2A_SDK_ENABLED=false` turns that off.
  - Npgsql probes for Kerberos (`libgssapi_krb5`), which the chiseled image lacks: the connection
    string sets `GSS Encryption Mode=Disable`.
  - Python `urllib` to `localhost` can hang on IPv6; scripts use `127.0.0.1`.
- **LLM free tiers (measured 2026-11-28, see `deploy/litellm/config.yaml`):** Groq 1,000 req/day and
  **8,000 tokens/min** per model (headers `x-ratelimit-*`), ~200K tokens/day. OpenRouter `:free`:
  20 req/min, **50 req/day** (1,000 after $10 of credits ever). One RCA investigation used **~42K
  tokens and 21 LLM calls**, so Groq alone allows ~4–5 investigations/day: plan Phase 9 eval runs
  over several days, with response caching, and record the model that actually answered.
  Groq removed `llama-3.3-70b-versatile` (404); the Groq fallback is `qwen/qwen3.8-27b`. OpenRouter's
  free Gemma is often 429 upstream; `nemotron-3.5-super-vl:free` is the next fallback.
  NVIDIA build API (`NVIDIA_API_KEY`): `nemotron-3.5-super-vl-120b-a12b` works (~2–5 s); Kimi K3.1 and
  GLM 5.3 timed out at 120 s, Mistral Large 4 took 60 s. Free credits are finite (no headers expose
  them; check build.nvidia.com). Gemini (`GEMINI_API_KEY`): free-tier Flash 3.6–3.8 returned 503
  "high demand"; `gemini-3.5-flash-lite` works (~1 s); 2.5 Flash is retired for new keys. Gemini
  limits are per project and only visible in AI Studio (aistudio.google.com/rate-limit).
  Fallback order: Groq gpt-oss-120b → Groq Qwen → OpenRouter Gemma → OpenRouter Nemotron → NVIDIA
  Nemotron → Gemini Flash-Lite. Evals (Phase 9) run Groq-only with fallbacks off.
- **Owner decision (2026-11-28): stay on Groq's free tier; no paid credits.** Phase 9 runs real-LLM
  evals within that budget: ~4–5 investigations/day, about **10 over 2 days**. Real-LLM numbers
  must be reported with their n; the full scenario suite still runs with a mocked LLM (CI).
  CLAUDE.md §9 (≥ 20 RCA × ≥ 3 runs) needs updating to match; proposed to the owner, pending approval.
- **LiteLLM was SIGTERMed** once under memory pressure (like ESLint): it now has `restart: unless-stopped`.
- Shared contracts gained `InvestigationRequest` (+ `AlertContext`, `InvestigationBudget`): the A2A
  input to rca-agent. No §5 Kafka contract changed.

### Next phase: Phase 4, policy + executor + console approvals

Done when: alert → diagnosis → approve → fix → verified → resolved, end to end.

- **orchestrator:** after `Proposed`, build a `RemediationProposal` from the `Diagnosis`
  (`vigil.proposals.v1`), with risk, blast radius, rollback plan and verification check. Policy:
  default human approval; `AUTO_APPROVE=true` → low-risk actions in `shopflow` only. Consume
  `vigil.decisions.v1` (idempotent on `ce_id`). Deterministic executor module (no LLM): allow-list,
  bounded params, dry-run first, apply, verify with the proposal's PromQL, roll back on failure →
  `vigil.actions.v1`. In lite there is no cluster: the executor needs a Docker-Compose adapter
  for `restart_deployment` (it would need the Docker socket on the orchestrator only; decide and ask)
  or a kind-only executor with a simulated lite adapter.
- **console:** minimal Incidents list + detail with Approve/Reject (writes `ApprovalDecision` + audit log).
- Workflow: add the approval wait as an Agent Framework external request (`RequestPort`), so a
  pending approval survives restarts in the checkpoint.

### Backlog / known gaps (carried forward)

- Proposed incidents stay open until Phase 4 (approve/reject/resolve); `POST /incidents/{id}/escalate`
  hands one to a human. `make demo-phase3` escalates leftovers from earlier runs before starting.
- One investigation mixed models once (a Groq 8K TPM limit pushed one call to the Qwen fallback).
  Fine for the demo; Phase 9 must record per-call models and treat mixed runs separately.
- rca-agent uses an in-memory A2A task store: an **rca-agent** restart loses the running task.
  The orchestrator detects `TaskNotFound` and re-sends under the same contextId (tested); steps
  already recorded stay. A durable task store (`DatabaseTaskStore`) is an option for later.
- The orchestrator polls `tasks/get` (1.5 s, polls are untraced). Push notifications or
  `SubscribeToTask` streaming would cut latency; not needed yet.
- Resolved alerts are ignored at ingest (verification in Phase 4 reads metrics directly).
- No k8s-level alerts (OOMKilled, CrashLoopBackOff) in the lite profile; they arrive with kube-state-metrics in Phase 8.
- In lite, OOM evidence is metrics + restart only: the dying .NET process can't flush its OTLP
  log batch, so the `OutOfMemoryException` lines never reach Loki (they are in `docker logs`).
- LiteLLM response caching and spend tracking: Phase 9. Ollama fallback: not in the stack yet.
- mcp-tools: `k8s.*` is verified against a fake API server only; kind-backed run in Phase 8.
- mcp-tools: Kafka has no ACLs in lite, so Kafka read-only access is enforced in code and by tests (Strimzi ACLs in Phase 8).
- mcp-tools: load runs are kept in memory (lost on restart). Revisit if Phase 6 needs durability.
- No auth on `/mcp`, `/a2a` or the orchestrator API (compose network only). Add bearer tokens or NetworkPolicies in Phase 8.
- shopflow's OTLP log bodies are the message template; structured values sit in attributes.
  Consider `IncludeFormattedMessage = true` in `Vigil.ServiceDefaults`.
- The shopflow consumer schema isn't registered in Apicurio yet; register it for DLQ triage (Phase 5).
- ADRs (polyglot split, A2A vs REST, Kafka + Postgres checkpoints vs Temporal, ...) are due in Phase 10;
  Phase 3 decisions are recorded below.

---

## Phase overview

| Phase | Deliverable | Status |
|---|---|---|
| 0 | Monorepo skeleton, contracts + codegen, Makefile, Compose `lite`, CI | ✅ |
| 1 | shopflow + OTel → LGTM + Alertmanager, seedable bugs | ✅ |
| 2 | mcp-tools (Node) with all 4 tool namespaces | ✅ |
| 3 | orchestrator ingest + durable workflow + rca-agent over A2A | ✅ |
| 4 | Policy + executor + console approvals | ⏳ |
| 5 | dlq-agent (.NET) + replay ledger | ⏳ |
| 6 | perf-agent (Python) + k6 | ⏳ |
| 7 | Console polish (3 screens, SSE) | ⏳ |
| 8 | kind + Helm + Strimzi + Chaos Mesh `full` profile | ⏳ |
| 9 | Eval suites + results | ⏳ |
| 10 | README, architecture, ADRs, demo | ⏳ |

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
