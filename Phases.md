# Phases

Session handoff for Vigil. A new session reads **this file**, then CLAUDE.md. Keep it short:
build logs go to [docs/phases/history.md](docs/phases/history.md), gotchas and provider notes to
[docs/dev-notes.md](docs/dev-notes.md). Update at the end of every phase.

## Current status

_Last updated: 2026-12-01, end of Phase 5 (dlq-agent + replay ledger, live acceptance on the lite stack)._

| | |
|---|---|
| **Phase 4** | Phase 4 acceptance: [phase4-20261130T191549Z.json](docs/acceptance/phase4-20261130T191549Z.json) (11/11 checks, Resolved, 3,744 tokens; see the lite caveat below). Earlier run [phase4-20261130T190358Z.json](docs/acceptance/phase4-20261130T190358Z.json) failed its dry run (no CPU limit on shopflow, fixed) |
| **Done** | Phases 0–5 ✅. Phase 5 acceptance (real LLM, lite): all 5 DLQ scenarios pass, **0 duplicate replays**, 1,000 seeded dead letters: [phase5-20261201T145639Z.json](docs/acceptance/phase5-20261201T145639Z.json) (drift, invalid, mixed pass; timeout + code-bug failed on a scenario-isolation bug, see below) + rerun [phase5-20261201T152119Z.json](docs/acceptance/phase5-20261201T152119Z.json) (timeout, code-bug pass) |
| **Next** | **Phase 6: perf-agent (Python) + k6** (statistically significant p99 improvement on the seeded pool-size bug) |
| **Plan changes (owner, 2026-11-28)** | Argo CD, Strimzi and Chaos Mesh dropped; the kind profile is minimal (Phase 8); console polish merged into Phase 4 (Phase 7 gone); real-LLM evals budgeted to ~10 investigations on Groq (CLAUDE.md §9) |
| **LLM** | Groq free tier only for evals (~200K tokens/day, 8K/min). rca-agent now runs a no-LLM baseline evidence pack and prompt-cache-friendly prompts; tokens per investigation measured **2,850 and 3,744** in the two Phase 4 demo runs, plus an unplanned `ShopflowHighLatency` investigation during run 1 that used **18,061** (n=3; was ~42K before the cuts). Any alert starts an investigation while the stack is up: `make down` when idle. That latency incident (`inc-01a22dd94dad7de98664`) is still AwaitingApproval for the owner to try in the console. Ask the owner before any real-LLM run |

### Resume

```bash
make env && make bootstrap   # once per machine/Codespace
make up && make smoke        # stack + 23 health checks
make incidents               # orchestrator API
make ci                      # on the 2-core Codespace: `make down` first (memory)
```

Demos: `make demo-phase5` (5 DLQ scenarios, ~25 min, **real LLM**, asks first; `SCENARIOS="dlq-mixed"`
for one), `make demo-phase1` (alert → trace), `make demo-phase2` (all MCP tools),
`make demo-phase3` (OOM → Diagnosis, orchestrator SIGKILL + resume, cross-language trace;
**uses the LLM**, ask first), `make demo-phase4` (OOM → proposal → SIGKILL while awaiting approval
→ approve in the console → executor fix → verified; **uses the LLM**, the script asks; `MANUAL=1` lets
you click Approve yourself at http://localhost:3001). Console: incidents, live timeline, approvals. CLI approval until the
console exists: `make decide ID=inc-… DECISION=approved|rejected`.

Endpoints: Grafana :3000 · Prometheus :9090 · Loki :3100 · Tempo :3200 · Alertmanager :9093 ·
LiteLLM :4000 · Apicurio :8081 · shopflow :8090 · mcp-tools :8003/mcp · rca-agent :8001
(`/a2a`, agent card) · dlq-agent :8002 (`/a2a`, agent card) · orchestrator :8080 (`/webhooks/alertmanager`, `/incidents`) · Kafka :9092 ·
Postgres :5432.

### Working agreements

- Never run `git commit` / `git push`; hand the owner a conventional commit message.
- One phase per session (split big phases into a/b sessions); plan → build → test → summarize →
  update this file → commit message.
- Pin dependencies to versions published ≥ 2 weeks ago (Python: uv `exclude-newer` in
  `pyproject.toml`). Ask before adding a service, a top-level dependency or changing a §5 contract.
- Tests never depend on order; real-LLM runs only with the owner's OK.

### Must know (details in [docs/dev-notes.md](docs/dev-notes.md))

- Codespaces: `net.ipv4.tcp_mtu_probing=1` (post-start) or TLS hangs; 7.7 GB RAM: low memory
  SIGTERMs the biggest process (ESLint, LiteLLM); disk ≥ 90% silently breaks Loki, so
  `docker builder prune -af` after image builds.
- Eval integrity: fault state is never visible to agents (no fault metrics/logs, symptom-only alerts).
- Contracts: edit `contracts/schemas`, `make contracts`, never hand-edit generated code.
- Agent Framework checkpoints are stored verbatim (`text`); A2A numbers arrive as doubles;
  mcp 2.x uses httpx2 (manual `traceparent`); A2A polls must not carry the incident trace.

### Phase 5b ✅ (live DLQ scenarios, console, shopflow faults)

**Owner decisions (2026-12-01):** live acceptance with the real LLM on all 5 scenarios; timeout and
code-bug dead letters come from new shopflow fault paths (not seeded directly).

- **shopflow:** `slow_downstream` gains `timeoutMs`/`attempts` (timeouts → DLQ `downstream_timeout`);
  new fault `consumer_bug` (a real `NullReferenceException` → DLQ `processing` after 3 attempts).
  Non-transient consumer errors are now dead-lettered after 3 attempts instead of retried forever.
- **mcp-tools:** `kafka.peek_dlq` takes `partition` + `offset` (a window of one partition).
  `DlqTriageRequest.ranges` (optional) carries the claimed offsets; dlq-agent samples start, middle
  and end of the range (≤ tool budget), so an older cluster in a burst is seen (`dlq-mixed`: 34 drift
  + 17 invalid sampled out of 300).
- **Watcher:** claims when the DLQ has been *quiet* for 20 s (burst ended), at 1,000 messages, or after 5 min.
- **Console:** "Dead-letter triage" card (fixes, validation, transforms, ledger counts); Playwright
  smoke checks it on a resolved DLQ incident.
- **Scenarios:** `evals/scenarios/dlq-*.yaml` (5, 1,000 dead letters): drift 300, invalid 150, mixed
  200+100, timeout 150, code bug 100. `scripts/demo-phase5.py` seeds through shopflow, approves in the
  console (BFF), reads Kafka back (duplicate replay ids, replays dead-lettered again), checks orders
  are FULFILLED, silences shopflow alerts during the run (no RCA spend) and writes raw JSON.

**Acceptance (2026-12-01, real LLM through LiteLLM `vigil-default`, n=1 run per scenario):**

| Scenario | Outcome | Clusters (LLM) | Replayed | Quarantined | Orders fulfilled | Duplicates |
|---|---|---|---|---|---|---|
| dlq-schema-drift | Resolved | schema_drift → json_transform (51/51 valid) | 300 | 0 | 300/300 | 0 |
| dlq-invalid-payload | Resolved | invalid_payload → quarantine | 0 | 150 | 0/150 (expected) | 0 |
| dlq-mixed | Resolved | drift → json_transform (34/34), invalid → quarantine | 200 | 100 | 200/300 (expected) | 0 |
| dlq-downstream-timeout | Resolved | downstream_timeout → retry_with_backoff (51/51) | 150 | 0 | 150/150 | 0 |
| dlq-code-bug | Escalated | code_bug → escalate | 0 | 0 | 0/100 (expected) | 0 |

6 LLM calls, 7,035 tokens for the 5 passing runs (1,091–1,300 per call); 0 replays dead-lettered
again. **First-run failures, kept in the record:** shopflow treated the new `DownstreamTimeoutException`
as a transient outage (2 s backoff), so timeout seeding was slow and its leftovers merged into the
code-bug incident (151 messages, 2 clusters, both classified correctly by the LLM). Its replays hit
the still-active consumer bug, and verification correctly failed the incident (137 replays
dead-lettered again → `Failed`, not `Resolved`); the backlog then escalated as code_bug. Fixed
(short pause for timeouts; the script drains the consumer and clears backlog between scenarios) and
rerun. Across the session: 9 LLM calls, 10,424 tokens. **Caveat:** the recorded model is the LiteLLM
alias `vigil-default`; which provider answered is not captured yet (Phase 9 backlog item).

### Phase 5a ✅ (dlq-agent, watcher, replay ledger)

Done when (5a): DLQ messages → watcher claim → dlq-agent fixes → `replay_dlq` proposal → approval →
replay through the ledger with **0 duplicates, also across crashes** → verified; all in tests.

- **`libs/dotnet/Vigil.Dlq`** (shared rules, no I/O): `ErrorSignature` (error type + masked message +
  payload-shape hash), `JsonTransform` (rename/set/remove/cast over JSON Pointers, `*` = every array
  element, ≤ 20 ops), `ConsumerSchema` (NJsonSchema), `ReplayPlanner` (per message: replay / quarantine /
  leave for human / unmatched / fix failed; nothing replays unless it passes the consumer schema). The
  agent validates on the sample and the executor replays with this same code.
- **dlq-agent** (.NET, A2A server `A2A.AspNetCore` preview4, MCP C# client 2.4.0, Agent Framework
  `ChatClientAgent` 1.28 over LiteLLM): `kafka.peek_dlq` (≤ 50) + `kafka.schema_lookup` → deterministic
  clusters + schema diff (candidate renames) → **one LLM call per cluster** (JSON, payloads fenced by
  mcp-tools' boundary) → rule check (classification ↔ fix type) → validation on the sample; a failing
  json_transform gets one retry with the errors, then becomes `escalate`. Artifacts `step-NNNN` + `fix-N`.
- **New A2A contract `DlqTriageRequest`** (not a §5 Kafka topic; like Phase 3's `InvestigationRequest`).
- **Orchestrator**: `DlqWatcher` (end offsets of allow-listed DLQs; settle 20 s; claims ranges + emits a
  `dlq_watcher` Signal in one transaction; waits while a DLQ incident for the topic is open), routing to
  dlq-agent, `replay_dlq` proposal from `DlqProposalBuilder` (topic/ranges/target from the orchestrator,
  never from the agent or message headers), executor `RemediationExecutor.Replay.cs`, migration
  `003_dlq.sql` (`dlq_watch`, `dlq_claims`, `dlq_fixes`, `replay_ledger`), `GET /incidents/{id}` → `dlq`.
- **Exactly-once replay**: ledger PK = DLQ coordinate; batches marked `producing` with the target's end
  offsets before Kafka sees them; on resume, in-doubt rows are looked up in the target topic by
  `x-vigil-replay-id` (found → produced, missing → sent again). Tested with crashes before and after a
  batch reaches Kafka (`DlqTests`): 45/45 delivered, 0 duplicates.
- **Verification**: shopflow now labels re-dead-lettered replays `replay_incident=<id>`; the check is
  "none of this incident's replays dead-lettered again within 2 min" + every planned replay delivered.
- Compose: `dlq-agent` (:8002, 256m), orchestrator `DlqTopics`/Apicurio env, mcp-tools `SCHEMA_GROUPS=vigil,shopflow`;
  `register-schemas.sh` registers `shopflow/shopflow.orders.v1`.
- Tests: Vigil.Dlq 23, dlq-agent 18 (incl. A2A round trip through the SDK), orchestrator 93 + 12 DLQ unit
  (4 DLQ integration on Testcontainers). Whole .NET suite: 183 passed.

### Phase 4 ✅ (4a orchestrator, 4b console)

Done when: alert → diagnosis → **approve in the console** → fix by the deterministic executor →
verified → resolved, with automatic rollback on failed verification; an approval pending while the
orchestrator is killed still works after restart; Playwright smoke test green.

**Owner decisions (2026-11-28):** lite executor acts through a Docker **socket proxy**
(`wollomatic/socket-proxy`, allows only inspect/restart/update of `vigil-shopflow-1`, only from the
orchestrator, internal network); proposal risk/blast radius/rollback/verification come from a
**deterministic catalog** (LLM picks only action + params); `AUTO_APPROVE=true` = low risk in
`shopflow` only; approval wait = Agent Framework **RequestPort + Postgres decision record**.

**4a (done):** `Remediation/` (ActionCatalog, ProposalBuilder, ApprovalPolicy), `Executor/`
(RemediationExecutor, IClusterAdapter, DockerAdapter, PrometheusQuery), `ExecuteExecutor` behind the
`approval` RequestPort, `DecisionConsumer` (`vigil.decisions.v1`, dedupe on `ce_id`, first decision
wins), migration `002_remediation.sql` (proposals, approval_decisions, action_runs, audit_log),
`GET /incidents/{id}` now returns proposal/decision/action/audit. Lite adapter supports
`restart_deployment` + `patch_resources`; other allow-listed actions fail their dry run until kind.

**4b (done):** `services/console` (Next.js 16, Tailwind v4, shadcn-style components, no motion
library): Incidents list, Incident detail (state rail, live step timeline via SSE from Kafka
coloured by service language, diagnosis/evidence, proposal card with Approve/Reject, action result,
audit trail, "View trace" → Grafana/Tempo), Benchmarks (reads `evals/results/`, empty until Phase 9).
BFF validates with zod, checks the incident still waits for this proposal, then writes the
`audit_log` row and a `console_outbox` row in one transaction; the outbox loop publishes the
`ApprovalDecision` CloudEvent. Tests: 12 Vitest (BFF), Playwright smoke (4) + `approve.spec.ts`
(used by the demo).

**Acceptance (2026-11-30, real LLM, n=1 passing run):** memory_leak → ShopflowMemoryHigh → `oom`
diagnosis → `patch_resources` memoryLimit 384Mi→576Mi (medium risk) → orchestrator SIGKILLed while
AwaitingApproval, still waiting after restart → Approve clicked in the console (Playwright) →
dry run → real `docker update` via the socket proxy → verification (max working set 144.7 MiB < 250 MiB
over 120 s) → **Resolved**. **Caveat:** shopflow was OOM-restarted at its 384 MiB limit 36 s
*before* the patch was applied, and a lite restart clears the fault flag, so verification passed
because of that restart, not because of the patch. The loop (approval, durability, apply,
verify) is shown; fix quality is not. The first run's `patch_resources` (with `cpuLimit`) was
correctly refused by the dry run because shopflow had no CPU limit; compose now sets `cpus: 1.0`.

### Backlog

- **Lite caveat:** shopflow fault flags are in memory, so a container restart also clears the
  injected fault. Any restart "fixes" any lite fault: fine for the Phase 4 loop, but Phase 9 evals
  must not score fix quality on restarts in lite (persist fault flags across restarts, or score on kind).
  The Phase 4 acceptance run hit exactly this (OOM restart before the patch); the demo should also
  record whether shopflow restarted between proposal and verification.
- Rollback path verified in integration tests (fake cluster), not yet in a live run.
- Incidents whose checkpoint predates a workflow graph change are escalated ("incompatible
  checkpoint"), not resumed (the Phase 3 leftovers in the dev DB were).
- rca-agent keeps A2A tasks in memory (an rca-agent restart → orchestrator re-sends; tested).
- Orchestrator polls `tasks/get` every 1.5 s; streaming/push later if latency matters.
- Resolved alerts ignored at ingest; `POST /incidents/{id}/escalate` hands a Proposed incident to a human.
- Lite OOM evidence is metrics + restart only (the dying process can't flush its OTLP logs).
- No auth on `/mcp`, `/a2a`, orchestrator API (compose network only); add tokens on kind (Phase 8).
- Kafka read-only for mcp-tools is enforced in code (no broker ACLs, also not on kind).
- mcp-tools load runs are in memory; `k8s.*` tested against a fake API until Phase 8.
- LiteLLM response caching + per-call model recording: Phase 9. dlq-agent records `ChatResponse.ModelId`,
  which LiteLLM fills with the alias (`vigil-default`); the real provider/model needs LiteLLM's
  `x-litellm-model-*` response headers or fallbacks off.
- DLQ and RCA both react to dead letters in production (`ShopflowDeadLetters` → RCA). The Phase 5 demo
  silences shopflow alerts; deciding how the two skills share such an incident is open.
- dlq-agent keeps A2A tasks in memory (like rca-agent).
- DLQ watcher starts at the end of a DLQ it has never seen (`DlqStartFrom=latest`): older dead letters are not triaged.
- A replayed message that fails again lands back in the DLQ with its `x-vigil-*` headers; the next DLQ incident may replay it once more (new coordinate). Bounded by humans, not by code.
- ADRs due in Phase 10 (decisions so far are in docs/phases/history.md).

## Phase overview

| Phase | Deliverable | Status |
|---|---|---|
| 0 | Monorepo skeleton, contracts + codegen, Makefile, Compose `lite`, CI | ✅ |
| 1 | shopflow + OTel → LGTM + Alertmanager, seedable bugs | ✅ |
| 2 | mcp-tools (Node) with all 4 tool namespaces | ✅ |
| 3 | orchestrator ingest + durable workflow + rca-agent over A2A | ✅ |
| 4 | Policy + executor + console (3 screens, SSE, approvals) | ✅ |
| 5 | dlq-agent (.NET) + replay ledger | ✅ |
| 6 | perf-agent (Python) + k6 | ⏳ |
| 7 | _(merged into Phase 4)_ | — |
| 8 | Minimal kind profile (one Helm chart, single-broker Kafka, Postgres, kube-state-metrics) | ⏳ |
| 9 | Eval suites (full suite mocked; ~10 real-LLM investigations) | ⏳ |
| 10 | README, Mermaid architecture, ADRs, demo script/video | ⏳ |
