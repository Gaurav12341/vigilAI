# Phases

Session handoff for Vigil. A new session reads **this file**, then CLAUDE.md. Keep it short:
build logs go to [docs/phases/history.md](docs/phases/history.md), gotchas and provider notes to
[docs/dev-notes.md](docs/dev-notes.md). Update at the end of every phase.

## Current status

_Last updated: 2026-11-28, end of Phase 4a (orchestrator: policy + deterministic executor)._

| | |
|---|---|
| **Done** | Phases 0–3 ✅ ([phase 3 acceptance](docs/acceptance/phase3-20261128T160752Z.json)). **Phase 4a ✅ in code + tests** (89 orchestrator tests green, fake cluster); live `make demo-phase4` not yet run (needs the owner's OK for the LLM) |
| **Next** | **Phase 4b: console** (3 screens, SSE, approvals via `vigil.decisions.v1`, Playwright), then run `make demo-phase4` — see below |
| **Plan changes (owner, 2026-11-28)** | Argo CD, Strimzi and Chaos Mesh dropped; the kind profile is minimal (Phase 8); console polish merged into Phase 4 (Phase 7 gone); real-LLM evals budgeted to ~10 investigations on Groq (CLAUDE.md §9) |
| **LLM** | Groq free tier only for evals (~200K tokens/day, 8K/min). rca-agent now runs a no-LLM baseline evidence pack and prompt-cache-friendly prompts; **re-measure tokens per investigation** with the next real run (was ~42K before these changes). Ask the owner before any real-LLM run |

### Resume

```bash
make env && make bootstrap   # once per machine/Codespace
make up && make smoke        # stack + 21 health checks
make incidents               # orchestrator API
make ci                      # on the 2-core Codespace: `make down` first (memory)
```

Demos: `make demo-phase1` (alert → trace), `make demo-phase2` (all MCP tools),
`make demo-phase3` (OOM → Diagnosis, orchestrator SIGKILL + resume, cross-language trace;
**uses the LLM**, ask first), `make demo-phase4` (OOM → proposal → SIGKILL while awaiting approval
→ approve → executor fix → verified; **uses the LLM**, the script asks). CLI approval until the
console exists: `make decide ID=inc-… DECISION=approved|rejected`.

Endpoints: Grafana :3000 · Prometheus :9090 · Loki :3100 · Tempo :3200 · Alertmanager :9093 ·
LiteLLM :4000 · Apicurio :8081 · shopflow :8090 · mcp-tools :8003/mcp · rca-agent :8001
(`/a2a`, agent card) · orchestrator :8080 (`/webhooks/alertmanager`, `/incidents`) · Kafka :9092 ·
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

### Phase 4 (split: 4a orchestrator ✅, 4b console ⏳)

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

**4b (next session):** console (Next.js + shadcn/ui): Incidents list, Incident detail (live step
timeline via SSE from Kafka, evidence, proposal card with Approve/Reject, Tempo link), Benchmarks
placeholder. BFF publishes `ApprovalDecision` (same CloudEvent as `scripts/decide.sh`) and writes
an `audit_log` row (actor = user) in one outbox transaction. UI skills installed in
`.claude/skills/` (emil-design-eng, animate, choreograph, review-animations, design-taste-frontend).
Then: Playwright smoke, `make demo-phase4` with the owner's OK, README status.

### Backlog

- **Lite caveat:** shopflow fault flags are in memory, so a container restart also clears the
  injected fault. Any restart "fixes" any lite fault: fine for the Phase 4 loop, but Phase 9 evals
  must not score fix quality on restarts in lite (persist fault flags across restarts, or score on kind).
- Incidents whose checkpoint predates a workflow graph change are escalated ("incompatible
  checkpoint"), not resumed (the Phase 3 leftovers in the dev DB were).
- rca-agent keeps A2A tasks in memory (an rca-agent restart → orchestrator re-sends; tested).
- Orchestrator polls `tasks/get` every 1.5 s; streaming/push later if latency matters.
- Resolved alerts ignored at ingest; `POST /incidents/{id}/escalate` hands a Proposed incident to a human.
- Lite OOM evidence is metrics + restart only (the dying process can't flush its OTLP logs).
- No auth on `/mcp`, `/a2a`, orchestrator API (compose network only); add tokens on kind (Phase 8).
- Kafka read-only for mcp-tools is enforced in code (no broker ACLs, also not on kind).
- mcp-tools load runs are in memory; `k8s.*` tested against a fake API until Phase 8.
- LiteLLM response caching + per-call model recording: Phase 9. Register shopflow's consumer schema in Apicurio: Phase 5.
- ADRs due in Phase 10 (decisions so far are in docs/phases/history.md).

## Phase overview

| Phase | Deliverable | Status |
|---|---|---|
| 0 | Monorepo skeleton, contracts + codegen, Makefile, Compose `lite`, CI | ✅ |
| 1 | shopflow + OTel → LGTM + Alertmanager, seedable bugs | ✅ |
| 2 | mcp-tools (Node) with all 4 tool namespaces | ✅ |
| 3 | orchestrator ingest + durable workflow + rca-agent over A2A | ✅ |
| 4 | Policy + executor + console (3 screens, SSE, approvals) | ⏳ next |
| 5 | dlq-agent (.NET) + replay ledger | ⏳ |
| 6 | perf-agent (Python) + k6 | ⏳ |
| 7 | _(merged into Phase 4)_ | — |
| 8 | Minimal kind profile (one Helm chart, single-broker Kafka, Postgres, kube-state-metrics) | ⏳ |
| 9 | Eval suites (full suite mocked; ~10 real-LLM investigations) | ⏳ |
| 10 | README, Mermaid architecture, ADRs, demo script/video | ⏳ |
