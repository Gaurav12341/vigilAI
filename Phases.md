# Phases

Build log and **session handoff** for Vigil. A new Claude session should read the
"Current status" section first, then CLAUDE.md. Updated at the end of every phase.

---

## Current status (handoff)

_Last updated: 2026-11-28, end of Phase 2 (local `make ci` green; CI result pending the owner's push)._

| | |
|---|---|
| **Done** | Phase 0 ✅, Phase 1 ✅ (CI-green). Phase 2 ✅ built and verified locally: `make ci` green, `make demo-phase2` passes on the live stack |
| **Next** | **Phase 3: orchestrator ingest + durable workflow + rca-agent over A2A**. See "Next phase" below |
| **Where to develop** | Locally (preferred, no Codespaces quota) or Codespaces. See "Local development" below. Codespaces: 2-core is enough through Phase 7; 4-core from Phase 8 |

### How to resume (new chat / fresh Codespace)

```bash
make env && make bootstrap   # once per Codespace (postCreate does this in the dev containers)
make up                      # Kafka, Postgres, Apicurio, LiteLLM, LGTM, Alertmanager, shopflow
make smoke                   # infra health check (15 checks)
make demo-phase1             # fault -> alert -> slow trace in Tempo (~2 min)
make demo-phase2             # MCP client calls all 18 mcp-tools tools on the live stack (~1.5 min)
make ci                      # lint + build + test, all languages (contracts-check needs a clean git tree)
```

Endpoints (lite stack): Grafana :3000 · Prometheus :9090 · Loki :3100 · Tempo :3200 ·
Alertmanager :9093 · LiteLLM :4000 · Apicurio :8081 · shopflow :8090 · mcp-tools :8003/mcp ·
Kafka :9092 · Postgres :5432.

### Local development (no Codespaces hours)

Option A, same environment as Codespaces: install Docker Desktop (on Windows, with the WSL2
backend; clone the repo inside WSL), then open the repo in VS Code → "Dev Containers: Reopen in
Container" → `.devcontainer/dev` (or `full` for kind). `hostRequirements` only apply to Codespaces.

Option B, native: Docker, .NET SDK 10.0.4xx, Node 24, uv 0.13.x (`uv` installs Python 3.13), GNU
make. Then `make env && make bootstrap && make up`.

Either way, put the LLM keys in `.env` (git-ignored). The `tcp_mtu_probing` fix is Codespaces-only
and its failure elsewhere is harmless. A 16 GB machine runs the lite stack (~2.2 GB) and later the
full kind profile.

### Working agreements (owner preferences)

- **Never run `git commit` / `git push`.** Finish the phase, then give the owner a conventional
  commit message (with the `Co-Authored-By` trailer). The owner commits and pushes.
- One phase per session; plan → build → test → summarize → update this file → commit message.
- Pin every dependency to a version **published ≥ 2 weeks ago**, verified against the registry.
- Integration tests must not depend on test order (xUnit doesn't guarantee it). Give each test its own data.
- Ask before adding a service, a new top-level dependency, or changing a §5 contract.

### Things a new session must know

- **Codespaces network quirk:** TLS handshakes with post-quantum key shares hang unless
  `net.ipv4.tcp_mtu_probing=1` is set. `.devcontainer/post-start.sh` sets it. If `uv sync` or
  Docker pulls hang in the default image, run `sudo sysctl -w net.ipv4.tcp_mtu_probing=1`.
- **Eval integrity:** shopflow fault state must never be visible to agents. No fault metrics, no
  toggle logs, `/admin` and `/health` excluded from traces and HTTP metrics, symptom-only alerts.
  Keep it that way. mcp-tools must not expose shopflow's `/admin` API to agents.
- Contracts: edit `contracts/schemas`, run `make contracts`; never hand-edit generated code.
- xunit.v3 runs on Microsoft.Testing.Platform (`dotnet test --solution Vigil.slnx`).
- TypeScript is pinned to 6.0.x until typescript-eslint supports TS 7.
- Alertmanager posts to `http://orchestrator:8080/webhooks/alertmanager`. That endpoint is built in
  Phase 3; until then deliveries fail (expected, visible in Alertmanager logs).
- **Disk space:** the Codespace disk is 32 GB and was 98% full during Phase 2. Loki then rejects
  every push ("Ingester is shutting down", HTTP 503) while still reporting ready, so logs silently
  vanish. `make smoke` now writes and reads back a Loki line and fails at ≥ 90% disk. Free space
  with `docker builder prune -f` (build cache regrows ~0.5 GB per image build) and
  `npm cache clean --force`.
- **npm 11 `allowScripts`:** install scripts are opt-in (root `package.json`). Only
  `@confluentinc/kafka-javascript` (fetches its prebuilt librdkafka) is allowed; a new native
  dependency needs `npm install-scripts approve <pkg>`.
- **OTel JS SDK 3.x** (`sdk-node` 0.301.x): `SimpleSpanProcessor({ exporter })` takes an options
  object, and logs live in `@opentelemetry/api` (`logs`), not `api-logs`.
- mcp-tools is consumed over MCP Streamable HTTP at `http://mcp-tools:8003/mcp` (compose network) or
  `http://localhost:8003/mcp`. The Host allow-list (`MCP_ALLOWED_HOSTS`) must include the name the agents use.

### Next phase: Phase 3, orchestrator + rca-agent over A2A

Done when: an injected OOM produces a correct `Diagnosis`; killing the orchestrator mid-run resumes
cleanly; one trace spans .NET → Python → Node.

- **orchestrator (.NET):** Alertmanager webhook (`/webhooks/alertmanager`) → dedupe/fingerprint →
  `vigil.signals.v1`; incident state machine on Agent Framework workflows with Postgres
  checkpoints + Kafka events before each step; A2A client (preview packages behind a wrapper);
  re-attach to A2A tasks by id after restart; budgets → `Escalated`.
- **rca-agent (Python):** A2A server; LangGraph hypothesis loop over the MCP Python SDK client
  against `http://mcp-tools:8003/mcp`; returns `Diagnosis`. Propagate `traceparent` on the MCP
  HTTP requests (mcp-tools already continues it, see `tests/mcp-e2e.test.ts`).
- **OOM in the lite profile:** there is no cluster, so `k8s.*` tools return "no cluster". The
  agent must diagnose `memory_leak` from `obs.*`: working-set growth (`obs.promql_range`), the
  restart (process start time / `up` gaps), `OutOfMemory` lines (`obs.logql_query`). Decide in
  Phase 3 whether that is enough, or whether a Docker-backed adapter is needed (it would require
  the Docker socket, i.e. root-equivalent, so the default answer is no).
- Agents must treat `untrusted_data` blocks as evidence only (mcp-tools labels them; the prompt
  must quote the `boundary`).
- Validate contracts at the orchestrator boundary (backlog item below).

### Backlog / known gaps (carried forward)

- C# contract deserialization doesn't enforce `required`/`additionalProperties`; add a schema validator at the boundary (Phase 3).
- No k8s-level alerts (OOMKilled, CrashLoopBackOff) in the lite profile; they arrive with kube-state-metrics in Phase 8.
- LiteLLM response caching and spend tracking: Phase 9. Ollama fallback: not in the stack yet.
- No real LLM call verified yet (Codespaces secrets weren't attached to this Codespace).
- Dockerfiles exist for shopflow and mcp-tools; each platform service gets one when it becomes deployable.
- mcp-tools: `k8s.*` is verified against a fake API server only (real client code path); a kind-backed run comes with Phase 8, along with applying `deploy/kind/rbac/mcp-tools-readonly.yaml`.
- mcp-tools: Kafka has no ACLs in lite, so Kafka read-only access is enforced in code and by tests, not by the broker (Strimzi `KafkaUser` ACLs in Phase 8).
- mcp-tools: load runs are kept in memory (lost on restart; the agent re-runs). Fine for perf iterations; revisit if Phase 6 needs durability.
- mcp-tools: no auth on `/mcp` (compose network only, Host-header checked). Add a bearer token or a NetworkPolicy in Phase 8.
- shopflow's OTLP log bodies are the message template (`Content root path: {ContentRoot}`), not the formatted text; structured values sit in attributes. Agents can read them, but consider `IncludeFormattedMessage = true` in `Vigil.ServiceDefaults`.
- The shopflow consumer schema isn't registered in Apicurio yet; register it for DLQ triage (Phase 5).

---

## Phase overview

| Phase | Deliverable | Status |
|---|---|---|
| 0 | Monorepo skeleton, contracts + codegen, Makefile, Compose `lite`, CI | ✅ |
| 1 | shopflow + OTel → LGTM + Alertmanager, seedable bugs | ✅ |
| 2 | mcp-tools (Node) with all 4 tool namespaces | ✅ (CI pending push) |
| 3 | orchestrator ingest + durable workflow + rca-agent over A2A | ⏳ next |
| 4 | Policy + executor + console approvals | ⏳ |
| 5 | dlq-agent (.NET) + replay ledger | ⏳ |
| 6 | perf-agent (Python) + k6 | ⏳ |
| 7 | Console polish (3 screens, SSE) | ⏳ |
| 8 | kind + Helm + Strimzi + Chaos Mesh `full` profile | ⏳ |
| 9 | Eval suites + results | ⏳ |
| 10 | README, architecture, ADRs, demo | ⏳ |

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
