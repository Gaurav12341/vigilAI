# Phases

Build log and **session handoff** for Vigil. A new Claude session should read the
"Current status" section first, then CLAUDE.md. Updated at the end of every phase.

---

## Current status (handoff)

_Last updated: 2026-11-28, end of Phase 1._

| | |
|---|---|
| **Done** | Phase 0 ✅ (CI green on GitHub). Phase 1 ✅ built and verified locally (`make demo-phase1` passes); CI result pending the owner's push |
| **Next** | **Phase 2: `mcp-tools` (Node/TS)**. See "Next phase" below |
| **Codespace** | 2-core / 8 GB is enough through Phase 7; 4-core (`.devcontainer/full`) is needed from Phase 8 |

### How to resume (new chat / fresh Codespace)

```bash
make env && make bootstrap   # once per Codespace (postCreate does this in the dev containers)
make up                      # Kafka, Postgres, Apicurio, LiteLLM, LGTM, Alertmanager, shopflow
make smoke                   # infra health check (15 checks)
make demo-phase1             # fault -> alert -> slow trace in Tempo (~2 min)
make ci                      # lint + build + test, all languages (contracts-check needs a clean git tree)
```

Endpoints (lite stack): Grafana :3000 · Prometheus :9090 · Loki :3100 · Tempo :3200 ·
Alertmanager :9093 · LiteLLM :4000 · Apicurio :8081 · shopflow :8090 · Kafka :9092 · Postgres :5432.

### Working agreements (owner preferences)

- **Never run `git commit` / `git push`.** Finish the phase, then give the owner a conventional
  commit message (with the `Co-Authored-By` trailer). The owner commits and pushes.
- One phase per session; plan → build → test → summarize → update this file → commit message.
- Pin every dependency to a version **published ≥ 2 weeks ago**, verified against the registry.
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

### Next phase: Phase 2, `mcp-tools` (Node/TS)

Done when: every tool is callable from an MCP client, and the guards are tested.

- MCP server over Streamable HTTP using the official TS SDK v2 (`@modelcontextprotocol/server`;
  pick a release ≥ 2 weeks old). Mount it in `services/mcp-tools/src/server.ts` next to the health endpoints.
- Namespaces:
  - `k8s.*`: read-only via `@kubernetes/client-node`. No cluster exists in the lite profile, so
    design for it plus a fake or kind-backed test.
  - `obs.*`: PromQL (:9090), LogQL (:3100), TraceQL (:3200).
  - `kafka.*`: lag, topics, bounded DLQ peek, schema lookup in Apicurio. Use
    `@confluentinc/kafka-javascript`.
  - `load.*`: run an allow-listed k6 scenario (`deploy/k6/`).
- Guards: output size caps, time-window limits, untrusted content (logs, payloads) wrapped and
  labelled as data, a read-only service account.
- Also in Phase 2: Node OTel (deferred from Phase 1), the mcp-tools Dockerfile and a compose service.

### Backlog / known gaps (carried forward)

- C# contract deserialization doesn't enforce `required`/`additionalProperties`; add a schema validator at the boundary (Phase 3).
- No k8s-level alerts (OOMKilled, CrashLoopBackOff) in the lite profile; they arrive with kube-state-metrics in Phase 8.
- LiteLLM response caching and spend tracking: Phase 9. Ollama fallback: not in the stack yet.
- No real LLM call verified yet (Codespaces secrets weren't attached to this Codespace).
- Dockerfiles exist only for shopflow; each platform service gets one when it becomes deployable.

---

## Phase overview

| Phase | Deliverable | Status |
|---|---|---|
| 0 | Monorepo skeleton, contracts + codegen, Makefile, Compose `lite`, CI | ✅ |
| 1 | shopflow + OTel → LGTM + Alertmanager, seedable bugs | ✅ (CI pending push) |
| 2 | mcp-tools (Node) with all 4 tool namespaces | ⏳ next |
| 3 | orchestrator ingest + durable workflow + rca-agent over A2A | ⏳ |
| 4 | Policy + executor + console approvals | ⏳ |
| 5 | dlq-agent (.NET) + replay ledger | ⏳ |
| 6 | perf-agent (Python) + k6 | ⏳ |
| 7 | Console polish (3 screens, SSE) | ⏳ |
| 8 | kind + Helm + Strimzi + Chaos Mesh `full` profile | ⏳ |
| 9 | Eval suites + results | ⏳ |
| 10 | README, architecture, ADRs, demo | ⏳ |

---

## Phase 1: shopflow, OTel, alerting (2026-11-28)

**Done-when:** a bug flag fires an alert and shows a trace in Tempo. ✅ Verified with `make demo-phase1`:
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
