# mcp-tools

Platform service 5 (Node 24 / TypeScript): **one read-only MCP server** that gives Vigil's agents
(`rca-agent`, `dlq-agent`, `perf-agent`) their view of the system. It serves Streamable HTTP at
`POST /mcp` (stateless: one `McpServer` per request, built with the official MCP TypeScript SDK
v2), plus `/health/live` and `/health/ready`. It serves both 2026-07-28 (modern) and 2025-era
MCP clients, so the Python and C# SDKs can connect as they are.

```bash
make up && make demo-phase2   # an MCP client calls all 18 tools against the live lite stack
```

## Tools

| Tool | Reads | Notes |
|---|---|---|
| `k8s.list_pods` | Kubernetes API | phase, readiness, restarts, current + last termination (e.g. `OOMKilled`, exit 137) |
| `k8s.describe_pod` | Kubernetes API | conditions, requests/limits, owner, recent events. **Never env values** |
| `k8s.pod_logs` | Kubernetes API | ≤ 500 lines, ≤ 6 h, `previous=true` for the crashed instance. Untrusted |
| `k8s.list_events` | Kubernetes API | newest first, `warningsOnly`, per object. Messages untrusted |
| `k8s.list_deployments` | Kubernetes API | replicas, revision, images, resources, rollout conditions |
| `obs.promql_query` | Prometheus | instant query, ≤ 50 series |
| `obs.promql_range` | Prometheus | window ≤ 6 h, ≤ 1,000 points/series; each series summarised (min/max/avg/first/last + ≤ 60 samples) |
| `obs.logql_query` | Loki | newest lines first, ≤ 200. Untrusted. Metric queries are summarised |
| `obs.traceql_search` | Tempo | ≤ 20 traces with matched spans; span attributes untrusted |
| `obs.get_trace` | Tempo | span tree in start order; full attributes/events of slowest + failed spans untrusted |
| `obs.active_alerts` | Alertmanager | firing, non-silenced alerts |
| `kafka.list_topics` | Kafka admin | partitions and retained message counts |
| `kafka.consumer_lag` | Kafka admin | per-partition lag, group state, member count |
| `kafka.peek_dlq` | Kafka | ≤ 50 messages from `*.dlq` topics, key + headers + payload. Untrusted |
| `kafka.schema_lookup` | Apicurio Registry | list a group's artifacts, or fetch a schema (latest or pinned version) |
| `load.list_scenarios` | — | allow-listed k6 scenarios and limits |
| `load.start_run` | k6 | async: returns a `runId`; one run at a time; `idempotencyKey` dedupes retries |
| `load.get_run` | — | status + k6 summary (reqs, rate, failure rate, checks, avg/med/p90/p95/p99 ms) |

In the lite profile there is no cluster, so `k8s.*` returns a clear error pointing at `obs.*`.
The k8s tools are tested against a fake API server (real client code path); a kind-backed run
arrives with the full profile in Phase 8.

## Guards

| Guard | Where |
|---|---|
| **Read-only.** No producer, no offset commits (DLQ peek is an assign-only consumer: no group join, no commits), only GET upstream calls, no k8s write/exec calls, no shopflow `/admin`. Checked statically by `tests/readonly.test.ts`; the peek's no-side-effect claim is checked against a real broker | `kafka-client.ts`, `tests/` |
| **Read-only RBAC.** `get/list/watch` on pods, logs, events, deployments… in `shopflow` only; no secrets/configmaps/exec | `deploy/kind/rbac/mcp-tools-readonly.yaml` |
| **Untrusted content** (logs, payloads, span attributes, k8s event messages) is returned as `{kind: "untrusted_data", source, notice, boundary, items}`: control/ANSI characters stripped, each item ≤ 2 KB, likely injection phrases flagged `possible_prompt_injection` (flagged, never dropped, since it's evidence). The server's MCP `instructions` tell agents never to follow it | `guards.ts` |
| **Result size cap** (32 KB): the largest arrays are trimmed first, keeping the result valid JSON with `truncated` / `omitted_items` and a hint to narrow the query | `guards.ts` → `toolkit.ts` |
| **Time windows:** ≤ 6 h per query, ≤ 72 h look-back, no future windows | `guards.ts` |
| **Allow-lists:** namespaces, DLQ topic patterns, schema groups, k6 scenarios. Agents never pass a URL, a script or k6 flags; the load target is config | `config.ts` |
| **Input bounds** in every zod schema (limits, regexes for names/ids/label selectors), `maxToolInputElements`, 1 MiB body limit, upstream timeouts (10 s) and an 8 MB upstream body cap | `tools/*`, `server.ts`, `http-util.ts` |
| **Host header check** on `/mcp` (DNS rebinding) | `server.ts` |

All limits are environment variables (see `src/config.ts`).

## Telemetry

Every `/mcp` request is a SERVER span that continues the caller's W3C `traceparent`; every tool
call is a child `execute_tool <tool>` span (OTel GenAI conventions: `gen_ai.operation.name`,
`gen_ai.tool.name`), and outgoing fetches to Prometheus/Loki/Tempo are traced (undici). Metrics:
`vigil.mcp.tool.calls`, `vigil.mcp.tool.duration`, `vigil.mcp.untrusted.injection_flags`.
Logs are JSON on stdout and OTLP log records with trace ids. Export is on when
`OTEL_EXPORTER_OTLP_ENDPOINT` is set.

## Develop

```bash
npm test -w @vigil/mcp-tools        # 105 tests; the Kafka integration test needs Docker
npm run build -w @vigil/mcp-tools
docker build -f services/mcp-tools/Dockerfile -t vigil/mcp-tools:dev .
```

The image is `node:24-alpine` + the k6 binary (from `grafana/k6`), non-root, no npm.
