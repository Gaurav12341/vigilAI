#!/usr/bin/env node
// Phase 2 acceptance on the running lite stack: an MCP client calls every mcp-tools tool.
//   1. load.start_run drives shopflow with k6 while the poison_message fault fills the DLQ
//      (the fault toggle is a test-harness action via shopflow's admin API, never an agent tool);
//   2. every obs.*, kafka.*, load.* tool is called against real Prometheus/Loki/Tempo/Kafka/Apicurio;
//   3. k8s.* tools must answer with the "no cluster in lite" error;
//   4. obs.traceql_search finds mcp-tools' own trace in Tempo (the trace id we sent).
// Usage: node scripts/demo-phase2.mjs [mcp-url]   (make demo-phase2)
/* global process, console, setTimeout, fetch, URL */
import { randomBytes } from "node:crypto";
import { Client, StreamableHTTPClientTransport } from "@modelcontextprotocol/client";

const MCP_URL = process.argv[2] ?? process.env.MCP_URL ?? "http://localhost:8003/mcp";
const SHOPFLOW = process.env.SHOPFLOW_URL ?? "http://localhost:8090";
const ADMIN = { "X-Admin-Token": process.env.SHOPFLOW_ADMIN_TOKEN ?? "" };
const traceId = randomBytes(16).toString("hex");
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const client = new Client({ name: "vigil-demo-phase2", version: "1.0.0" });
await client.connect(
  new StreamableHTTPClientTransport(new URL(MCP_URL), {
    requestInit: { headers: { traceparent: `00-${traceId}-${randomBytes(8).toString("hex")}-01` } },
  }),
);

const rows = [];
let failures = 0;
async function call(name, args = {}, expect = "ok", check = () => true) {
  const res = await client.callTool({ name, arguments: args });
  const text = res.content.map((c) => c.text ?? "").join("");
  const ok =
    expect === "ok"
      ? !res.isError && check(JSON.parse(text))
      : res.isError && text.includes(expect);
  if (!ok) failures++;
  let detail = text.slice(0, 90).replace(/\s+/g, " ");
  if (!res.isError) {
    const j = JSON.parse(text);
    detail = summarize(name, j);
  }
  rows.push({
    tool: name,
    result: ok ? (res.isError ? "ok (expected error)" : "ok") : "FAIL",
    bytes: text.length,
    detail,
  });
  return res.isError ? null : JSON.parse(text);
}

function summarize(name, j) {
  switch (name) {
    case "obs.promql_query":
    case "obs.promql_range":
      return `${j.series_total} series`;
    case "obs.logql_query":
      return `${j.lines_returned} lines (untrusted: ${j.logs?.kind === "untrusted_data"})`;
    case "obs.traceql_search":
      return `${j.traces.length} traces`;
    case "obs.get_trace":
      return `${j.span_total} spans, services: ${j.services.join(", ")}`;
    case "obs.active_alerts":
      return `${j.alerts_total} firing`;
    case "kafka.list_topics":
      return j.topics.map((t) => `${t.name}=${t.messages}`).join(" ");
    case "kafka.consumer_lag":
      return j.groups
        .map((g) => `${g.groupId}: lag ${g.totalLag}, ${g.members} members`)
        .join("; ");
    case "kafka.peek_dlq":
      return `depth ${j.depth}, returned ${j.messages_returned}, flagged ${j.messages.items.filter((i) => i.flags).length}`;
    case "kafka.schema_lookup":
      return j.schema ? `${j.artifactId} v${j.version}: ${j.schema.title}` : `${j.count} artifacts`;
    case "load.list_scenarios":
      return j.scenarios.map((s) => s.id).join(", ");
    case "load.start_run":
    case "load.get_run":
      return `${j.status}${j.summary ? `, ${j.summary.requests} reqs, p99 ${j.summary.durationMs["p(99)"]} ms` : ""}`;
    default:
      return JSON.stringify(j).slice(0, 90);
  }
}

console.log(`MCP endpoint ${MCP_URL}, trace ${traceId}`);
const { tools } = await client.listTools();
console.log(`tools/list: ${tools.length} tools`);

// 1. Traffic + DLQ messages.
await fetch(`${SHOPFLOW}/admin/faults/poison_message`, {
  method: "PUT",
  headers: { ...ADMIN, "Content-Type": "application/json" },
  body: JSON.stringify({ enabled: true }),
});
await call("load.list_scenarios");
const run = await call("load.start_run", {
  scenario: "shopflow-traffic",
  vus: 4,
  durationSeconds: 20,
  idempotencyKey: `demo-${traceId}`,
});
let result = run;
for (let i = 0; i < 40 && result?.status === "running"; i++) {
  await sleep(2000);
  const r = await client.callTool({ name: "load.get_run", arguments: { runId: run.runId } });
  result = JSON.parse(r.content[0].text);
}
await fetch(`${SHOPFLOW}/admin/faults`, { method: "DELETE", headers: ADMIN });
await call("load.get_run", { runId: run.runId });
if (result?.status !== "succeeded") failures++;

// 2. Observability + Kafka against the real stack.
await call("obs.promql_query", {
  query: "sum by (http_route) (rate(http_server_request_duration_seconds_count[1m]))",
});
await call("obs.promql_range", {
  query:
    "histogram_quantile(0.99, sum by (le) (rate(http_server_request_duration_seconds_bucket[1m])))",
  start: "now-10m",
});
// poison_message makes shopflow log "Dead-lettered message" errors: real log evidence must exist.
await sleep(10000); // OTLP log batches reach Loki within seconds
await call(
  "obs.logql_query",
  { query: '{service_name="shopflow"} |= "Dead-lettered"', start: "now-10m", limit: 20 },
  "ok",
  (j) => j.lines_returned > 0,
);
await call("obs.active_alerts");
const topics = await call("kafka.list_topics");
await call("kafka.consumer_lag", { groupId: "shopflow-fulfillment" });
const dlq = topics?.topics.find((t) => t.name.endsWith(".dlq"))?.name ?? "shopflow.orders.dlq";
await call(
  "kafka.peek_dlq",
  { topic: dlq, limit: 10 },
  "ok",
  (j) => j.depth > 0 && j.messages_returned > 0,
);
await call("kafka.schema_lookup", {});
await call("kafka.schema_lookup", { artifactId: "signal.v1" });

// 3. k8s.* in lite: no cluster, clear error.
for (const [name, args] of [
  ["k8s.list_pods", {}],
  ["k8s.describe_pod", { name: "shopflow" }],
  ["k8s.pod_logs", { name: "shopflow" }],
  ["k8s.list_events", {}],
  ["k8s.list_deployments", {}],
]) {
  await call(name, args, "no Kubernetes cluster is configured");
}

// 4. Find a shopflow trace, then mcp-tools' own trace (our traceparent) in Tempo.
// Tempo makes traces searchable shortly after they complete: retry briefly.
let shopTraces = [];
for (let i = 0; i < 6 && shopTraces.length === 0; i++) {
  const r = await client.callTool({
    name: "obs.traceql_search",
    arguments: { query: '{ resource.service.name = "shopflow" }', start: "now-10m", limit: 5 },
  });
  shopTraces = r.isError ? [] : JSON.parse(r.content[0].text).traces;
  if (shopTraces.length === 0) await sleep(5000);
}
await call(
  "obs.traceql_search",
  { query: '{ resource.service.name = "shopflow" }', start: "now-10m", limit: 5 },
  "ok",
  (j) => j.traces.length > 0,
);
if (shopTraces[0]) {
  await call("obs.get_trace", { traceId: shopTraces[0].traceId }, "ok", (j) =>
    j.services.includes("shopflow"),
  );
}
let own;
for (let i = 0; i < 12 && !own; i++) {
  await sleep(5000); // spans are batched before export
  const r = await client.callTool({
    name: "obs.traceql_search",
    arguments: {
      query: `{ trace:id = "${traceId}" && resource.service.name = "mcp-tools" }`,
      start: "now-15m",
      limit: 1,
    },
  });
  own = r.isError ? undefined : JSON.parse(r.content[0].text).traces[0];
}
const ownTrace = own ? await call("obs.get_trace", { traceId }) : null;
if (!ownTrace) {
  failures++;
  rows.push({
    tool: "tempo: mcp-tools trace",
    result: "FAIL",
    bytes: 0,
    detail: `trace ${traceId} not found`,
  });
}
await client.close();

console.table(rows);
const called = new Set(rows.map((r) => r.tool));
const missing = tools.map((t) => t.name).filter((n) => !called.has(n));
if (missing.length) {
  failures++;
  console.log(`not called: ${missing.join(", ")}`);
}
console.log(
  failures === 0
    ? `PASS: all ${tools.length} tools callable; trace ${traceId} spans ${ownTrace?.span_total ?? 0} mcp-tools spans in Tempo`
    : `FAIL: ${failures} problem(s)`,
);
process.exit(failures === 0 ? 0 : 1);
