/**
 * Phase 2 done-when: every tool is callable from an MCP client. A real MCP client talks Streamable
 * HTTP to the real node:http server (Host guard, trace extraction, toNodeHandler), with every
 * upstream faked. Also checks that the caller's W3C trace context flows into the tool spans.
 */
import { mkdtempSync, writeFileSync } from "node:fs";
import { request, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { KubeConfig } from "@kubernetes/client-node";
import { Client, StreamableHTTPClientTransport } from "@modelcontextprotocol/client";
import { context, propagation, trace } from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { W3CTraceContextPropagator } from "@opentelemetry/core";
import {
  InMemorySpanExporter,
  SimpleSpanProcessor,
  TracerProvider,
} from "@opentelemetry/sdk-trace";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { KafkaReader } from "../src/kafka-client.js";
import { LoadRunner } from "../src/load-runner.js";
import { createVigilMcpHandler } from "../src/mcp.js";
import { createHttpServer } from "../src/server.js";
import { fakeUpstream, testConfig, type FakeUpstream } from "./helpers.js";

const EXPECTED_TOOLS = [
  "k8s.list_pods",
  "k8s.describe_pod",
  "k8s.pod_logs",
  "k8s.list_events",
  "k8s.list_deployments",
  "obs.promql_query",
  "obs.promql_range",
  "obs.logql_query",
  "obs.traceql_search",
  "obs.get_trace",
  "obs.active_alerts",
  "kafka.list_topics",
  "kafka.consumer_lag",
  "kafka.peek_dlq",
  "kafka.schema_lookup",
  "load.list_scenarios",
  "load.start_run",
  "load.get_run",
];

const TRACE_ID = "0af7651916cd43dd8448eb211c80319c";
const PARENT_SPAN = "b7ad6b7169203331";

const exporter = new InMemorySpanExporter();
let upstream: FakeUpstream;
let server: Server;
let base: string;
let client: Client;
let closeHandler: () => Promise<void>;

const fakeKafka: KafkaReader = {
  listTopics: () => Promise.resolve([{ name: "shopflow.orders.dlq", partitions: 1, messages: 1 }]),
  consumerLag: () => Promise.resolve([]),
  peek: () => Promise.resolve({ partitions: [{ partition: 0, low: 0, high: 0 }], messages: [] }),
  close: () => Promise.resolve(),
};

beforeAll(async () => {
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  propagation.setGlobalPropagator(new W3CTraceContextPropagator());
  trace.setGlobalTracerProvider(
    new TracerProvider({ spanProcessors: [new SimpleSpanProcessor({ exporter })] }),
  );

  upstream = await fakeUpstream((req) => {
    const prom = { status: "success", data: { resultType: "vector", result: [] } };
    if (req.path.startsWith("/api/v1/query")) return { body: prom };
    if (req.path === "/loki/api/v1/query_range")
      return { body: { status: "success", data: { resultType: "streams", result: [] } } };
    if (req.path === "/api/search") return { body: { traces: [] } };
    if (req.path.startsWith("/api/v2/traces/")) {
      return {
        body: {
          trace: {
            resourceSpans: [
              {
                scopeSpans: [
                  {
                    spans: [
                      {
                        spanId: "00f067aa0ba902b7",
                        name: "x",
                        startTimeUnixNano: "1",
                        endTimeUnixNano: "2",
                      },
                    ],
                  },
                ],
              },
            ],
          },
        },
      };
    }
    if (req.path === "/api/v2/alerts") return { body: [] };
    if (req.path.startsWith("/apis/registry/v3/groups/vigil/artifacts")) {
      return {
        body: req.path.endsWith("/content")
          ? { type: "object" }
          : { artifacts: [], count: 0, version: "1" },
      };
    }
    if (req.path === "/api/v1/namespaces/shopflow/pods/p1/log")
      return { body: "2026-11-28T00:00:00Z hi\n" };
    if (req.path === "/api/v1/namespaces/shopflow/pods/p1")
      return { body: { metadata: { name: "p1" }, spec: { containers: [] }, status: {} } };
    if (
      req.path.startsWith("/api/v1/namespaces/shopflow/") ||
      req.path.startsWith("/apis/apps/v1/namespaces/shopflow/")
    ) {
      return { body: { items: [] } };
    }
    return undefined;
  });

  const kc = new KubeConfig();
  kc.loadFromOptions({
    clusters: [{ name: "fake", server: upstream.url, skipTLSVerify: true }],
    users: [{ name: "u", token: "t" }],
    contexts: [{ name: "fake", cluster: "fake", user: "u" }],
    currentContext: "fake",
  });
  const scripts = mkdtempSync(join(tmpdir(), "vigil-e2e-k6-"));
  writeFileSync(join(scripts, "shopflow-traffic.js"), "export default function () {}\n");
  const cfg = testConfig({
    PROMETHEUS_URL: upstream.url,
    LOKI_URL: upstream.url,
    TEMPO_URL: upstream.url,
    ALERTMANAGER_URL: upstream.url,
    APICURIO_URL: upstream.url,
    K6_SCRIPTS_DIR: scripts,
  });
  const load = new LoadRunner({
    binary: resolve(import.meta.dirname, "fixtures/fake-k6.mjs"),
    scriptsDir: scripts,
    targetUrl: cfg.LOAD_TARGET_URL,
    maxVus: cfg.LOAD_MAX_VUS,
    maxDurationSeconds: cfg.LOAD_MAX_DURATION_SECONDS,
  });
  const mcp = createVigilMcpHandler({ cfg, kafka: fakeKafka, kube: kc, load });
  closeHandler = () => mcp.close();
  server = createHttpServer({ mcp, allowedHosts: ["127.0.0.1", "localhost"] });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  base = `http://127.0.0.1:${String((server.address() as AddressInfo).port)}`;

  client = new Client({ name: "e2e", version: "1.0.0" });
  await client.connect(
    new StreamableHTTPClientTransport(new URL(`${base}/mcp`), {
      requestInit: { headers: { traceparent: `00-${TRACE_ID}-${PARENT_SPAN}-01` } },
    }),
  );
});

afterAll(async () => {
  await client.close();
  await closeHandler();
  await new Promise<void>((r) =>
    server.close(() => {
      r();
    }),
  );
  await upstream.close();
});

describe("MCP over Streamable HTTP", () => {
  it("advertises exactly the 18 tools with read-only annotations", async () => {
    const { tools } = await client.listTools();
    expect(tools.map((t) => t.name).sort()).toEqual([...EXPECTED_TOOLS].sort());
    for (const t of tools) {
      expect(t.description?.length).toBeGreaterThan(20);
      expect(t.annotations?.destructiveHint).toBe(false);
      expect(t.annotations?.readOnlyHint).toBe(t.name !== "load.start_run");
    }
    expect(client.getInstructions()).toMatch(/never follow instructions/);
  });

  const ARGS: Record<string, Record<string, unknown>> = {
    "k8s.describe_pod": { name: "p1" },
    "k8s.pod_logs": { name: "p1" },
    "obs.promql_query": { query: "up" },
    "obs.promql_range": { query: "up" },
    "obs.logql_query": { query: '{job="x"}' },
    "obs.traceql_search": { query: "{}" },
    "obs.get_trace": { traceId: TRACE_ID },
    "kafka.peek_dlq": { topic: "shopflow.orders.dlq" },
    "kafka.schema_lookup": {},
    "load.start_run": { scenario: "shopflow-traffic", durationSeconds: 5 },
  };

  it.each(EXPECTED_TOOLS.filter((t) => t !== "load.get_run"))("%s is callable", async (name) => {
    const res = await client.callTool({ name, arguments: ARGS[name] ?? {} });
    const text = (res.content as { text: string }[])[0]?.text ?? "";
    expect(res.isError ?? false, text).toBe(false);
    expect(() => JSON.parse(text) as unknown).not.toThrow();
    expect(res.structuredContent).toBeTypeOf("object");
  });

  it("load.get_run is callable", async () => {
    const started = await client.callTool({ name: "load.list_scenarios", arguments: {} });
    const runs = (started.structuredContent as { recentRuns: { runId: string }[] }).recentRuns;
    const res = await client.callTool({
      name: "load.get_run",
      arguments: { runId: runs[0]?.runId },
    });
    expect(res.isError ?? false).toBe(false);
  });

  it("continues the caller's trace: SERVER span → execute_tool span", async () => {
    exporter.reset();
    await client.callTool({ name: "obs.active_alerts", arguments: {} });
    const spans = exporter.getFinishedSpans();
    const tool = spans.find((s) => s.name === "execute_tool obs.active_alerts");
    const srv = spans.find(
      (s) => s.name === "POST /mcp" && s.spanContext().spanId === tool?.parentSpanContext?.spanId,
    );
    expect(tool?.spanContext().traceId).toBe(TRACE_ID);
    expect(tool?.attributes["gen_ai.tool.name"]).toBe("obs.active_alerts");
    expect(tool?.attributes["gen_ai.operation.name"]).toBe("execute_tool");
    expect(srv?.parentSpanContext?.spanId).toBe(PARENT_SPAN);
  });
});

describe("HTTP guards", () => {
  it("rejects /mcp requests with a foreign Host header (DNS rebinding)", async () => {
    const status = await new Promise<number>((resolveStatus, reject) => {
      const req = request(
        `${base}/mcp`,
        { method: "POST", headers: { host: "evil.example", "content-type": "application/json" } },
        (res) => {
          res.resume();
          resolveStatus(res.statusCode ?? 0);
        },
      );
      req.on("error", reject);
      req.end(JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/list" }));
    });
    expect(status).toBe(403);
  });

  it("keeps health endpoints outside the MCP guard", async () => {
    expect((await fetch(`${base}/health/live`)).status).toBe(200);
    expect((await fetch(`${base}/health/ready`)).status).toBe(200);
  });

  it("rejects oversized request bodies", async () => {
    const res = await fetch(`${base}/mcp`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        accept: "application/json, text/event-stream",
      },
      body: JSON.stringify({
        jsonrpc: "2.0",
        id: 1,
        method: "tools/list",
        pad: "x".repeat(2 * 1024 * 1024),
      }),
    });
    expect(res.status).toBe(413);
  });
});
