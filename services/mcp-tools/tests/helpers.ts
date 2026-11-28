/** Test helpers: fake upstream HTTP servers, an in-process MCP client, a test config. */
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { Client, StreamableHTTPClientTransport } from "@modelcontextprotocol/client";
import { loadConfig, type Config } from "../src/config.js";
import type { KafkaReader } from "../src/kafka-client.js";
import { LoadRunner } from "../src/load-runner.js";
import { createVigilMcpHandler, type Deps } from "../src/mcp.js";

export interface Recorded {
  method: string;
  path: string;
  query: URLSearchParams;
  headers: IncomingMessage["headers"];
}

export type Route = (req: Recorded) => { status?: number; body: unknown } | undefined;

export interface FakeUpstream {
  url: string;
  requests: Recorded[];
  close(): Promise<void>;
}

/** Starts an HTTP server answering JSON from `route`; unmatched requests get 404. */
export async function fakeUpstream(route: Route): Promise<FakeUpstream> {
  const requests: Recorded[] = [];
  const server: Server = createServer((req: IncomingMessage, res: ServerResponse) => {
    const u = new URL(req.url ?? "/", "http://x");
    const rec = {
      method: req.method ?? "GET",
      path: u.pathname,
      query: u.searchParams,
      headers: req.headers,
    };
    requests.push(rec);
    const out = route(rec);
    const status = out?.status ?? (out ? 200 : 404);
    if (typeof out?.body === "string") {
      // String bodies are sent raw (e.g. the Kubernetes pod log endpoint returns text/plain).
      res.writeHead(status, { "content-type": "text/plain" });
      res.end(out.body);
      return;
    }
    res.writeHead(status, { "content-type": "application/json" });
    res.end(JSON.stringify(out ? out.body : { error: "not found" }));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  return {
    url: `http://127.0.0.1:${String(port)}`,
    requests,
    close: () =>
      new Promise<void>((resolve) => {
        server.close(() => {
          resolve();
        });
      }),
  };
}

export function testConfig(overrides: Record<string, string> = {}): Config {
  return loadConfig({
    K8S_MODE: "disabled",
    K6_SCRIPTS_DIR: "/nonexistent",
    UPSTREAM_TIMEOUT_MS: "2000",
    ...overrides,
  });
}

/** A KafkaReader that fails loudly if a test touches Kafka without providing a fake. */
export const unusedKafka: KafkaReader = {
  listTopics: () => Promise.reject(new Error("kafka not faked")),
  consumerLag: () => Promise.reject(new Error("kafka not faked")),
  peek: () => Promise.reject(new Error("kafka not faked")),
  close: () => Promise.resolve(),
};

export function testDeps(partial: Partial<Deps> & { cfg: Config }): Deps {
  return {
    kafka: unusedKafka,
    kube: undefined,
    load: new LoadRunner({
      binary: "k6",
      scriptsDir: partial.cfg.K6_SCRIPTS_DIR,
      targetUrl: partial.cfg.LOAD_TARGET_URL,
      maxVus: partial.cfg.LOAD_MAX_VUS,
      maxDurationSeconds: partial.cfg.LOAD_MAX_DURATION_SECONDS,
    }),
    ...partial,
  };
}

export interface Connected {
  client: Client;
  call(name: string, args?: Record<string, unknown>): Promise<CallResult>;
  close(): Promise<void>;
}

export interface CallResult {
  isError: boolean;
  text: string;
  json: Record<string, unknown>;
}

/** Connects a real MCP client to the handler in-process (handler.fetch as the transport). */
export async function connect(deps: Deps): Promise<Connected> {
  const handler = createVigilMcpHandler(deps);
  const transport = new StreamableHTTPClientTransport(new URL("http://test.local/mcp"), {
    fetch: (url, init) => handler.fetch(new Request(url, init)),
  });
  const client = new Client({ name: "vitest", version: "1.0.0" });
  await client.connect(transport);
  return {
    client,
    call: async (name, args = {}) => {
      const res = await client.callTool({ name, arguments: args });
      const content = res.content as { type: string; text?: string }[];
      const text = content.map((c) => c.text ?? "").join("");
      let json: Record<string, unknown> = {};
      try {
        json = JSON.parse(text) as Record<string, unknown>;
      } catch {
        /* error results are plain text */
      }
      return { isError: res.isError === true, text, json };
    },
    close: async () => {
      await client.close();
      await handler.close();
    },
  };
}
