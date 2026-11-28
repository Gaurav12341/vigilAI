import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import {
  context,
  propagation,
  ROOT_CONTEXT,
  SpanKind,
  SpanStatusCode,
  trace,
} from "@opentelemetry/api";
import {
  hostHeaderValidation,
  toNodeHandler,
  type FetchLikeMcpHandler,
  type NodeIncomingMessageLike,
  type NodeMcpRequestHandler,
} from "@modelcontextprotocol/node";
import { log } from "./log.js";
import { tracer } from "./telemetry.js";

export const SERVICE = "mcp-tools";
export const MCP_PATH = "/mcp";

export type ReadinessCheck = () => Promise<boolean>;

export interface HttpServerOptions {
  ready?: ReadinessCheck;
  /** MCP handler mounted at /mcp; omitted in health-only tests. */
  mcp?: FetchLikeMcpHandler;
  /** Hostnames allowed in the Host header of /mcp requests (DNS-rebinding guard). */
  allowedHosts?: string[];
  /** Max request body for /mcp (bytes). */
  maxBodyBytes?: number;
}

/**
 * HTTP server exposing /health/live, /health/ready and the MCP Streamable HTTP endpoint at /mcp.
 * Each /mcp request becomes a SERVER span continuing the caller's W3C trace context, so agent →
 * tool traces join across languages.
 */
export function createHttpServer(readyOrOpts: ReadinessCheck | HttpServerOptions = {}): Server {
  const opts: HttpServerOptions =
    typeof readyOrOpts === "function" ? { ready: readyOrOpts } : readyOrOpts;
  const ready = opts.ready ?? (() => Promise.resolve(true));
  const mcp = opts.mcp
    ? toNodeHandler(opts.mcp, {
        maxRequestBodySize: opts.maxBodyBytes ?? 1024 * 1024,
        onerror: (err) => {
          log("error", "mcp adapter error", { error: err.message });
        },
      })
    : undefined;
  const validateHost = hostHeaderValidation(
    opts.allowedHosts ?? ["localhost", "127.0.0.1", "[::1]"],
  );

  return createServer((req, res) => {
    const send = (status: number, body: object) => {
      res.writeHead(status, { "content-type": "application/json" });
      res.end(JSON.stringify(body));
    };
    const path = (req.url ?? "").split("?")[0];

    if (req.method === "GET" && path === "/health/live") {
      send(200, { status: "live", service: SERVICE });
      return;
    }
    if (req.method === "GET" && path === "/health/ready") {
      ready().then(
        (ok) => {
          send(ok ? 200 : 503, { status: ok ? "ready" : "not_ready", service: SERVICE });
        },
        () => {
          send(503, { status: "not_ready", service: SERVICE });
        },
      );
      return;
    }
    if (path === MCP_PATH && mcp) {
      if (!validateHost(req, res)) return;
      handleTraced(req, res, mcp);
      return;
    }
    send(404, { error: "not_found" });
  });
}

function handleTraced(req: IncomingMessage, res: ServerResponse, mcp: NodeMcpRequestHandler): void {
  const parent = propagation.extract(ROOT_CONTEXT, req.headers);
  const method = req.method ?? "GET";
  const span = tracer.startSpan(
    `${method} ${MCP_PATH}`,
    {
      kind: SpanKind.SERVER,
      attributes: {
        "http.request.method": method,
        "http.route": MCP_PATH,
        "url.path": MCP_PATH,
        "network.protocol.name": "http",
      },
    },
    parent,
  );
  res.on("finish", () => {
    span.setAttribute("http.response.status_code", res.statusCode);
    if (res.statusCode >= 500) span.setStatus({ code: SpanStatusCode.ERROR });
    span.end();
  });
  // The SERVER span becomes the parent of the tool spans created inside the handler.
  // IncomingMessage satisfies the adapter's structural request type at runtime; its optional
  // `method`/`url` only clash under exactOptionalPropertyTypes.
  void context.with(trace.setSpan(parent, span), () => mcp(req as NodeIncomingMessageLike, res));
}
