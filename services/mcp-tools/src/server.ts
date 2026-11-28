import { createServer, type Server } from "node:http";

export const SERVICE = "mcp-tools";

export type ReadinessCheck = () => Promise<boolean>;

/**
 * HTTP server exposing /health/live and /health/ready. The MCP Streamable HTTP
 * endpoint is mounted here in Phase 2.
 */
export function createHttpServer(ready: ReadinessCheck = () => Promise.resolve(true)): Server {
  return createServer((req, res) => {
    const send = (status: number, body: object) => {
      res.writeHead(status, { "content-type": "application/json" });
      res.end(JSON.stringify(body));
    };

    if (req.method === "GET" && req.url === "/health/live") {
      send(200, { status: "live", service: SERVICE });
      return;
    }
    if (req.method === "GET" && req.url === "/health/ready") {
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
    send(404, { error: "not_found" });
  });
}
