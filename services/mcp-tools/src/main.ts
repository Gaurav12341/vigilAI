import { log } from "./log.js";
import { createHttpServer } from "./server.js";

const port = Number(process.env["PORT"] ?? "8003");
const shutdownMs = Number(process.env["SHUTDOWN_TIMEOUT_SECONDS"] ?? "20") * 1000;

const server = createHttpServer();
server.listen(port, () => {
  log("info", "listening", { port });
});

// Graceful shutdown: stop accepting connections, let in-flight requests finish.
function shutdown(signal: string): void {
  log("info", "shutting down", { signal });
  const timer = setTimeout(() => {
    log("warn", "forced exit after shutdown timeout");
    process.exit(1);
  }, shutdownMs);
  timer.unref();
  server.close(() => {
    process.exit(0);
  });
  server.closeIdleConnections();
}
process.once("SIGTERM", () => {
  shutdown("SIGTERM");
});
process.once("SIGINT", () => {
  shutdown("SIGINT");
});
