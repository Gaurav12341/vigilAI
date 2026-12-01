import { startTelemetry } from "./telemetry.js";
// Telemetry first, so the global providers exist before anything creates spans or metrics.
const telemetry = startTelemetry();

const { loadConfig } = await import("./config.js");
const { ConfluentKafkaReader } = await import("./kafka-client.js");
const { LoadRunner } = await import("./load-runner.js");
const { log } = await import("./log.js");
const { buildServer, createVigilMcpHandler } = await import("./mcp.js");
const { createHttpServer } = await import("./server.js");
const { loadKubeConfig } = await import("./tools/k8s.js");

const cfg = loadConfig();
const kube = loadKubeConfig(cfg);
const kafka = new ConfluentKafkaReader(cfg.KAFKA_BOOTSTRAP, cfg.UPSTREAM_TIMEOUT_MS);
const load = new LoadRunner({
  binary: cfg.K6_BINARY,
  scriptsDir: cfg.K6_SCRIPTS_DIR,
  targetUrl: cfg.LOAD_TARGET_URL,
  maxVus: cfg.LOAD_MAX_VUS,
  maxDurationSeconds: cfg.LOAD_MAX_DURATION_SECONDS,
  maxSamples: cfg.LOAD_MAX_SAMPLES,
});
const deps = { cfg, kafka, kube, load };
const mcp = createVigilMcpHandler(deps);

const server = createHttpServer({ mcp, allowedHosts: cfg.MCP_ALLOWED_HOSTS });
server.listen(cfg.PORT, () => {
  log("info", "listening", {
    port: cfg.PORT,
    tools: buildServer(deps).tools.length,
    k8s: kube ? "enabled" : "no cluster configured",
  });
});

// Graceful shutdown: stop accepting connections, finish in-flight requests, flush telemetry.
function shutdown(signal: string): void {
  log("info", "shutting down", { signal });
  const timer = setTimeout(() => {
    log("warn", "forced exit after shutdown timeout");
    process.exit(1);
  }, cfg.SHUTDOWN_TIMEOUT_SECONDS * 1000);
  timer.unref();
  load.stopAll();
  server.close(() => {
    void (async () => {
      await mcp.close().catch(() => undefined);
      await kafka.close().catch(() => undefined);
      await telemetry.shutdown().catch(() => undefined);
      process.exit(0);
    })();
  });
  server.closeIdleConnections();
}
process.once("SIGTERM", () => {
  shutdown("SIGTERM");
});
process.once("SIGINT", () => {
  shutdown("SIGINT");
});
