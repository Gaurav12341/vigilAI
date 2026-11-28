/**
 * OpenTelemetry for mcp-tools: traces, metrics and logs over OTLP, mirroring the .NET and Python
 * service defaults. Export is enabled only when OTEL_EXPORTER_OTLP_ENDPOINT is set; the standard
 * OTEL_* variables configure the exporters. Without it the API stays a no-op, so code paths are
 * identical in tests.
 *
 * Incoming trace context is extracted by hand in server.ts (W3C traceparent), which avoids ESM
 * loader hooks. Outgoing fetch() calls (Prometheus, Loki, Tempo, ...) are traced by the undici
 * instrumentation, which works through diagnostics_channel.
 */
import { metrics, trace } from "@opentelemetry/api";
import { UndiciInstrumentation } from "@opentelemetry/instrumentation-undici";
import { startNodeSdk } from "@opentelemetry/sdk-node";

export const SERVICE_NAME = "mcp-tools";

export const tracer = trace.getTracer("vigil.mcp-tools");
export const meter = metrics.getMeter("vigil.mcp-tools");

export interface Telemetry {
  shutdown(): Promise<void>;
}

export function startTelemetry(env: NodeJS.ProcessEnv = process.env): Telemetry {
  if (!env["OTEL_EXPORTER_OTLP_ENDPOINT"]) {
    return { shutdown: () => Promise.resolve() };
  }
  const sdk = startNodeSdk({
    resourceAttributes: {
      "service.name": SERVICE_NAME,
      "service.namespace": "vigil",
      "deployment.environment.name": env["DEPLOYMENT_ENVIRONMENT"] ?? "local",
    },
    instrumentations: [new UndiciInstrumentation()],
  });
  return { shutdown: () => sdk.shutdown() };
}
