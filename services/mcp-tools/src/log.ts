/**
 * Structured JSON logs on stdout, also emitted as OTel log records (exported to Loki when OTLP is
 * enabled). Each line carries the active trace/span id so logs correlate with Tempo traces.
 */
import { logs, SeverityNumber, trace } from "@opentelemetry/api";

export type Level = "debug" | "info" | "warn" | "error";

const SEVERITY: Record<Level, SeverityNumber> = {
  debug: SeverityNumber.DEBUG,
  info: SeverityNumber.INFO,
  warn: SeverityNumber.WARN,
  error: SeverityNumber.ERROR,
};

const otelLogger = logs.getLogger("vigil.mcp-tools");

export function log(level: Level, msg: string, fields: Record<string, unknown> = {}): void {
  const spanCtx = trace.getActiveSpan()?.spanContext();
  const ids = spanCtx ? { trace_id: spanCtx.traceId, span_id: spanCtx.spanId } : {};
  process.stdout.write(
    JSON.stringify({
      ts: new Date().toISOString(),
      level,
      service: "mcp-tools",
      msg,
      ...ids,
      ...fields,
    }) + "\n",
  );
  otelLogger.emit({
    severityNumber: SEVERITY[level],
    severityText: level.toUpperCase(),
    body: msg,
    attributes: Object.fromEntries(
      Object.entries(fields).map(([k, v]) => [
        k,
        typeof v === "string" || typeof v === "number" || typeof v === "boolean"
          ? v
          : JSON.stringify(v),
      ]),
    ),
  });
}
