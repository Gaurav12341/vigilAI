/**
 * obs.*: read-only queries against Prometheus (PromQL), Loki (LogQL), Tempo (TraceQL) and
 * Alertmanager. Every query is time-window guarded; log lines and span attributes are returned
 * as untrusted data.
 */
import { z } from "zod";
import type { Config } from "../config.js";
import { parseDuration, resolveWindow, ToolError, wrapUntrusted } from "../guards.js";
import { buildUrl, getJson } from "../http-util.js";
import type { ToolRegistrar } from "../toolkit.js";

const timeArg = (what: string) =>
  z.string().max(40).optional().describe(`${what}: RFC 3339, "now", or relative like "now-30m"`);

const queryArg = z.string().min(1).max(2_000);

// ------------------------------------------------------------------ helpers

interface PromSeries {
  metric: Record<string, string>;
  value?: [number, string];
  values?: [number, string][];
}

const PromResponse = z.object({
  status: z.string(),
  data: z.object({
    resultType: z.string(),
    result: z.unknown(),
  }),
  warnings: z.array(z.string()).optional(),
});

/** Nanosecond timestamps arrive as strings or numbers; anything else counts as 0. */
const nanos = (v: unknown): bigint =>
  typeof v === "string" || typeof v === "number" ? BigInt(v) : 0n;

const iso = (unixSeconds: number) => new Date(unixSeconds * 1000).toISOString();

/** Summarises a range series and keeps at most `maxPoints` evenly spaced samples. */
export function summarizeSeries(s: PromSeries, maxPoints = 60): Record<string, unknown> {
  const values = (s.values ?? []).map(([t, v]) => [t, Number(v)] as const);
  const finite = values.map(([, v]) => v).filter((v) => Number.isFinite(v));
  const stride = Math.max(1, Math.ceil(values.length / maxPoints));
  const sampled = values.filter((_, i) => i % stride === 0 || i === values.length - 1);
  const round = (v: number) => (Number.isFinite(v) ? Number(v.toPrecision(6)) : String(v));
  return {
    metric: s.metric,
    points: values.length,
    min: finite.length ? round(Math.min(...finite)) : null,
    max: finite.length ? round(Math.max(...finite)) : null,
    avg: finite.length ? round(finite.reduce((a, b) => a + b, 0) / finite.length) : null,
    first: values[0] ? { t: iso(values[0][0]), v: round(values[0][1]) } : null,
    last: values.at(-1)
      ? { t: iso(values.at(-1)?.[0] ?? 0), v: round(values.at(-1)?.[1] ?? 0) }
      : null,
    samples: sampled.map(([t, v]) => [iso(t), round(v)]),
  };
}

function limitSeries<T>(series: T[], max: number): { kept: T[]; total: number } {
  return { kept: series.slice(0, max), total: series.length };
}

/** OTLP JSON ids may be base64; normalise to lowercase hex. */
/** Tempo drops leading zeros from trace ids; W3C trace ids are always 32 hex chars. */
export const normalizeTraceId = (id: string): string => id.toLowerCase().padStart(32, "0");

export function toHexId(id: unknown): string {
  if (typeof id !== "string") return "";
  if (/^[0-9a-f]+$/i.test(id)) return id.toLowerCase();
  return Buffer.from(id, "base64").toString("hex");
}

interface OtlpAttr {
  key: string;
  value?: Record<string, unknown>;
}

function attrValue(v: Record<string, unknown> | undefined): unknown {
  if (!v) return null;
  const [first] = Object.values(v);
  return first ?? null;
}

function attrsToObject(attrs: OtlpAttr[] | undefined): Record<string, unknown> {
  return Object.fromEntries((attrs ?? []).map((a) => [a.key, attrValue(a.value)]));
}

/** Span attributes considered structural (set by instrumentation, safe to show as trusted). */
const TRUSTED_SPAN_ATTRS = new Set([
  "http.request.method",
  "http.route",
  "http.response.status_code",
  "rpc.system",
  "rpc.method",
  "db.system",
  "db.system.name",
  "db.operation.name",
  "messaging.system",
  "messaging.operation.type",
  "messaging.destination.name",
  "gen_ai.operation.name",
  "gen_ai.tool.name",
  "gen_ai.request.model",
]);

// ------------------------------------------------------------------ registration

export function registerObsTools(r: ToolRegistrar, cfg: Config): void {
  const limits = {
    maxWindowMinutes: cfg.MAX_QUERY_WINDOW_MINUTES,
    maxLookbackHours: cfg.MAX_LOOKBACK_HOURS,
  };
  const up = (name: string) => ({ name, timeoutMs: cfg.UPSTREAM_TIMEOUT_MS });

  async function prom(path: string, params: Record<string, string>) {
    const raw = await getJson(buildUrl(cfg.PROMETHEUS_URL, path, params), up("prometheus"));
    const parsed = PromResponse.safeParse(raw);
    if (!parsed.success) throw new ToolError("prometheus returned an unexpected payload");
    return parsed.data;
  }

  r.tool({
    name: "obs.promql_query",
    title: "PromQL instant query",
    description:
      "Evaluate a PromQL expression at one instant (default now). Returns at most " +
      `${String(cfg.MAX_SERIES)} series. Use for current values, e.g. ` +
      "`sum by (http_route) (rate(http_server_request_duration_seconds_count[5m]))`.",
    input: z.object({ query: queryArg, time: timeArg("Evaluation time") }),
    handler: async ({ query, time }) => {
      const at = resolveWindow({ end: time }, limits, 1).end;
      const res = await prom("api/v1/query", {
        query,
        time: (at.getTime() / 1000).toString(),
      });
      const { resultType, result } = res.data;
      if (resultType === "scalar" || resultType === "string") {
        const [t, v] = result as [number, string];
        return { query, resultType, time: iso(t), value: v };
      }
      const { kept, total } = limitSeries(result as PromSeries[], cfg.MAX_SERIES);
      return {
        query,
        resultType,
        time: at.toISOString(),
        series_total: total,
        series: kept.map((s) => ({ metric: s.metric, value: s.value?.[1] ?? null })),
        ...(res.warnings ? { warnings: res.warnings } : {}),
      };
    },
  });

  r.tool({
    name: "obs.promql_range",
    title: "PromQL range query",
    description:
      "Evaluate a PromQL expression over a time window (default last 15m, max " +
      `${String(cfg.MAX_QUERY_WINDOW_MINUTES)} min). Each series is summarised (min/max/avg/first/last) ` +
      "with up to 60 evenly spaced samples, to spot trends and change points.",
    input: z.object({
      query: queryArg,
      start: timeArg("Window start"),
      end: timeArg("Window end"),
      step: z.string().max(10).optional().describe("Resolution like 15s, 1m (auto if omitted)"),
    }),
    handler: async ({ query, start, end, step }) => {
      const w = resolveWindow({ start, end }, limits);
      const windowMs = w.end.getTime() - w.start.getTime();
      const stepMs = step ? parseDuration(step) : Math.max(15_000, Math.ceil(windowMs / 120));
      if (stepMs < 1_000) throw new ToolError("step must be at least 1s");
      const points = Math.floor(windowMs / stepMs) + 1;
      if (points > cfg.MAX_RANGE_POINTS) {
        throw new ToolError(
          `${String(points)} points per series exceeds the ${String(cfg.MAX_RANGE_POINTS)} limit; use a larger step`,
        );
      }
      const res = await prom("api/v1/query_range", {
        query,
        start: (w.start.getTime() / 1000).toString(),
        end: (w.end.getTime() / 1000).toString(),
        step: `${String(stepMs / 1000)}s`,
      });
      const { kept, total } = limitSeries(res.data.result as PromSeries[], cfg.MAX_SERIES);
      return {
        query,
        start: w.start.toISOString(),
        end: w.end.toISOString(),
        step: `${String(stepMs / 1000)}s`,
        series_total: total,
        series: kept.map((s) => summarizeSeries(s)),
        ...(res.warnings ? { warnings: res.warnings } : {}),
      };
    },
  });

  r.tool({
    name: "obs.logql_query",
    title: "LogQL query (Loki)",
    description:
      "Run a LogQL query over a window (default last 15m). Log queries return the newest lines " +
      "first (limit ≤ 200) as UNTRUSTED data; metric queries (rate, count_over_time) return " +
      'summarised series. Example: `{service_name="shopflow"} |= "error"`.',
    input: z.object({
      query: queryArg,
      start: timeArg("Window start"),
      end: timeArg("Window end"),
      limit: z.number().int().min(1).max(200).default(50),
    }),
    handler: async ({ query, start, end, limit }) => {
      const w = resolveWindow({ start, end }, limits);
      const raw = await getJson(
        buildUrl(cfg.LOKI_URL, "loki/api/v1/query_range", {
          query,
          start: `${String(w.start.getTime())}000000`,
          end: `${String(w.end.getTime())}000000`,
          limit: String(limit),
          direction: "backward",
        }),
        up("loki"),
      );
      const parsed = PromResponse.safeParse(raw);
      if (!parsed.success) throw new ToolError("loki returned an unexpected payload");
      const { resultType, result } = parsed.data.data;
      const base = { query, start: w.start.toISOString(), end: w.end.toISOString(), resultType };
      if (resultType === "matrix") {
        const { kept, total } = limitSeries(result as PromSeries[], cfg.MAX_SERIES);
        return { ...base, series_total: total, series: kept.map((s) => summarizeSeries(s)) };
      }
      if (resultType !== "streams")
        throw new ToolError(`unsupported loki result type ${resultType}`);

      const streams = result as { stream: Record<string, string>; values: [string, string][] }[];
      const lines = streams
        .flatMap((s, idx) => s.values.map(([ns, line]) => ({ ns: BigInt(ns), line, stream: idx })))
        .sort((a, b) => (a.ns === b.ns ? 0 : a.ns > b.ns ? -1 : 1))
        .slice(0, limit);
      return {
        ...base,
        streams: streams.map((s, idx) => ({ stream: idx, labels: s.stream })),
        lines_returned: lines.length,
        logs: wrapUntrusted(
          "loki",
          lines.map((l) => ({
            text: l.line,
            meta: { ts: new Date(Number(l.ns / 1_000_000n)).toISOString(), stream: l.stream },
          })),
          cfg.MAX_ITEM_BYTES,
        ),
      };
    },
  });

  r.tool({
    name: "obs.traceql_search",
    title: "TraceQL search (Tempo)",
    description:
      "Search traces with TraceQL over a window (default last 15m, limit ≤ 20). Returns trace " +
      "ids, root service/operation, duration and matched spans. Example: " +
      '`{ resource.service.name = "shopflow" && duration > 500ms }`.',
    input: z.object({
      query: queryArg,
      start: timeArg("Window start"),
      end: timeArg("Window end"),
      limit: z.number().int().min(1).max(20).default(10),
    }),
    handler: async ({ query, start, end, limit }) => {
      const w = resolveWindow({ start, end }, limits);
      const raw = await getJson(
        buildUrl(cfg.TEMPO_URL, "api/search", {
          q: query,
          start: String(Math.floor(w.start.getTime() / 1000)),
          end: String(Math.ceil(w.end.getTime() / 1000)),
          limit: String(limit),
          spss: "5",
        }),
        up("tempo"),
      );
      const traces = (raw as { traces?: Record<string, unknown>[] }).traces ?? [];
      const spanDetails: { text: string; meta: Record<string, string> }[] = [];
      const summary = traces.slice(0, limit).map((t) => {
        const traceId = normalizeTraceId(toHexId(t["traceID"]));
        const spanSets = (t["spanSets"] ?? (t["spanSet"] ? [t["spanSet"]] : [])) as {
          spans?: Record<string, unknown>[];
        }[];
        const spans = spanSets.flatMap((s) => s.spans ?? []);
        for (const s of spans) {
          const attrs = s["attributes"] as OtlpAttr[] | undefined;
          if (attrs?.length) {
            spanDetails.push({
              text: JSON.stringify(attrsToObject(attrs)),
              meta: { traceId, spanId: toHexId(s["spanID"]) },
            });
          }
        }
        return {
          traceId,
          rootService: t["rootServiceName"] ?? null,
          rootName: t["rootTraceName"] ?? null,
          start: t["startTimeUnixNano"]
            ? new Date(Number(nanos(t["startTimeUnixNano"]) / 1_000_000n)).toISOString()
            : null,
          durationMs: t["durationMs"] ?? null,
          matchedSpans: spans.map((s) => ({
            spanId: toHexId(s["spanID"]),
            name: s["name"] ?? null,
            durationMs: s["durationNanos"] ? Number(s["durationNanos"]) / 1e6 : null,
          })),
        };
      });
      return {
        query,
        start: w.start.toISOString(),
        end: w.end.toISOString(),
        traces: summary,
        span_attributes: wrapUntrusted("tempo", spanDetails, cfg.MAX_ITEM_BYTES),
      };
    },
  });

  r.tool({
    name: "obs.get_trace",
    title: "Get one trace (Tempo)",
    description:
      "Fetch one trace by id and return its span tree in start order (service, operation, " +
      "duration, status, offset from trace start). Full attributes and exception events of the " +
      "slowest and failed spans are included as UNTRUSTED data.",
    input: z.object({
      traceId: z
        .string()
        .regex(/^[0-9a-fA-F]{16,32}$/, "hex trace id")
        .describe("Hex trace id"),
      maxSpans: z.number().int().min(1).max(300).default(150),
    }),
    handler: async ({ traceId, maxSpans }) => {
      const raw = await getJson(
        buildUrl(cfg.TEMPO_URL, `api/v2/traces/${normalizeTraceId(traceId)}`),
        up("tempo"),
      ).catch((e: unknown) => {
        if (e instanceof ToolError && e.message.includes("HTTP 404")) {
          throw new ToolError(`trace ${normalizeTraceId(traceId)} not found`);
        }
        throw e;
      });
      const root = raw as { trace?: { resourceSpans?: unknown[] }; resourceSpans?: unknown[] };
      const resourceSpans = (root.trace?.resourceSpans ?? root.resourceSpans ?? []) as {
        resource?: { attributes?: OtlpAttr[] };
        scopeSpans?: { spans?: Record<string, unknown>[] }[];
      }[];
      interface Flat {
        spanId: string;
        parentSpanId: string | null;
        service: unknown;
        name: unknown;
        kind: unknown;
        startNs: bigint;
        durationMs: number;
        status: unknown;
        attrs: Record<string, unknown>;
        events: unknown;
      }
      const flat: Flat[] = [];
      for (const rs of resourceSpans) {
        const service = attrsToObject(rs.resource?.attributes)["service.name"] ?? null;
        for (const ss of rs.scopeSpans ?? []) {
          for (const s of ss.spans ?? []) {
            const startNs = nanos(s["startTimeUnixNano"]);
            const endNs = nanos(s["endTimeUnixNano"]);
            const parent = toHexId(s["parentSpanId"]);
            flat.push({
              spanId: toHexId(s["spanId"]),
              parentSpanId: parent || null,
              service,
              name: s["name"] ?? null,
              kind: s["kind"] ?? null,
              startNs,
              durationMs: Number(endNs - startNs) / 1e6,
              status: (s["status"] as { code?: unknown } | undefined)?.code ?? null,
              attrs: attrsToObject(s["attributes"] as OtlpAttr[] | undefined),
              events: s["events"] ?? null,
            });
          }
        }
      }
      if (flat.length === 0) throw new ToolError(`trace ${traceId} not found`);
      flat.sort((a, b) => (a.startNs === b.startNs ? 0 : a.startNs < b.startNs ? -1 : 1));
      const t0 = flat[0]?.startNs ?? 0n;
      const isError = (f: Flat) => f.status === "STATUS_CODE_ERROR" || f.status === 2;
      const detailIds = new Set(
        [...flat]
          .sort((a, b) => b.durationMs - a.durationMs)
          .slice(0, 5)
          .concat(flat.filter(isError).slice(0, 10))
          .map((f) => f.spanId),
      );
      return {
        traceId: normalizeTraceId(traceId),
        span_total: flat.length,
        services: [...new Set(flat.map((f) => f.service))],
        durationMs: Math.max(...flat.map((f) => Number(f.startNs - t0) / 1e6 + f.durationMs)),
        spans: flat.slice(0, maxSpans).map((f) => ({
          spanId: f.spanId,
          parentSpanId: f.parentSpanId,
          service: f.service,
          name: f.name,
          kind: f.kind,
          offsetMs: Number(f.startNs - t0) / 1e6,
          durationMs: f.durationMs,
          status: f.status,
          attributes: Object.fromEntries(
            Object.entries(f.attrs).filter(([k]) => TRUSTED_SPAN_ATTRS.has(k)),
          ),
        })),
        span_details: wrapUntrusted(
          "tempo",
          flat
            .filter((f) => detailIds.has(f.spanId))
            .map((f) => ({
              text: JSON.stringify({ attributes: f.attrs, events: f.events }),
              meta: { spanId: f.spanId },
            })),
          cfg.MAX_ITEM_BYTES,
        ),
      };
    },
  });

  r.tool({
    name: "obs.active_alerts",
    title: "Active alerts (Alertmanager)",
    description: "List currently firing, non-silenced alerts with labels, summary and start time.",
    input: z.object({
      filter: z
        .string()
        .max(200)
        .optional()
        .describe('Alertmanager matcher, e.g. alertname="ShopflowHighLatency"'),
    }),
    handler: async ({ filter }) => {
      const url = buildUrl(cfg.ALERTMANAGER_URL, "api/v2/alerts", {
        active: "true",
        silenced: "false",
        inhibited: "false",
      });
      if (filter) url.searchParams.append("filter", filter);
      const alerts = (await getJson(url, up("alertmanager"))) as {
        labels?: Record<string, string>;
        annotations?: Record<string, string>;
        startsAt?: string;
        fingerprint?: string;
      }[];
      return {
        alerts_total: alerts.length,
        alerts: alerts.slice(0, cfg.MAX_SERIES).map((a) => ({
          fingerprint: a.fingerprint ?? null,
          labels: a.labels ?? {},
          summary: a.annotations?.["summary"] ?? null,
          description: a.annotations?.["description"] ?? null,
          startsAt: a.startsAt ?? null,
        })),
      };
    },
  });
}
