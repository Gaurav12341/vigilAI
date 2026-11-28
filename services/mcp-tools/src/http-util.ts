/** Bounded, timed HTTP GETs against upstream read APIs (Prometheus, Loki, Tempo, ...). */
import { ToolError, truncateUtf8 } from "./guards.js";

/** Hard limit on how much of an upstream body we buffer before parsing (before result caps). */
const MAX_UPSTREAM_BYTES = 8 * 1024 * 1024;

export interface UpstreamOptions {
  /** Name shown to the agent in errors, e.g. "prometheus". */
  name: string;
  timeoutMs: number;
  headers?: Record<string, string>;
}

async function readBounded(res: Response, name: string): Promise<string> {
  const len = Number(res.headers.get("content-length") ?? "0");
  if (len > MAX_UPSTREAM_BYTES) {
    throw new ToolError(`${name} response too large (${String(len)} bytes); narrow the query`);
  }
  if (!res.body) return "";
  const chunks: Uint8Array[] = [];
  let total = 0;
  for await (const chunk of res.body as AsyncIterable<Uint8Array>) {
    total += chunk.byteLength;
    if (total > MAX_UPSTREAM_BYTES) {
      throw new ToolError(`${name} response too large; narrow the query`);
    }
    chunks.push(chunk);
  }
  return Buffer.concat(chunks).toString("utf8");
}

/** GET a JSON document. Upstream failures become ToolErrors the agent can read and act on. */
export async function getJson(url: URL, opts: UpstreamOptions): Promise<unknown> {
  let res: Response;
  try {
    res = await fetch(url, {
      method: "GET",
      headers: { accept: "application/json", ...opts.headers },
      signal: AbortSignal.timeout(opts.timeoutMs),
    });
  } catch (err) {
    const reason =
      err instanceof Error && err.name === "TimeoutError"
        ? `timed out after ${String(opts.timeoutMs)} ms`
        : "unreachable";
    throw new ToolError(`${opts.name} ${reason}`);
  }
  const body = await readBounded(res, opts.name);
  if (!res.ok) {
    // Upstream error bodies (e.g. a PromQL parse error) help the agent fix its query.
    throw new ToolError(
      `${opts.name} returned HTTP ${String(res.status)}: ${truncateUtf8(body.trim(), 500).text}`,
    );
  }
  try {
    return JSON.parse(body) as unknown;
  } catch {
    throw new ToolError(`${opts.name} returned a non-JSON response`);
  }
}

export function buildUrl(base: string, path: string, params: Record<string, string> = {}): URL {
  const url = new URL(path, base.endsWith("/") ? base : base + "/");
  for (const [k, v] of Object.entries(params)) url.searchParams.set(k, v);
  return url;
}
