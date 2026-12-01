/**
 * Runs allow-listed k6 scenarios as child processes. Runs are asynchronous (start → poll) so a
 * multi-minute load test never hits an MCP client's request timeout. One run at a time: parallel
 * load tests would distort each other's numbers and the perf agent's statistics.
 *
 * k6 only generates load against LOAD_TARGET_URL; agents choose a scenario id and bounded
 * VUs/duration, never a script, a URL or k6 flags.
 */
import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { createReadStream, existsSync } from "node:fs";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { ToolError, truncateUtf8 } from "./guards.js";
import { log } from "./log.js";

export interface Scenario {
  id: string;
  script: string;
  description: string;
  defaultVus: number;
  defaultDurationSeconds: number;
}

/** The allow-list. Scripts live in K6_SCRIPTS_DIR (deploy/k6 in the repo, /app/k6 in the image). */
export const SCENARIOS: readonly Scenario[] = [
  {
    id: "shopflow-traffic",
    script: "shopflow-traffic.js",
    description:
      "Mixed shopflow traffic: 30% POST /orders, 45% GET /orders/{id}, 25% GET /customers/{id}/orders.",
    defaultVus: 10,
    defaultDurationSeconds: 60,
  },
  {
    id: "shopflow-perf",
    script: "shopflow-perf.js",
    description:
      "Closed-loop read-heavy shopflow load for perf tuning (no think time): 55% GET /customers/{id}/orders, " +
      "35% GET /orders/{id}, 10% POST /orders.",
    defaultVus: 20,
    defaultDurationSeconds: 30,
  },
];

export type RunStatus = "running" | "succeeded" | "failed";

export interface RunSummary {
  requests: number | null;
  requestRate: number | null;
  failedRate: number | null;
  checksPassed: number | null;
  checksFailed: number | null;
  iterations: number | null;
  durationMs: Record<string, number>;
}

export interface LoadRun {
  runId: string;
  scenario: string;
  vus: number;
  durationSeconds: number;
  idempotencyKey: string | null;
  status: RunStatus;
  startedAt: string;
  finishedAt: string | null;
  exitCode: number | null;
  summary: RunSummary | null;
  /** Requests whose duration was recorded; samplesMs (on request) is an even subsample of them. */
  sampleCount: number | null;
  error: string | null;
}

export interface RunnerOptions {
  binary: string;
  scriptsDir: string;
  targetUrl: string;
  maxVus: number;
  maxDurationSeconds: number;
  /** Cap on per-request durations kept per run (an even subsample in time order). */
  maxSamples?: number;
}

const TREND_STATS = "avg,min,med,max,p(90),p(95),p(99)";
const KEEP_RUNS = 20;
const DEFAULT_MAX_SAMPLES = 2_500;

/**
 * Reads http_req_duration values (ms) from k6's CSV output in time order and keeps an even
 * subsample of at most maxSamples, rounded to 0.1 ms. Raw latencies are what perf-agent's
 * statistics need (Mann-Whitney U, bootstrap CI of p99); the summary alone has no spread.
 */
export async function readDurationSamples(
  csvFile: string,
  maxSamples: number,
): Promise<{ count: number; samples: number[] }> {
  const all: number[] = [];
  const lines = createInterface({ input: createReadStream(csvFile, "utf8"), crlfDelay: Infinity });
  let nameIdx = -1;
  let valueIdx = -1;
  for await (const line of lines) {
    if (nameIdx < 0) {
      const header = line.split(",");
      nameIdx = header.indexOf("metric_name");
      valueIdx = header.indexOf("metric_value");
      if (nameIdx < 0 || valueIdx < 0) return { count: 0, samples: [] };
      continue;
    }
    // Only the first columns matter, and they never contain commas.
    if (!line.startsWith("http_req_duration,")) continue;
    const cols = line.split(",", Math.max(nameIdx, valueIdx) + 1);
    const v = Number(cols[valueIdx]);
    if (cols[nameIdx] === "http_req_duration" && Number.isFinite(v) && v >= 0) all.push(v);
  }
  const n = all.length;
  const keep = Math.min(n, Math.max(1, maxSamples));
  const samples: number[] = [];
  for (let i = 0; i < keep; i++) {
    const v = all[Math.floor((i * n) / keep)] ?? 0;
    samples.push(Math.round(v * 10) / 10);
  }
  return { count: n, samples };
}

/** Extracts the numbers the agents need from a `--summary-export` document. */
export function parseSummary(doc: unknown): RunSummary {
  const metrics = (doc as { metrics?: Record<string, Record<string, unknown>> }).metrics ?? {};
  const num = (v: unknown) => (typeof v === "number" && Number.isFinite(v) ? v : null);
  const dur = metrics["http_req_duration"] ?? {};
  const failed = metrics["http_req_failed"] ?? {};
  const checks = metrics["checks"] ?? {};
  return {
    requests: num(metrics["http_reqs"]?.["count"]),
    requestRate: num(metrics["http_reqs"]?.["rate"]),
    failedRate: num(failed["value"]) ?? num(failed["rate"]),
    checksPassed: num(checks["passes"]),
    checksFailed: num(checks["fails"]),
    iterations: num(metrics["iterations"]?.["count"]),
    durationMs: Object.fromEntries(
      Object.entries(dur).flatMap(([k, v]) =>
        typeof v === "number" ? [[k, Number(v.toFixed(3))]] : [],
      ),
    ),
  };
}

export class LoadRunner {
  private readonly runs = new Map<string, LoadRun>();
  private readonly samples = new Map<string, number[]>();
  private readonly byKey = new Map<string, string>();
  private readonly children = new Set<ReturnType<typeof spawn>>();

  constructor(private readonly opts: RunnerOptions) {}

  get scenarios(): readonly Scenario[] {
    return SCENARIOS;
  }

  get(runId: string): LoadRun | undefined {
    return this.runs.get(runId);
  }

  /** Per-request durations (ms) of a finished run, an even subsample in time order. */
  samplesOf(runId: string): number[] | undefined {
    return this.samples.get(runId);
  }

  list(): LoadRun[] {
    return [...this.runs.values()].reverse();
  }

  start(req: {
    scenario: string;
    vus?: number | undefined;
    durationSeconds?: number | undefined;
    idempotencyKey?: string | undefined;
  }): { run: LoadRun; reused: boolean } {
    if (req.idempotencyKey) {
      const existing = this.byKey.get(req.idempotencyKey);
      const run = existing ? this.runs.get(existing) : undefined;
      if (run) return { run, reused: true };
    }
    const scenario = SCENARIOS.find((s) => s.id === req.scenario);
    if (!scenario) {
      throw new ToolError(
        `unknown scenario ${req.scenario} (allowed: ${SCENARIOS.map((s) => s.id).join(", ")})`,
      );
    }
    // Scenario defaults are clamped to the configured limits; explicit values must fit them.
    const vus = req.vus ?? Math.min(scenario.defaultVus, this.opts.maxVus);
    const durationSeconds =
      req.durationSeconds ??
      Math.min(scenario.defaultDurationSeconds, this.opts.maxDurationSeconds);
    if (vus > this.opts.maxVus) throw new ToolError(`vus must be ≤ ${String(this.opts.maxVus)}`);
    if (durationSeconds > this.opts.maxDurationSeconds) {
      throw new ToolError(`durationSeconds must be ≤ ${String(this.opts.maxDurationSeconds)}`);
    }
    const active = [...this.runs.values()].find((r) => r.status === "running");
    if (active) {
      throw new ToolError(
        `load run ${active.runId} is still running; wait for it (load.get_run) before starting another`,
      );
    }
    const script = resolve(this.opts.scriptsDir, scenario.script);
    if (!existsSync(script))
      throw new ToolError(`scenario script for ${scenario.id} is not installed`);

    const run: LoadRun = {
      runId: randomUUID(),
      scenario: scenario.id,
      vus,
      durationSeconds,
      idempotencyKey: req.idempotencyKey ?? null,
      status: "running",
      startedAt: new Date().toISOString(),
      finishedAt: null,
      exitCode: null,
      summary: null,
      sampleCount: null,
      error: null,
    };
    this.runs.set(run.runId, run);
    if (req.idempotencyKey) this.byKey.set(req.idempotencyKey, run.runId);
    this.prune();
    void this.execute(run, script);
    return { run, reused: false };
  }

  private prune(): void {
    while (this.runs.size > KEEP_RUNS) {
      const oldest = [...this.runs.values()].find((r) => r.status !== "running");
      if (!oldest) break;
      this.runs.delete(oldest.runId);
      this.samples.delete(oldest.runId);
      if (oldest.idempotencyKey) this.byKey.delete(oldest.idempotencyKey);
    }
  }

  private async execute(run: LoadRun, script: string): Promise<void> {
    const dir = await mkdtemp(join(tmpdir(), "vigil-k6-"));
    const summaryFile = join(dir, "summary.json");
    const samplesFile = join(dir, "samples.csv");
    const args = [
      "run",
      "--quiet",
      "--no-color",
      "--vus",
      String(run.vus),
      "--duration",
      `${String(run.durationSeconds)}s`,
      "--summary-trend-stats",
      TREND_STATS,
      "--summary-export",
      summaryFile,
      // Per-request samples for the statistics; few system tags keep the file small.
      "--out",
      `csv=${samplesFile}`,
      "--system-tags",
      "status,name,expected_response",
      "-e",
      `BASE_URL=${this.opts.targetUrl}`,
      "-e",
      `VUS=${String(run.vus)}`,
      "-e",
      `DURATION=${String(run.durationSeconds)}s`,
      script,
    ];
    let output = "";
    try {
      const exitCode = await new Promise<number>((resolveExit, reject) => {
        const child = spawn(this.opts.binary, args, {
          stdio: ["ignore", "pipe", "pipe"],
          env: { PATH: process.env["PATH"] ?? "", HOME: dir, K6_NO_USAGE_REPORT: "true" },
        });
        this.children.add(child);
        const collect = (b: Buffer) => {
          output = (output + b.toString("utf8")).slice(-8_192);
        };
        child.stdout.on("data", collect);
        child.stderr.on("data", collect);
        // Hard stop well after the requested duration (k6 adds a short graceful stop).
        const killer = setTimeout(() => child.kill("SIGKILL"), (run.durationSeconds + 60) * 1000);
        child.on("error", (err) => {
          clearTimeout(killer);
          this.children.delete(child);
          reject(err);
        });
        child.on("close", (code) => {
          clearTimeout(killer);
          this.children.delete(child);
          resolveExit(code ?? -1);
        });
      });
      run.exitCode = exitCode;
      if (existsSync(summaryFile)) {
        run.summary = parseSummary(JSON.parse(await readFile(summaryFile, "utf8")) as unknown);
      }
      if (existsSync(samplesFile)) {
        const { count, samples } = await readDurationSamples(
          samplesFile,
          this.opts.maxSamples ?? DEFAULT_MAX_SAMPLES,
        );
        run.sampleCount = count;
        this.samples.set(run.runId, samples);
      }
      // k6 exits 99 when thresholds fail; the run still produced valid measurements.
      run.status = run.summary && (exitCode === 0 || exitCode === 99) ? "succeeded" : "failed";
      if (run.status === "failed")
        run.error = truncateUtf8(output.trim(), 2_000).text || `k6 exited ${String(exitCode)}`;
    } catch (err) {
      run.status = "failed";
      run.error = `could not start k6: ${err instanceof Error ? err.message : String(err)}`;
    } finally {
      run.finishedAt = new Date().toISOString();
      await rm(dir, { recursive: true, force: true });
      log("info", "load run finished", {
        runId: run.runId,
        scenario: run.scenario,
        status: run.status,
        exitCode: run.exitCode,
      });
    }
  }

  /** Stops running k6 processes (graceful shutdown). */
  stopAll(): void {
    for (const c of this.children) c.kill("SIGTERM");
  }
}
