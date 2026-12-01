/** load.*: allow-listed k6 scenarios, started asynchronously and polled for results. */
import { z } from "zod";
import type { Config } from "../config.js";
import { ToolError } from "../guards.js";
import type { LoadRunner } from "../load-runner.js";
import type { ToolRegistrar } from "../toolkit.js";

export function registerLoadTools(r: ToolRegistrar, cfg: Config, runner: LoadRunner): void {
  r.tool({
    name: "load.list_scenarios",
    title: "List load scenarios",
    description: "The allow-listed k6 scenarios with their defaults and the VU/duration limits.",
    input: z.object({}),
    handler: () =>
      Promise.resolve({
        scenarios: runner.scenarios,
        limits: { maxVus: cfg.LOAD_MAX_VUS, maxDurationSeconds: cfg.LOAD_MAX_DURATION_SECONDS },
        recentRuns: runner
          .list()
          .map((x) => ({ runId: x.runId, scenario: x.scenario, status: x.status })),
      }),
  });

  r.tool({
    name: "load.start_run",
    title: "Start a load test",
    description:
      "Start an allow-listed k6 scenario against the system under test and return a runId " +
      "immediately; poll load.get_run for the result. One run at a time. Pass an " +
      "idempotencyKey (e.g. incidentId:stepId) so a retried call returns the same run instead of " +
      "starting a second one.",
    annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: true },
    input: z.object({
      scenario: z.string().min(1).max(100),
      vus: z.number().int().min(1).max(cfg.LOAD_MAX_VUS).optional(),
      durationSeconds: z.number().int().min(5).max(cfg.LOAD_MAX_DURATION_SECONDS).optional(),
      idempotencyKey: z.string().min(1).max(200).optional(),
    }),
    handler: ({ scenario, vus, durationSeconds, idempotencyKey }) => {
      const { run, reused } = runner.start({ scenario, vus, durationSeconds, idempotencyKey });
      return Promise.resolve({ ...run, reused });
    },
  });

  r.tool({
    name: "load.get_run",
    title: "Get load test result",
    description:
      "Status of a load run; when finished, the k6 summary: request count and rate, failure " +
      "rate, checks, and http_req_duration avg/min/med/max/p90/p95/p99 in ms. With " +
      "includeSamples, also samplesMs: per-request durations (an even subsample in time order, " +
      "at most LOAD_MAX_SAMPLES) for statistical comparison of runs.",
    input: z.object({ runId: z.uuid(), includeSamples: z.boolean().optional() }),
    handler: ({ runId, includeSamples }) => {
      const run = runner.get(runId);
      if (!run)
        throw new ToolError(
          `unknown runId ${runId} (runs are kept in memory; it may have expired)`,
        );
      if (!includeSamples || run.status === "running") return Promise.resolve({ ...run });
      return Promise.resolve({ ...run, samplesMs: runner.samplesOf(runId) ?? [] });
    },
  });
}
