import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { LoadRunner, parseSummary, SCENARIOS } from "../src/load-runner.js";
import { connect, testConfig, testDeps, type Connected } from "./helpers.js";

const FAKE_K6 = resolve(import.meta.dirname, "fixtures/fake-k6.mjs");

function scriptsDir(marker = ""): string {
  const dir = mkdtempSync(join(tmpdir(), "vigil-k6-test-"));
  writeFileSync(join(dir, "shopflow-traffic.js"), `// ${marker}\nexport default function () {}\n`);
  return dir;
}

async function setup(marker = ""): Promise<{ mcp: Connected; dir: string }> {
  const dir = scriptsDir(marker);
  const cfg = testConfig({
    K6_SCRIPTS_DIR: dir,
    LOAD_MAX_VUS: "20",
    LOAD_MAX_DURATION_SECONDS: "120",
  });
  const load = new LoadRunner({
    binary: FAKE_K6,
    scriptsDir: dir,
    targetUrl: "http://shopflow:8080",
    maxVus: 20,
    maxDurationSeconds: 120,
  });
  return { mcp: await connect(testDeps({ cfg, load })), dir };
}

async function waitDone(mcp: Connected, runId: string): Promise<Record<string, unknown>> {
  for (let i = 0; i < 100; i++) {
    const r = await mcp.call("load.get_run", { runId });
    if (r.json["status"] !== "running") return r.json;
    await new Promise((res) => setTimeout(res, 50));
  }
  throw new Error("run did not finish");
}

let current: Connected | undefined;
afterEach(async () => {
  await current?.close();
  current = undefined;
});

describe("load tools", () => {
  it("load.list_scenarios shows the allow-list and limits", async () => {
    const { mcp } = await setup();
    current = mcp;
    const r = await mcp.call("load.list_scenarios");
    expect((r.json["scenarios"] as { id: string }[]).map((s) => s.id)).toEqual(
      SCENARIOS.map((s) => s.id),
    );
    expect(r.json["limits"]).toEqual({ maxVus: 20, maxDurationSeconds: 120 });
  });

  it("runs a scenario asynchronously and returns the k6 summary", async () => {
    const { mcp, dir } = await setup();
    current = mcp;
    const start = await mcp.call("load.start_run", {
      scenario: "shopflow-traffic",
      vus: 5,
      durationSeconds: 30,
    });
    expect(start.isError).toBe(false);
    expect(start.json["status"]).toBe("running");
    const done = await waitDone(mcp, start.json["runId"] as string);
    expect(done["status"]).toBe("succeeded");
    expect(done["summary"]).toMatchObject({
      requests: 1234,
      failedRate: 0,
      checksFailed: 0,
      durationMs: { "p(99)": 120.4, avg: 12.346 },
    });
    // The agent controls only scenario/vus/duration; the target URL comes from config.
    const argv = JSON.parse(readFileSync(join(dir, "argv.json"), "utf8")) as string[];
    expect(argv.slice(0, 6)).toEqual(["run", "--quiet", "--no-color", "--vus", "5", "--duration"]);
    expect(argv).toContain("BASE_URL=http://shopflow:8080");
    expect(argv.at(-1)).toBe(join(dir, "shopflow-traffic.js"));
  });

  it("returns the same run for a repeated idempotency key", async () => {
    const { mcp } = await setup("fake:slow");
    current = mcp;
    const a = await mcp.call("load.start_run", {
      scenario: "shopflow-traffic",
      idempotencyKey: "inc-1:step-4",
    });
    const b = await mcp.call("load.start_run", {
      scenario: "shopflow-traffic",
      idempotencyKey: "inc-1:step-4",
    });
    expect(b.isError).toBe(false);
    expect(b.json["runId"]).toBe(a.json["runId"]);
    expect(b.json["reused"]).toBe(true);
    await waitDone(mcp, a.json["runId"] as string);
  });

  it("allows only one run at a time", async () => {
    const { mcp } = await setup("fake:slow");
    current = mcp;
    const a = await mcp.call("load.start_run", { scenario: "shopflow-traffic" });
    const b = await mcp.call("load.start_run", { scenario: "shopflow-traffic" });
    expect(b.isError).toBe(true);
    expect(b.text).toMatch(/is still running/);
    await waitDone(mcp, a.json["runId"] as string);
  });

  it("reports k6 failures with its output", async () => {
    const { mcp } = await setup("fake:fail");
    current = mcp;
    const start = await mcp.call("load.start_run", { scenario: "shopflow-traffic" });
    const done = await waitDone(mcp, start.json["runId"] as string);
    expect(done["status"]).toBe("failed");
    expect(done["exitCode"]).toBe(107);
    expect(done["error"]).toContain("connection refused");
  });

  it.each([
    [{ scenario: "rm -rf /" }, /unknown scenario/],
    [{ scenario: "shopflow-traffic", vus: 21 }, /Input validation error/],
    [{ scenario: "shopflow-traffic", durationSeconds: 3600 }, /Input validation error/],
  ])("rejects %j", async (args, msg) => {
    const { mcp } = await setup();
    current = mcp;
    const r = await mcp.call("load.start_run", args);
    expect(r.isError).toBe(true);
    expect(r.text).toMatch(msg);
  });

  it("reports a missing k6 binary as a failed run", async () => {
    const dir = scriptsDir();
    const load = new LoadRunner({
      binary: "/nonexistent/k6",
      scriptsDir: dir,
      targetUrl: "http://x",
      maxVus: 5,
      maxDurationSeconds: 60,
    });
    const { run } = load.start({ scenario: "shopflow-traffic" });
    for (let i = 0; i < 50 && load.get(run.runId)?.status === "running"; i++) {
      await new Promise((res) => setTimeout(res, 20));
    }
    expect(load.get(run.runId)?.status).toBe("failed");
    expect(load.get(run.runId)?.error).toMatch(/could not start k6/);
  });

  it("load.get_run reports unknown run ids", async () => {
    const { mcp } = await setup();
    current = mcp;
    const r = await mcp.call("load.get_run", { runId: "6f1f8a3e-6a43-4f0e-9a51-0d9b1f3f6a10" });
    expect(r.isError).toBe(true);
    expect(r.text).toMatch(/unknown runId/);
  });
});

describe("parseSummary", () => {
  it("tolerates missing metrics", () => {
    expect(parseSummary({})).toEqual({
      requests: null,
      requestRate: null,
      failedRate: null,
      checksPassed: null,
      checksFailed: null,
      iterations: null,
      durationMs: {},
    });
  });
});
