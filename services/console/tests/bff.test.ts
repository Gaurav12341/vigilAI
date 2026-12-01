import { mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { ApprovalDecisionSchema } from "@vigil/contracts";
import type pg from "pg";
import { describe, expect, it } from "vitest";
import { DecisionRequestSchema, IncidentDetailSchema, type IncidentDetail } from "../lib/api-types";
import { readResults } from "../lib/server/benchmarks";
import { recordDecision } from "../lib/server/decisions";
import { publishOutboxBatch, toStreamEvent, type OutboxRow } from "../lib/server/kafka";
import { age, traceUrl } from "../lib/utils";

/** A pg.Pool stand-in that records every query of the one client it hands out. */
function fakePool(rows: unknown[] = [], failOn?: RegExp) {
  const queries: { sql: string; params?: unknown[] }[] = [];
  let released = false;
  const client = {
    query: async (sql: string, params?: unknown[]) => {
      queries.push({ sql, params });
      if (failOn?.test(sql)) throw new Error("boom");
      return { rows: sql.startsWith("SELECT") ? rows : [] };
    },
    release: () => {
      released = true;
    },
  };
  const pool = { connect: async () => client } as unknown as pg.Pool;
  return { pool, queries, released: () => released };
}

function detail(
  overrides: Partial<IncidentDetail> = {},
  state: IncidentDetail["incident"]["state"] = "AwaitingApproval",
): IncidentDetail {
  return {
    incident: {
      incidentId: "inc-1",
      skill: "rca",
      state,
      alert: "ShopflowMemoryHigh",
      fingerprint: "f",
      signalCount: 1,
      stepsUsed: 3,
      llmTokensUsed: 100,
      createdAt: "2026-11-28T10:00:00Z",
      updatedAt: "2026-11-28T10:05:00Z",
    },
    alert: {
      name: "ShopflowMemoryHigh",
      labels: {},
      annotations: {},
      firstSeen: "2026-11-28T10:00:00Z",
    },
    traceId: null,
    diagnosis: null,
    escalationReason: null,
    proposal: {
      proposalId: "inc-1:p1",
      incidentId: "inc-1",
      action: "restart_deployment",
      params: { namespace: "shopflow", deployment: "shopflow" },
      evidence: [],
      risk: "low",
      blastRadius: "deployment shopflow/shopflow",
      rollbackPlan: "not reversible",
      verification: {
        description: "d",
        promql: "up",
        comparator: "lt",
        threshold: 1,
        windowSeconds: 120,
      },
    },
    decision: null,
    action: null,
    transitions: [],
    steps: [],
    audit: [],
    ...overrides,
  };
}

const request = { proposalId: "inc-1:p1", decision: "approved" as const, by: "alice", reason: "" };

describe("decision requests", () => {
  it("accepts a plain name and rejects policy:* and odd characters", () => {
    expect(DecisionRequestSchema.safeParse(request).success).toBe(true);
    expect(DecisionRequestSchema.safeParse({ ...request, by: "policy:auto-approve" }).success).toBe(
      false,
    );
    expect(DecisionRequestSchema.safeParse({ ...request, by: "a b" }).success).toBe(false);
    expect(DecisionRequestSchema.safeParse({ ...request, decision: "maybe" }).success).toBe(false);
    expect(DecisionRequestSchema.safeParse({ ...request, extra: 1 }).success).toBe(false);
  });

  it("writes the audit row and a contract-valid outbox row in one transaction", async () => {
    const db = fakePool();
    const result = await recordDecision(
      db.pool,
      detail(),
      request,
      () => new Date("2026-11-28T11:00:00Z"),
    );

    expect(result.ok).toBe(true);
    expect(db.queries.map((q) => q.sql.split(" ")[0])).toEqual([
      "BEGIN",
      "INSERT",
      "INSERT",
      "COMMIT",
    ]);
    const outbox = db.queries[1]!;
    expect(outbox.sql).toContain("console_outbox");
    expect(outbox.params?.[1]).toBe("vigil.decisions.v1");
    expect(outbox.params?.[3]).toBe("dev.vigil.approval-decision.v1");
    const payload = ApprovalDecisionSchema.parse(JSON.parse(outbox.params?.[4] as string));
    expect(payload).toEqual({
      proposalId: "inc-1:p1",
      decision: "approved",
      by: "alice",
      reason: "",
      at: "2026-11-28T11:00:00.000Z",
    });
    expect(db.queries[2]!.sql).toContain("audit_log");
    expect(db.queries[2]!.params?.[3]).toBe("console.approved");
    expect(db.released()).toBe(true);
  });

  it("refuses when the incident is not waiting, already decided, or the proposal is stale", async () => {
    const db = fakePool();
    expect(await recordDecision(db.pool, null, request)).toMatchObject({ ok: false, status: 404 });
    expect(await recordDecision(db.pool, detail({}, "Executing"), request)).toMatchObject({
      ok: false,
      status: 409,
    });
    expect(
      await recordDecision(
        db.pool,
        detail({ decision: { decision: "approved", by: "bob", reason: "", at: "x" } }),
        request,
      ),
    ).toMatchObject({ ok: false, status: 409 });
    expect(
      await recordDecision(db.pool, detail(), { ...request, proposalId: "inc-1:p0" }),
    ).toMatchObject({ ok: false, status: 409 });
    expect(db.queries).toHaveLength(0);
  });

  it("rolls back when a write fails", async () => {
    const db = fakePool([], /audit_log/);
    await expect(recordDecision(db.pool, detail(), request)).rejects.toThrow("boom");
    expect(db.queries.at(-1)!.sql).toBe("ROLLBACK");
    expect(db.released()).toBe(true);
  });
});

describe("outbox publisher", () => {
  const row: OutboxRow = {
    id: "1",
    event_id: "e1",
    topic: "vigil.decisions.v1",
    message_key: "inc-1",
    ce_type: "t",
    payload: "{}",
  };

  it("sends each claimed row, then marks it published", async () => {
    const db = fakePool([row]);
    const sent: OutboxRow[] = [];
    expect(await publishOutboxBatch(db.pool, async (r) => void sent.push(r))).toBe(1);
    expect(sent).toEqual([row]);
    expect(db.queries[1]!.sql).toContain("FOR UPDATE SKIP LOCKED");
    expect(db.queries[2]!.sql).toContain("SET published_at = now()");
    expect(db.queries.at(-1)!.sql).toBe("COMMIT");
  });

  it("leaves the row unpublished when sending fails", async () => {
    const db = fakePool([row]);
    await expect(
      publishOutboxBatch(db.pool, async () => {
        throw new Error("broker down");
      }),
    ).rejects.toThrow("broker down");
    expect(db.queries.some((q) => q.sql.includes("published_at = now()"))).toBe(false);
    expect(db.queries.at(-1)!.sql).toBe("ROLLBACK");
  });
});

describe("stream events", () => {
  it("maps Vigil topics and drops everything else", () => {
    expect(toStreamEvent("vigil.agent-steps.v1", "inc-1", '{"a":1}')).toEqual({
      topic: "agent-steps",
      incidentId: "inc-1",
      payload: { a: 1 },
    });
    expect(toStreamEvent("vigil.signals.v1", "inc-1", "{}")).toBeNull();
    expect(toStreamEvent("vigil.actions.v1", undefined, "{}")).toBeNull();
    expect(toStreamEvent("vigil.actions.v1", "inc-1", "not json")).toBeNull();
  });
});

describe("helpers", () => {
  it("formats ages", () => {
    const now = Date.parse("2026-11-28T12:00:00Z");
    expect(age("2026-11-28T11:59:30Z", now)).toBe("30s");
    expect(age("2026-11-28T11:15:00Z", now)).toBe("45m");
    expect(age("2026-11-28T09:55:00Z", now)).toBe("2h 5m");
    expect(age("2026-11-25T12:00:00Z", now)).toBe("3d");
  });

  it("links a trace to Grafana Explore on the Tempo datasource", () => {
    const url = traceUrl("http://localhost:3000/", "0ffce1ad26ee0b9116fd4c9cb67ee5fd");
    expect(url.startsWith("http://localhost:3000/explore?schemaVersion=1&panes=")).toBe(true);
    expect(decodeURIComponent(url)).toContain('"query":"0ffce1ad26ee0b9116fd4c9cb67ee5fd"');
  });

  it("lists real result files only, newest first", async () => {
    const dir = await mkdtemp(path.join(tmpdir(), "vigil-results-"));
    expect(await readResults(dir)).toEqual([]);
    await writeFile(
      path.join(dir, "a.json"),
      JSON.stringify({ metrics: { rcaAccuracy: "8/10", n: 10, nested: { x: 1 } } }),
    );
    await writeFile(path.join(dir, "notes.txt"), "ignored");
    const results = await readResults(dir);
    expect(results).toHaveLength(1);
    expect(results[0]!.metrics).toEqual({ rcaAccuracy: "8/10", n: 10 });
    expect(await readResults(path.join(dir, "missing"))).toEqual([]);
  });
});

describe("incident detail schema", () => {
  it("accepts a DLQ incident with fixes and ledger counts, and an RCA one without", () => {
    const dlq: NonNullable<IncidentDetail["dlq"]> = {
      topic: "shopflow.orders.dlq",
      ranges: "0:120-420",
      messages: 300,
      fixes: [
        {
          fixId: "fix-1",
          topic: "shopflow.orders.dlq",
          classification: "schema_drift",
          errorSignature: "deserialization | ... | shape:1a2b3c4d",
          messageCount: 48,
          fixType: "json_transform",
          transform: [{ op: "rename", path: "/customer_id", to: "/customerId" }],
          validation: { sampleSize: 48, passed: 48, failed: 0 },
        },
      ],
      ledger: [{ disposition: "replay", status: "produced", count: 300 }],
    };
    expect(IncidentDetailSchema.parse(detail({ dlq })).dlq?.fixes[0]?.fixType).toBe(
      "json_transform",
    );
    expect(IncidentDetailSchema.parse(detail()).dlq).toBeUndefined();
    expect(() =>
      IncidentDetailSchema.parse(detail({ dlq: { ...dlq, fixes: [{ fixId: "x" }] } as never })),
    ).toThrow();
  });
});
