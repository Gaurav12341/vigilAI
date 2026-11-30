import { randomUUID } from "node:crypto";
import { ApprovalDecisionSchema, type ApprovalDecision } from "@vigil/contracts";
import type pg from "pg";
import type { DecisionRequest, IncidentDetail } from "../api-types";

export const DECISIONS_TOPIC = "vigil.decisions.v1";
export const DECISION_CE_TYPE = "dev.vigil.approval-decision.v1";

export type DecisionResult =
  | { ok: true; eventId: string; decision: ApprovalDecision }
  | { ok: false; status: 404 | 409; error: string };

/**
 * A human approval or rejection. Checks the incident is waiting for exactly this proposal, then
 * writes the audit row and the ApprovalDecision outbox row in one transaction; the outbox
 * publisher sends it to Kafka. The orchestrator dedupes on the CloudEvents id and keeps the first
 * decision per proposal, so a double click can never approve twice.
 */
export async function recordDecision(
  db: pg.Pool,
  incident: IncidentDetail | null,
  req: DecisionRequest,
  now: () => Date = () => new Date(),
): Promise<DecisionResult> {
  if (!incident) {
    return { ok: false, status: 404, error: "unknown incident" };
  }
  if (!incident.proposal || incident.proposal.proposalId !== req.proposalId) {
    return {
      ok: false,
      status: 409,
      error: "this proposal is not the incident's current proposal",
    };
  }
  if (incident.incident.state !== "AwaitingApproval" || incident.decision) {
    return {
      ok: false,
      status: 409,
      error: `incident is ${incident.incident.state}; it is not waiting for a decision`,
    };
  }

  const decision = ApprovalDecisionSchema.parse({
    proposalId: req.proposalId,
    decision: req.decision,
    by: req.by,
    reason: req.reason,
    at: now().toISOString(),
  });
  const eventId = randomUUID();
  const client = await db.connect();
  try {
    await client.query("BEGIN");
    await client.query(
      `INSERT INTO console_outbox (event_id, topic, message_key, ce_type, payload) VALUES ($1, $2, $3, $4, $5)`,
      [
        eventId,
        DECISIONS_TOPIC,
        incident.incident.incidentId,
        DECISION_CE_TYPE,
        JSON.stringify(decision),
      ],
    );
    await client.query(
      `INSERT INTO audit_log (actor, incident_id, proposal_id, event, detail) VALUES ($1, $2, $3, $4, $5::jsonb)`,
      [
        decision.by,
        incident.incident.incidentId,
        decision.proposalId,
        `console.${decision.decision}`,
        JSON.stringify({ ceId: eventId, reason: decision.reason }),
      ],
    );
    await client.query("COMMIT");
  } catch (err) {
    await client.query("ROLLBACK");
    throw err;
  } finally {
    client.release();
  }
  return { ok: true, eventId, decision };
}
