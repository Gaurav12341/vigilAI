import {
  ActionResultSchema,
  AgentStepAgentSchema,
  AgentStepKindSchema,
  DiagnosisSchema,
  DlqFixSchema,
  IncidentStateSchema,
  RemediationProposalSchema,
  SkillSchema,
} from "@vigil/contracts";
import { z } from "zod";

// Shapes of the orchestrator's read API (GET /incidents, GET /incidents/{id}). The Kafka/A2A
// payloads inside them reuse the generated contract schemas; the envelope is the orchestrator's
// own REST shape (not a §5 contract), validated here at the boundary.

export const IncidentSummarySchema = z.object({
  incidentId: z.string(),
  skill: SkillSchema,
  state: IncidentStateSchema,
  alert: z.string(),
  fingerprint: z.string(),
  signalCount: z.number(),
  stepsUsed: z.number(),
  llmTokensUsed: z.number(),
  createdAt: z.string(),
  updatedAt: z.string(),
});
export type IncidentSummary = z.infer<typeof IncidentSummarySchema>;

export const StepSchema = z.object({
  seq: z.number(),
  stepId: z.string(),
  agent: AgentStepAgentSchema,
  kind: AgentStepKindSchema,
  summary: z.string(),
  traceId: z.string(),
  createdAt: z.string(),
});
export type Step = z.infer<typeof StepSchema>;

export const TransitionSchema = z.object({
  seq: z.number(),
  fromState: z.string().nullable(),
  toState: IncidentStateSchema,
  reason: z.string().nullable(),
  at: z.string(),
});
export type Transition = z.infer<typeof TransitionSchema>;

export const AuditEntrySchema = z.object({
  id: z.number(),
  at: z.string(),
  actor: z.string(),
  proposalId: z.string().nullable(),
  event: z.string(),
  detail: z.unknown(),
});
export type AuditEntry = z.infer<typeof AuditEntrySchema>;

/** DLQ incidents: the claimed offsets, dlq-agent's fixes and the replay ledger counts. */
export const DlqDetailSchema = z.object({
  topic: z.string(),
  ranges: z.string(),
  messages: z.number(),
  fixes: z.array(DlqFixSchema),
  ledger: z
    .array(z.object({ disposition: z.string(), status: z.string(), count: z.number() }))
    .nullable(),
});
export type DlqDetail = z.infer<typeof DlqDetailSchema>;

export const IncidentDetailSchema = z.object({
  incident: IncidentSummarySchema,
  alert: z.object({
    name: z.string(),
    labels: z.record(z.string(), z.string()),
    annotations: z.record(z.string(), z.string()),
    firstSeen: z.string(),
  }),
  traceId: z.string().nullable(),
  diagnosis: DiagnosisSchema.nullable(),
  escalationReason: z.string().nullable(),
  proposal: RemediationProposalSchema.nullable(),
  dlq: DlqDetailSchema.nullable().optional(),
  decision: z
    .object({
      decision: z.enum(["approved", "rejected"]),
      by: z.string(),
      reason: z.string(),
      at: z.string(),
    })
    .nullable(),
  action: z
    .object({
      phase: z.string(),
      appliedAt: z.string().nullable(),
      result: ActionResultSchema.nullable(),
    })
    .nullable(),
  transitions: z.array(TransitionSchema),
  steps: z.array(StepSchema),
  audit: z.array(AuditEntrySchema),
});
export type IncidentDetail = z.infer<typeof IncidentDetailSchema>;

/** Body of POST /api/incidents/{id}/decision. */
export const DecisionRequestSchema = z.strictObject({
  proposalId: z.string().min(1).max(200),
  decision: z.enum(["approved", "rejected"]),
  by: z
    .string()
    .trim()
    .min(1)
    .max(100)
    .regex(/^[\w.@:-]+$/, "letters, digits and . _ @ : - only")
    .refine((v) => !v.startsWith("policy:"), "policy:* is reserved for automatic approvals"),
  reason: z.string().trim().max(500),
});
export type DecisionRequest = z.infer<typeof DecisionRequestSchema>;

/** One server-sent event: a Kafka event relevant to the UI. */
export const StreamEventSchema = z.object({
  topic: z.enum(["incidents", "agent-steps", "proposals", "decisions", "actions"]),
  incidentId: z.string(),
  payload: z.unknown(),
});
export type StreamEvent = z.infer<typeof StreamEventSchema>;

export const TERMINAL_STATES = new Set(["Resolved", "Rejected", "Failed", "Escalated"]);
