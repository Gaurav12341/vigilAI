-- Phase 4: proposals, approval decisions, executor runs and the audit log.

-- One proposal per incident (RCA proposes one action). payload is the validated
-- RemediationProposal JSON exactly as published on vigil.proposals.v1.
CREATE TABLE proposals (
    proposal_id  text PRIMARY KEY,
    incident_id  text NOT NULL UNIQUE REFERENCES incidents (incident_id),
    action       text NOT NULL,
    risk         text NOT NULL,
    payload      text NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now()
);

-- The decision that counts: the first one recorded for a proposal. Later or conflicting
-- decisions are ignored (and audited). ce_id is the CloudEvents id it arrived with.
CREATE TABLE approval_decisions (
    proposal_id  text PRIMARY KEY REFERENCES proposals (proposal_id),
    decision     text NOT NULL CHECK (decision IN ('approved', 'rejected')),
    decided_by   text NOT NULL,
    reason       text NOT NULL,
    decided_at   timestamptz NOT NULL,
    ce_id        text NOT NULL,
    received_at  timestamptz NOT NULL DEFAULT now()
);

-- Deterministic executor progress, one row per proposal. phase moves forward only:
-- started → dry_run_ok → applying → applied → verified | rolled_back | failed.
-- snapshot is the live state read before the change (rollback target, "was it applied?").
CREATE TABLE action_runs (
    proposal_id  text PRIMARY KEY REFERENCES proposals (proposal_id),
    incident_id  text NOT NULL REFERENCES incidents (incident_id),
    action       text NOT NULL,
    phase        text NOT NULL,
    snapshot     jsonb,
    applied_at   timestamptz,
    result       text,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now()
);

-- Append-only audit trail: who decided what, and every executor step. The console (Phase 4b)
-- appends its own rows (actor = user) when a human approves or rejects.
CREATE TABLE audit_log (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    at           timestamptz NOT NULL DEFAULT now(),
    actor        text NOT NULL,
    incident_id  text,
    proposal_id  text,
    event        text NOT NULL,
    detail       jsonb NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX audit_log_incident ON audit_log (incident_id, id);
