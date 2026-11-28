-- Orchestrator schema v1 (Phase 3). Postgres is the system of record; Kafka events are
-- written through the outbox in the same transaction as the state they describe.

-- Every accepted alert occurrence. signal_id is deterministic (fingerprint + startsAt), so an
-- Alertmanager retry of the same notification is a no-op.
CREATE TABLE signals (
    signal_id    text PRIMARY KEY,
    fingerprint  text NOT NULL,
    source       text NOT NULL,
    kind         text NOT NULL,
    labels       jsonb NOT NULL,
    annotations  jsonb NOT NULL,
    first_seen   timestamptz NOT NULL,
    received_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX signals_fingerprint_received ON signals (fingerprint, received_at DESC);

CREATE TABLE incidents (
    incident_id        text PRIMARY KEY,
    fingerprint        text NOT NULL,
    skill              text NOT NULL,
    state              text NOT NULL,
    signal_id          text NOT NULL REFERENCES signals (signal_id),
    signal_count       integer NOT NULL DEFAULT 1,
    -- W3C traceparent of the span that opened the incident; every later span (also after a
    -- restart) is parented to it so one incident = one trace.
    traceparent        text,
    diagnosis          jsonb,
    escalation_reason  text,
    steps_used         integer NOT NULL DEFAULT 0,
    llm_tokens_used    integer NOT NULL DEFAULT 0,
    deadline_at        timestamptz NOT NULL,
    created_at         timestamptz NOT NULL DEFAULT now(),
    updated_at         timestamptz NOT NULL DEFAULT now()
);
-- At most one open incident per fingerprint: repeats attach to it (signal_count).
CREATE UNIQUE INDEX incidents_one_open_per_fingerprint ON incidents (fingerprint)
    WHERE state NOT IN ('Resolved', 'Rejected', 'Failed', 'Escalated');
CREATE INDEX incidents_state ON incidents (state);

CREATE TABLE incident_transitions (
    incident_id  text NOT NULL REFERENCES incidents (incident_id),
    seq          integer NOT NULL,
    from_state   text,
    to_state     text NOT NULL,
    reason       text,
    at           timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (incident_id, seq)
);

-- Agent steps. (incident_id, step_id) is the idempotency key: re-reading an agent task after a
-- restart inserts nothing twice, and the outbox row is written only when the step is new.
CREATE TABLE incident_steps (
    incident_id  text NOT NULL REFERENCES incidents (incident_id),
    step_id      text NOT NULL,
    seq          bigint GENERATED ALWAYS AS IDENTITY,
    agent        text NOT NULL,
    kind         text NOT NULL,
    summary      text NOT NULL,
    trace_id     text NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (incident_id, step_id)
);

-- One A2A task per workflow step. context_id = incidentId:stepId is sent to the agent, so a
-- task whose id was never saved (crash right after sending) can be found again with
-- tasks/list?contextId=... instead of being sent twice.
CREATE TABLE agent_tasks (
    incident_id  text NOT NULL REFERENCES incidents (incident_id),
    step_id      text NOT NULL,
    agent        text NOT NULL,
    context_id   text NOT NULL UNIQUE,
    task_id      text,
    state        text NOT NULL,
    attach_count integer NOT NULL DEFAULT 0,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (incident_id, step_id)
);

-- Microsoft Agent Framework workflow checkpoints (JsonCheckpointStore). session_id = incident_id.
-- data is text, not jsonb: jsonb reorders object keys, and System.Text.Json polymorphic
-- deserialization requires the "$type" metadata key to come first.
CREATE TABLE workflow_checkpoints (
    session_id            text NOT NULL,
    checkpoint_id         text NOT NULL,
    parent_checkpoint_id  text,
    seq                   bigint GENERATED ALWAYS AS IDENTITY,
    data                  text NOT NULL,
    created_at            timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (session_id, checkpoint_id)
);
CREATE INDEX workflow_checkpoints_latest ON workflow_checkpoints (session_id, seq DESC);

-- Transactional outbox → Kafka (CloudEvents binary mode). payload is kept as text so the
-- published bytes are exactly what was validated.
CREATE TABLE outbox (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id      text NOT NULL UNIQUE,
    topic         text NOT NULL,
    message_key   text NOT NULL,
    ce_type       text NOT NULL,
    ce_subject    text,
    payload       text NOT NULL,
    traceparent   text,
    created_at    timestamptz NOT NULL DEFAULT now(),
    published_at  timestamptz
);
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

-- Idempotent consumers: CloudEvents ids already handled, per consumer.
CREATE TABLE processed_events (
    consumer      text NOT NULL,
    event_id      text NOT NULL,
    processed_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, event_id)
);
