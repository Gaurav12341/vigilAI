-- Phase 5: DLQ skill. The watcher's claims, the agent's fixes and the replay ledger.

-- Per DLQ partition: offsets below claimed_through belong to an incident (or were there before
-- the watcher first looked). New messages past it open a DLQ incident, which claims them.
CREATE TABLE dlq_watch (
    topic            text NOT NULL,
    partition        integer NOT NULL,
    claimed_through  bigint NOT NULL,
    updated_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (topic, partition)
);

-- The offset ranges an incident covers, [from_offset, to_offset) per partition. Written in the
-- same transaction as the signal and the dlq_watch advance, so nothing is claimed twice.
CREATE TABLE dlq_claims (
    signal_id    text NOT NULL REFERENCES signals (signal_id),
    topic        text NOT NULL,
    partition    integer NOT NULL,
    from_offset  bigint NOT NULL,
    to_offset    bigint NOT NULL,
    PRIMARY KEY (signal_id, partition)
);

-- dlq-agent's DlqFix results (validated against the contract), one row per failure cluster.
CREATE TABLE dlq_fixes (
    incident_id  text NOT NULL REFERENCES incidents (incident_id),
    fix_id       text NOT NULL,
    payload      text NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (incident_id, fix_id)
);

-- The replay ledger: one row per dead-lettered message, keyed by its DLQ coordinate, so a
-- message is replayed at most once, ever, across incidents and restarts (CLAUDE.md §7.1).
-- status: planned → producing → produced | quarantined | left (not replayed: needs a human,
-- unmatched, or the fix failed for it). A 'producing' row was handed to Kafka but its delivery
-- was not recorded (crash): target_watermarks lets the executor search the target topic for
-- the row's replay_id before deciding to send again.
CREATE TABLE replay_ledger (
    dlq_topic          text NOT NULL,
    partition          integer NOT NULL,
    "offset"           bigint NOT NULL,
    replay_id          text NOT NULL UNIQUE,
    incident_id        text NOT NULL REFERENCES incidents (incident_id),
    proposal_id        text NOT NULL REFERENCES proposals (proposal_id),
    fix_id             text,
    disposition        text NOT NULL,
    status             text NOT NULL,
    message_key        text,
    headers            jsonb NOT NULL DEFAULT '{}'::jsonb,
    payload            text,
    error              text,
    target_topic       text NOT NULL,
    target_watermarks  jsonb,
    target_partition   integer,
    target_offset      bigint,
    created_at         timestamptz NOT NULL DEFAULT now(),
    updated_at         timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (dlq_topic, partition, "offset")
);
CREATE INDEX replay_ledger_proposal ON replay_ledger (proposal_id, status, partition, "offset");
