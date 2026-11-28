#!/usr/bin/env bash
# Creates Vigil topics idempotently. Retention is documented in contracts/README.md.
set -euo pipefail
TOPICS_CMD=/opt/kafka/bin/kafka-topics.sh
SEVEN_DAYS_MS=604800000
THIRTY_DAYS_MS=2592000000

create() { # name partitions retention_ms
  "$TOPICS_CMD" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$1" --partitions "$2" --replication-factor 1 \
    --config retention.ms="$3" --config cleanup.policy=delete
}

create vigil.signals.v1      3 "$SEVEN_DAYS_MS"
create vigil.incidents.v1    3 "$THIRTY_DAYS_MS"
create vigil.agent-steps.v1  3 "$THIRTY_DAYS_MS"
create vigil.proposals.v1    3 "$THIRTY_DAYS_MS"
create vigil.decisions.v1    3 "$THIRTY_DAYS_MS"
create vigil.actions.v1      3 "$THIRTY_DAYS_MS"

# shopflow demo app
create shopflow.orders.v1    3 "$SEVEN_DAYS_MS"
create shopflow.orders.dlq   1 "$THIRTY_DAYS_MS"

"$TOPICS_CMD" --bootstrap-server "$BOOTSTRAP" --list
