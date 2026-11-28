#!/usr/bin/env bash
# Verifies the running lite stack: every component answers and topics/schemas exist.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source .env; set +a

fail=0
check() { # name command...
  if "${@:2}" >/dev/null 2>&1; then echo "ok    $1"; else echo "FAIL  $1"; fail=1; fi
}

COMPOSE=(docker compose -f deploy/compose/compose.yaml --env-file .env)

check "kafka broker"        "${COMPOSE[@]}" exec -T kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092
topics="$("${COMPOSE[@]}" exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list)"
for t in vigil.signals.v1 vigil.incidents.v1 vigil.agent-steps.v1 vigil.proposals.v1 vigil.decisions.v1 vigil.actions.v1; do
  check "topic $t" grep -qx "$t" <<<"$topics"
done
check "postgres vigil db"   "${COMPOSE[@]}" exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c 'select 1'
check "postgres litellm db" "${COMPOSE[@]}" exec -T postgres psql -U "$POSTGRES_USER" -d litellm -c 'select 1'
check "apicurio ready"      curl -fsS http://localhost:8081/apis/registry/v3/system/info
count="$(curl -fsS 'http://localhost:8081/apis/registry/v3/groups/vigil/artifacts?limit=100' | python3 -c 'import sys,json;print(json.load(sys.stdin)["count"])')"
check "apicurio has $count/10 schemas" test "$count" -eq 10
check "litellm liveliness"  curl -fsS http://localhost:4000/health/liveliness
check "litellm models"      curl -fsS -H "Authorization: Bearer $LITELLM_MASTER_KEY" http://localhost:4000/v1/models
check "grafana"             curl -fsS http://localhost:3000/api/health
check "otlp http receiver"  bash -c "curl -sS -o /dev/null -w '%{http_code}' -X POST -H 'Content-Type: application/json' -d '{}' http://localhost:4318/v1/traces | grep -q 200"

exit $fail
