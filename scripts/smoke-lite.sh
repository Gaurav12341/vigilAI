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
expected=$(ls contracts/schemas/*.schema.json | wc -l)
check "apicurio has $count/$expected schemas" test "$count" -eq "$expected"
check "litellm liveliness"  curl -fsS http://localhost:4000/health/liveliness
check "litellm models"      curl -fsS -H "Authorization: Bearer $LITELLM_MASTER_KEY" http://localhost:4000/v1/models
check "grafana"             curl -fsS http://localhost:3000/api/health
check "otlp http receiver"  bash -c "curl -sS -o /dev/null -w '%{http_code}' -X POST -H 'Content-Type: application/json' -d '{}' http://localhost:4318/v1/traces | grep -q 200"
# Loki rejects pushes ("Ingester is shutting down", HTTP 503) once its disk is >90% full, while
# still reporting ready. Write a line and read it back so a silent log outage fails the smoke.
loki_probe() {
  local now line
  now="$(date +%s)"
  line="vigil-smoke-$now-$RANDOM"
  curl -fsS -X POST -H 'Content-Type: application/json' http://localhost:3100/otlp/v1/logs \
    -d "{\"resourceLogs\":[{\"resource\":{\"attributes\":[{\"key\":\"service.name\",\"value\":{\"stringValue\":\"vigil-smoke\"}}]},\"scopeLogs\":[{\"logRecords\":[{\"timeUnixNano\":\"${now}000000000\",\"body\":{\"stringValue\":\"$line\"}}]}]}]}" || return 1
  for _ in 1 2 3 4 5; do
    sleep 2
    curl -fsS -G http://localhost:3100/loki/api/v1/query_range \
      --data-urlencode 'query={service_name="vigil-smoke"}' --data-urlencode "start=$((now - 60))000000000" \
      | grep -q "$line" && return 0
  done
  return 1
}
check "loki ingests logs"   loki_probe
disk_pct="$(df --output=pcent /var/lib/docker 2>/dev/null | tail -1 | tr -dc '0-9')"
check "docker disk ${disk_pct:-?}% used (<90%)" test "${disk_pct:-0}" -lt 90
check "mcp-tools ready"     curl -fsS http://localhost:8003/health/ready
check "rca-agent ready"     curl -fsS http://localhost:8001/health/ready
check "rca-agent agent card" curl -fsS http://localhost:8001/.well-known/agent-card.json
check "dlq-agent ready"     curl -fsS http://localhost:8002/health/ready
check "dlq-agent agent card" curl -fsS http://localhost:8002/.well-known/agent-card.json
check "orchestrator ready"  curl -fsS http://localhost:8080/health/ready
check "console ready"       curl -fsS http://localhost:3001/health/ready
check "console lists incidents" curl -fsS http://localhost:3001/api/incidents

exit $fail
