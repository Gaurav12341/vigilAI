#!/usr/bin/env bash
# Phase 3 acceptance (CLAUDE.md §12) on the live lite stack:
#   1. shopflow memory_leak + traffic → ShopflowMemoryHigh → Alertmanager → orchestrator webhook
#   2. incident → rca-agent (A2A) investigates with mcp-tools (MCP) → correct Diagnosis (category oom)
#   3. the orchestrator container is SIGKILLed mid-investigation and started again → it resumes
#      from its Postgres checkpoint, re-attaches to the same A2A task, records no step twice
#   4. one Tempo trace contains orchestrator (.NET) → rca-agent (Python) → mcp-tools (Node) spans
# Needs a working LLM key in .env (GROQ_API_KEY and/or GEMINI_API_KEY / OPENROUTER_API_KEY).
# Writes the raw result to docs/acceptance/phase3-<timestamp>.json, pass or fail.
set -euo pipefail
cd "$(dirname "$0")/.."

ORCH=http://127.0.0.1:8080
SHOPFLOW=http://127.0.0.1:8090
LITELLM=http://127.0.0.1:4000
COMPOSE=(docker compose -f deploy/compose/compose.yaml --env-file .env)
ADMIN_TOKEN=$(grep -E '^SHOPFLOW_ADMIN_TOKEN=' .env | cut -d= -f2- || true)
MASTER_KEY=$(grep -E '^LITELLM_MASTER_KEY=' .env | cut -d= -f2-)
TS=$(date -u +%Y%m%dT%H%M%SZ)
OUT=docs/acceptance/phase3-$TS.json
mkdir -p docs/acceptance
TRAFFIC_PID=""

log() { printf '\033[36m[%s]\033[0m %s\n' "$(date +%T)" "$*"; }
die() { printf '\033[31mFAIL:\033[0m %s\n' "$*" >&2; exit 1; }
json() { python3 -c "import sys,json; d=json.load(sys.stdin); print($1)"; }
# Orchestrator API with retries: it is killed and restarted mid-run on purpose.
api() { curl -fsS --retry 10 --retry-all-errors --retry-delay 2 --max-time 10 "$ORCH$1"; }

cleanup() {
  [[ -n "$TRAFFIC_PID" ]] && kill "$TRAFFIC_PID" 2>/dev/null || true
  docker rm -f vigil-demo3-k6 >/dev/null 2>&1 || true
  curl -fsS -X DELETE -H "X-Admin-Token: $ADMIN_TOKEN" "$SHOPFLOW/admin/faults" >/dev/null 2>&1 || true
  "${COMPOSE[@]}" up -d orchestrator >/dev/null 2>&1 || true
}
trap cleanup EXIT

# ------------------------------------------------------------------ preconditions
log "checking the stack"
curl -fsS "$ORCH/health/ready" >/dev/null || die "orchestrator not ready (make up)"
curl -fsS http://127.0.0.1:8001/health/ready >/dev/null || die "rca-agent not ready (make up)"
curl -fsS http://127.0.0.1:8003/health/ready >/dev/null || die "mcp-tools not ready (make up)"
status=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$LITELLM/v1/chat/completions" \
  -H "Authorization: Bearer $MASTER_KEY" -H 'Content-Type: application/json' \
  -d '{"model":"vigil-default","messages":[{"role":"user","content":"Reply with the word ok."}],"max_tokens":5}')
[[ "$status" == 200 ]] || die "LiteLLM cannot complete a chat call (HTTP $status). Put GROQ_API_KEY (or GEMINI_API_KEY / OPENROUTER_API_KEY) in .env and run: docker compose -f deploy/compose/compose.yaml --env-file .env up -d litellm"

curl -fsS -X DELETE -H "X-Admin-Token: $ADMIN_TOKEN" "$SHOPFLOW/admin/faults" >/dev/null

# One open incident per alert fingerprint: a Proposed incident from an earlier run would absorb
# the new alert. Hand it off (Proposed → Escalated); refuse to start if one is still in flight.
while read -r id state; do
  [[ -z "$id" ]] && continue
  if [[ "$state" == "Proposed" ]]; then
    log "escalating leftover incident $id from an earlier run"
    curl -fsS -X POST -H 'Content-Type: application/json' -d '{"reason":"superseded by a new demo-phase3 run"}' \
      "$ORCH/incidents/$id/escalate" >/dev/null
  else
    die "incident $id is still $state; wait for it to finish (make incidents) and re-run"
  fi
done < <(api "/incidents?limit=100" | python3 -c "
import sys, json
for i in json.load(sys.stdin):
    if i['alert'] == 'ShopflowMemoryHigh' and i['state'] in ('Detected', 'Triaging', 'Investigating', 'Proposed'):
        print(i['incidentId'], i['state'])")
START_EPOCH=$(date +%s)

# ------------------------------------------------------------------ inject the fault
log "enabling shopflow memory_leak and driving traffic (k6, 10 VUs)"
curl -fsS -X PUT -H 'Content-Type: application/json' -H "X-Admin-Token: $ADMIN_TOKEN" \
  -d '{"enabled": true}' "$SHOPFLOW/admin/faults/memory_leak" >/dev/null
docker run --rm -i --name vigil-demo3-k6 --network vigil_default -e DURATION=12m -e VUS=10 \
  grafana/k6:2.4.0 run --quiet - < deploy/k6/shopflow-traffic.js >/dev/null 2>&1 &
TRAFFIC_PID=$!

log "waiting for ShopflowMemoryHigh → incident (≤ 6 min)"
INCIDENT=""
for _ in $(seq 1 180); do
  INCIDENT=$(api "/incidents?limit=20" | python3 -c "
import sys, json, datetime
for i in json.load(sys.stdin):
    t = datetime.datetime.fromisoformat(i['createdAt'].replace('Z', '+00:00')).timestamp()
    if i['alert'] == 'ShopflowMemoryHigh' and t >= $START_EPOCH:
        print(i['incidentId']); break")
  [[ -n "$INCIDENT" ]] && break
  sleep 2
done
[[ -n "$INCIDENT" ]] || die "no ShopflowMemoryHigh incident within 6 minutes"
log "incident $INCIDENT opened"

# ------------------------------------------------------------------ kill mid-investigation
log "waiting for rca-agent steps, then SIGKILL the orchestrator"
for _ in $(seq 1 150); do
  n=$(api "/incidents/$INCIDENT" | json "sum(1 for s in d['steps'] if s['stepId'].startswith('rca-agent:'))")
  state=$(api "/incidents/$INCIDENT" | json "d['incident']['state']")
  [[ "$state" != "Investigating" && "$state" != "Detected" && "$state" != "Triaging" ]] && die "investigation finished ($state) before the kill; nothing to resume"
  (( n >= 3 )) && break
  sleep 0.5
done
STEPS_BEFORE_KILL=$(api "/incidents/$INCIDENT" | json "len(d['steps'])")
docker kill vigil-orchestrator-1 >/dev/null
KILLED_AT=$(date -u +%FT%TZ)
log "orchestrator killed at $KILLED_AT with $STEPS_BEFORE_KILL steps recorded; restarting in 10 s"
sleep 10
"${COMPOSE[@]}" up -d --wait orchestrator >/dev/null
log "orchestrator back up"

# ------------------------------------------------------------------ wait for the outcome
for _ in $(seq 1 300); do
  state=$(api "/incidents/$INCIDENT" | json "d['incident']['state']")
  [[ "$state" == "Investigating" ]] || break
  sleep 2
done
DETAIL=$(api "/incidents/$INCIDENT")
TRACE_ID=$(echo "$DETAIL" | json "d['traceId']")

# ------------------------------------------------------------------ duplicates on Kafka
log "reading vigil.agent-steps.v1 for this incident"
KAFKA_STEPS=$(docker exec vigil-kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic vigil.agent-steps.v1 --from-beginning --timeout-ms 10000 \
  --property print.key=true --property print.headers=true 2>/dev/null | grep -F "$INCIDENT" || true)

log "waiting for the trace in Tempo"
TRACE_SUMMARY=""
for _ in $(seq 1 30); do
  TRACE_SUMMARY=$(timeout 30 scripts/trace-summary.py "$TRACE_ID" 2>/dev/null | tail -1 || true)
  [[ "$TRACE_SUMMARY" == *rca-agent* && "$TRACE_SUMMARY" == *mcp-tools* ]] && break
  sleep 5
done

# ------------------------------------------------------------------ verdict
WORK=$(mktemp -d)
echo "$DETAIL" > "$WORK/detail.json"
echo "$KAFKA_STEPS" > "$WORK/kafka.txt"
echo "${TRACE_SUMMARY:-}" > "$WORK/trace.json"
python3 scripts/demo-phase3-verdict.py "$WORK" "$OUT" "$KILLED_AT" "$STEPS_BEFORE_KILL"
