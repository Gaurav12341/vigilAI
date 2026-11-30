#!/usr/bin/env bash
# Phase 4 acceptance (CLAUDE.md §12) on the live lite stack:
#   1. shopflow memory_leak + traffic → ShopflowMemoryHigh → incident → rca-agent Diagnosis
#   2. orchestrator builds a RemediationProposal and waits for approval (AwaitingApproval)
#   3. the orchestrator is SIGKILLed while the approval is pending and started again
#   4. a human approves in the console (Playwright clicks Approve, or you do with MANUAL=1; the BFF publishes the
#      ApprovalDecision on vigil.decisions.v1 through its outbox)
#   5. the deterministic executor dry-runs, applies through the Docker socket proxy, verifies with
#      the proposal's PromQL check, and rolls back if verification fails → Resolved | Failed
# Uses the real LLM for one investigation (asks first; YES=1 skips the prompt).
# Writes the raw result to docs/acceptance/phase4-<timestamp>.json, pass or fail.
set -euo pipefail
cd "$(dirname "$0")/.."

ORCH=http://127.0.0.1:8080
SHOPFLOW=http://127.0.0.1:8090
LITELLM=http://127.0.0.1:4000
COMPOSE=(docker compose -f deploy/compose/compose.yaml --env-file .env)
ADMIN_TOKEN=$(grep -E '^SHOPFLOW_ADMIN_TOKEN=' .env | cut -d= -f2- || true)
MASTER_KEY=$(grep -E '^LITELLM_MASTER_KEY=' .env | cut -d= -f2-)
TS=$(date -u +%Y%m%dT%H%M%SZ)
OUT=docs/acceptance/phase4-$TS.json
DECISION=${DECISION:-approved}
mkdir -p docs/acceptance
TRAFFIC_PID=""

log() { printf '\033[36m[%s]\033[0m %s\n' "$(date +%T)" "$*"; }
die() { printf '\033[31mFAIL:\033[0m %s\n' "$*" >&2; exit 1; }
json() { python3 -c "import sys,json; d=json.load(sys.stdin); print($1)"; }
api() { curl -fsS --retry 10 --retry-all-errors --retry-delay 2 --max-time 10 "$ORCH$1"; }
state_of() { api "/incidents/$1" | json "d['incident']['state']"; }

cleanup() {
  [[ -n "$TRAFFIC_PID" ]] && kill "$TRAFFIC_PID" 2>/dev/null || true
  docker rm -f vigil-demo4-k6 >/dev/null 2>&1 || true
  curl -fsS -X DELETE -H "X-Admin-Token: $ADMIN_TOKEN" "$SHOPFLOW/admin/faults" >/dev/null 2>&1 || true
  "${COMPOSE[@]}" up -d orchestrator >/dev/null 2>&1 || true
}
trap cleanup EXIT

# ------------------------------------------------------------------ consent + preconditions
if [[ "${YES:-}" != 1 ]]; then
  echo "This run makes ONE real-LLM investigation through LiteLLM (Groq free tier first):"
  echo "roughly 20-45K tokens (Phase 3 measured ~42K before the token cuts). Approval: $DECISION."
  read -r -p "Continue? [y/N] " answer
  [[ "$answer" == y || "$answer" == Y ]] || { echo "aborted"; exit 1; }
fi

log "checking the stack"
curl -fsS "$ORCH/health/ready" >/dev/null || die "orchestrator not ready (make up)"
curl -fsS http://127.0.0.1:8001/health/ready >/dev/null || die "rca-agent not ready (make up)"
status=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$LITELLM/v1/chat/completions" \
  -H "Authorization: Bearer $MASTER_KEY" -H 'Content-Type: application/json' \
  -d '{"model":"vigil-default","messages":[{"role":"user","content":"Reply with the word ok."}],"max_tokens":5}')
[[ "$status" == 200 ]] || die "LiteLLM cannot complete a chat call (HTTP $status); check the API keys in .env"

curl -fsS -X DELETE -H "X-Admin-Token: $ADMIN_TOKEN" "$SHOPFLOW/admin/faults" >/dev/null

# An open incident with the same fingerprint would absorb the new alert: hand leftovers to a human.
while read -r id state; do
  [[ -z "$id" ]] && continue
  if [[ "$state" == "Proposed" || "$state" == "AwaitingApproval" ]]; then
    log "escalating leftover incident $id ($state) from an earlier run"
    curl -fsS -X POST -H 'Content-Type: application/json' -d '{"reason":"superseded by a new demo-phase4 run"}' \
      "$ORCH/incidents/$id/escalate" >/dev/null
  else
    die "incident $id is still $state; wait for it to finish (make incidents) and re-run"
  fi
done < <(api "/incidents?limit=100" | python3 -c "
import sys, json
for i in json.load(sys.stdin):
    if i['alert'] == 'ShopflowMemoryHigh' and i['state'] not in ('Resolved', 'Rejected', 'Failed', 'Escalated'):
        print(i['incidentId'], i['state'])")
START_EPOCH=$(date +%s)
STARTED_BEFORE=$(docker inspect -f '{{.State.StartedAt}}' vigil-shopflow-1)

# ------------------------------------------------------------------ fault → diagnosis → proposal
log "enabling shopflow memory_leak and driving traffic (k6, 10 VUs)"
curl -fsS -X PUT -H 'Content-Type: application/json' -H "X-Admin-Token: $ADMIN_TOKEN" \
  -d '{"enabled": true}' "$SHOPFLOW/admin/faults/memory_leak" >/dev/null
docker run --rm -i --name vigil-demo4-k6 --network vigil_default -e DURATION=20m -e VUS=10 \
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
log "incident $INCIDENT opened; waiting for the proposal (≤ 10 min)"

for _ in $(seq 1 300); do
  state=$(state_of "$INCIDENT")
  [[ "$state" == AwaitingApproval || "$state" == Escalated || "$state" == Failed ]] && break
  sleep 2
done
[[ "$state" == AwaitingApproval ]] || die "incident ended in $state before a proposal ($(api "/incidents/$INCIDENT" | json "d['escalationReason']"))"
log "proposal: $(api "/incidents/$INCIDENT" | json "d['proposal']['action'] + ' ' + str(d['proposal']['params']) + ' risk=' + d['proposal']['risk']")"

# ------------------------------------------------------------------ kill while approval is pending
docker kill vigil-orchestrator-1 >/dev/null
KILLED_AT=$(date -u +%FT%TZ)
log "orchestrator SIGKILLed at $KILLED_AT with the approval pending; restarting in 10 s"
sleep 10
"${COMPOSE[@]}" up -d --wait orchestrator >/dev/null
[[ "$(state_of "$INCIDENT")" == AwaitingApproval ]] || die "after the restart the incident is $(state_of "$INCIDENT"), not AwaitingApproval"
log "orchestrator back; incident still AwaitingApproval"

# ------------------------------------------------------------------ human decision → executor
curl -fsS http://127.0.0.1:3001/health/ready >/dev/null || die "console not ready (make up)"
if [[ "${MANUAL:-}" == 1 ]]; then
  log "MANUAL=1: open http://localhost:3001/incidents/$INCIDENT and click Approve or Reject (waiting ≤ 30 min)"
  for _ in $(seq 1 900); do
    DECISION=$(api "/incidents/$INCIDENT" | json "(d.get('decision') or {}).get('decision') or ''")
    [[ -n "$DECISION" ]] && break
    sleep 2
  done
  [[ -n "$DECISION" ]] || die "no decision within 30 minutes"
  log "decision received in the console: $DECISION"
else
  log "deciding in the console via Playwright: $DECISION"
  INCIDENT_ID="$INCIDENT" DECISION="$DECISION" npm run --silent e2e -w @vigil/console -- e2e/approve.spec.ts \
    || die "the console approval step failed (see test-results/ in services/console)"
fi
log "waiting for the executor (dry run, apply, verify window ~2.5 min)"
for _ in $(seq 1 240); do
  state=$(state_of "$INCIDENT")
  [[ "$state" == Resolved || "$state" == Failed || "$state" == Rejected || "$state" == Escalated ]] && break
  sleep 2
done
DETAIL=$(api "/incidents/$INCIDENT")
STARTED_AFTER=$(docker inspect -f '{{.State.StartedAt}}' vigil-shopflow-1)

log "reading vigil.actions.v1 / vigil.proposals.v1 for this incident"
KAFKA=$(for t in vigil.proposals.v1 vigil.decisions.v1 vigil.actions.v1; do
  docker exec vigil-kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
    --topic "$t" --from-beginning --timeout-ms 8000 --property print.headers=true 2>/dev/null | grep -F "$INCIDENT" | sed "s/^/$t\t/" || true
done)

# ------------------------------------------------------------------ verdict
WORK=$(mktemp -d)
echo "$DETAIL" > "$WORK/detail.json"
echo "$KAFKA" > "$WORK/kafka.txt"
python3 - "$OUT" "$KILLED_AT" "$STARTED_BEFORE" "$STARTED_AFTER" "$DECISION" "$WORK" "${MANUAL:-0}" <<'PY'
import json, sys
out, killed_at, before, after, decision, work, manual = sys.argv[1:8]
d = json.load(open(f"{work}/detail.json"))
kafka = [line for line in open(f"{work}/kafka.txt").read().splitlines() if line.strip()]
states = [t["toState"] for t in d["transitions"]]
action = d.get("action") or {}
result = action.get("result") or {}
checks = {
    "reached_awaiting_approval": "AwaitingApproval" in states,
    "no_repeated_transitions": len(states) == len(set(states)),
    "pending_approval_survived_kill": "AwaitingApproval" in states and states.index("AwaitingApproval") < len(states) - 1,
    "decision_recorded": (d.get("decision") or {}).get("decision") == decision,
    "decided_in_console": any(a["event"] == f"console.{decision}" and (manual == "1" or a["actor"] == "demo-operator") for a in d.get("audit") or []),
    "proposal_published_once": sum(1 for k in kafka if k.startswith("vigil.proposals.v1")) == 1,
}
final = d["incident"]["state"]
if decision == "approved":
    checks["executor_finished"] = final in ("Resolved", "Failed")
    checks["action_result_published_once"] = sum(1 for k in kafka if k.startswith("vigil.actions.v1")) == 1
    checks["outcome_consistent"] = (final == "Resolved") == (result.get("status") == "succeeded")
    # Nothing to roll back when the dry run refused the change (it was never applied).
    checks["rolled_back_if_failed"] = bool(final == "Resolved" or result.get("rolledBack") or result.get("status") == "dry_run_failed"
                                           or "not reversible" in result.get("verification", {}).get("detail", ""))
    checks["resolved"] = final == "Resolved"
    if d["proposal"]["action"] == "restart_deployment":
        checks["container_really_restarted"] = before != after
else:
    checks["rejected"] = final == "Rejected"
    checks["container_untouched"] = before == after
report = {
    "phase": 4, "incidentId": d["incident"]["incidentId"], "traceId": d.get("traceId"), "finalState": final,
    "killedAt": killed_at, "shopflowStartedAt": {"before": before, "after": after},
    "diagnosisCategory": (d.get("diagnosis") or {}).get("category"), "proposal": d.get("proposal"),
    "decision": d.get("decision"), "action": action, "transitions": d["transitions"],
    "llmTokensUsed": d["incident"]["llmTokensUsed"], "kafkaEvents": kafka, "audit": d.get("audit"),
    "checks": checks, "passed": all(checks.values()),
}
json.dump(report, open(out, "w"), indent=2)
for k, v in checks.items():
    print(("  ok    " if v else "  FAIL  ") + k)
print(f"final state {final}; tokens {d['incident']['llmTokensUsed']}; trace {d.get('traceId')}; wrote {out}")
sys.exit(0 if report["passed"] else 1)
PY
