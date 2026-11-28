#!/usr/bin/env bash
# Publish an ApprovalDecision CloudEvent on vigil.decisions.v1, the same event the console's BFF
# sends (Phase 4b). Usage: scripts/decide.sh <incidentId> approved|rejected [by] [reason]
set -euo pipefail
cd "$(dirname "$0")/.."

INCIDENT=${1:?incident id}
DECISION=${2:?approved or rejected}
BY=${3:-cli:$(whoami)}
REASON=${4:-decided from the CLI}
[[ "$DECISION" == approved || "$DECISION" == rejected ]] || { echo "decision must be approved or rejected" >&2; exit 2; }

PROPOSAL=$(curl -fsS "http://127.0.0.1:8080/incidents/$INCIDENT" | python3 -c "
import sys, json
p = json.load(sys.stdin).get('proposal')
print(p['proposalId'] if p else '')")
[[ -n "$PROPOSAL" ]] || { echo "incident $INCIDENT has no proposal" >&2; exit 1; }

PAYLOAD=$(python3 -c "
import json, sys, datetime
print(json.dumps({'proposalId': sys.argv[1], 'decision': sys.argv[2], 'by': sys.argv[3], 'reason': sys.argv[4],
                  'at': datetime.datetime.now(datetime.timezone.utc).isoformat().replace('+00:00', 'Z')}))" \
  "$PROPOSAL" "$DECISION" "$BY" "$REASON")
[[ "$PAYLOAD" != *'!'* && "$PAYLOAD" != *'|'* ]] || { echo "reason must not contain ! or |" >&2; exit 2; }
CE_ID=$(python3 -c 'import uuid; print(uuid.uuid4())')
HEADERS="ce_specversion:1.0,ce_id:$CE_ID,ce_source:/vigil/cli,ce_type:dev.vigil.approval-decision.v1,content-type:application/json"

printf '%s!%s|%s\n' "$HEADERS" "$PROPOSAL" "$PAYLOAD" | docker exec -i vigil-kafka-1 /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic vigil.decisions.v1 \
  --property parse.headers=true --property headers.delimiter='!' --property headers.separator=, --property headers.key.separator=: \
  --property parse.key=true --property key.separator='|' >/dev/null
echo "$DECISION $PROPOSAL by $BY (ce_id $CE_ID)"
