#!/usr/bin/env bash
# Phase 1 acceptance demo: a bug flag fires an alert and the slow request is visible in Tempo.
#   1. enable a shopflow fault (default slow_query)   2. drive traffic with k6
#   3. wait for the alert to be active in Alertmanager 4. find a matching slow trace in Tempo
# Usage: scripts/demo-phase1.sh [fault] [alertname]     (needs `make up` first)
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source .env; set +a

FAULT="${1:-slow_query}"
ALERT="${2:-ShopflowHighLatency}"
SHOPFLOW=http://localhost:8090
ALERTMANAGER=http://localhost:9093
TEMPO=http://localhost:3200
TIMEOUT_S="${TIMEOUT_S:-480}"
AUTH=(-H "X-Admin-Token: ${SHOPFLOW_ADMIN_TOKEN:-}")

cleanup() {
  curl -fsS -X DELETE "${AUTH[@]}" "$SHOPFLOW/admin/faults" >/dev/null || true
  [[ -n "${K6_PID:-}" ]] && kill "$K6_PID" 2>/dev/null || true
}
trap cleanup EXIT

echo "==> resetting faults, enabling '$FAULT'"
curl -fsS -X DELETE "${AUTH[@]}" "$SHOPFLOW/admin/faults" >/dev/null
curl -fsS -X PUT "${AUTH[@]}" -H 'Content-Type: application/json' -d '{"enabled": true}' "$SHOPFLOW/admin/faults/$FAULT" >/dev/null
START_NS="$(date +%s)000000000"

echo "==> starting traffic (k6, background)"
docker run --rm -i --network vigil_default -e DURATION="$((TIMEOUT_S + 60))s" -e VUS=8 \
  grafana/k6:2.4.0 run --quiet - < deploy/k6/shopflow-traffic.js >/dev/null 2>&1 &
K6_PID=$!

echo "==> waiting up to ${TIMEOUT_S}s for alert '$ALERT' in Alertmanager"
deadline=$((SECONDS + TIMEOUT_S))
until curl -fsS "$ALERTMANAGER/api/v2/alerts?active=true&filter=alertname%3D%22$ALERT%22" \
      | python3 -c 'import sys,json; sys.exit(0 if json.load(sys.stdin) else 1)'; do
  (( SECONDS < deadline )) || { echo "FAIL: alert $ALERT did not fire within ${TIMEOUT_S}s"; exit 1; }
  sleep 10
done
curl -fsS "$ALERTMANAGER/api/v2/alerts?active=true&filter=alertname%3D%22$ALERT%22" | python3 -c '
import sys, json
for a in json.load(sys.stdin):
    print("FIRING ", a["labels"]["alertname"], "-", a["annotations"]["summary"], "(since", a["startsAt"] + ")")'

if [[ "$ALERT" != "ShopflowHighLatency" ]]; then
  echo "==> PASS: fault '$FAULT' fired '$ALERT' (Tempo check applies to latency alerts only)"
  exit 0
fi

echo "==> searching Tempo for slow shopflow traces since the fault was enabled"
python3 - "$TEMPO" "$START_NS" <<'EOF'
import json, sys, time, urllib.parse, urllib.request
tempo, start_ns = sys.argv[1], int(sys.argv[2])
q = '{ resource.service.name = "shopflow" && kind = server && duration > 500ms }'
url = f"{tempo}/api/search?" + urllib.parse.urlencode(
    {"q": q, "limit": 5, "start": start_ns // 10**9, "end": int(time.time()) + 60})
traces = json.load(urllib.request.urlopen(url)).get("traces", [])
if not traces:
    sys.exit("FAIL: no slow traces found in Tempo")
t = traces[0]
t["traceID"] = t["traceID"].zfill(32)  # Tempo search drops leading zeros
print(f"TRACE   {t['traceID']}  {t.get('rootTraceName')}  {t.get('durationMs')} ms")
detail = json.load(urllib.request.urlopen(f"{tempo}/api/v2/traces/{t['traceID']}"))
spans = []
for rs in detail["trace"]["resourceSpans"]:
    for ss in rs["scopeSpans"]:
        for sp in ss["spans"]:
            ms = (int(sp["endTimeUnixNano"]) - int(sp["startTimeUnixNano"])) / 1e6
            stmt = next((a["value"].get("stringValue", "") for a in sp.get("attributes", [])
                         if a["key"] in ("db.query.text", "db.statement")), "")
            spans.append((ms, sp["name"], stmt))
for ms, name, stmt in sorted(spans, reverse=True)[:5]:
    print(f"  {ms:8.1f} ms  {name}  {stmt[:90]}")
print(f"Grafana: http://localhost:3000/explore (Tempo, trace id {t['traceID']})")
EOF
echo "==> PASS: fault '$FAULT' fired '$ALERT' and the slow request is in Tempo"
