#!/usr/bin/env bash
# Registers every contract schema in Apicurio Registry (v3 REST API), group "vigil".
# Idempotent: an artifact that exists with identical content is left alone
# (ifExists=FIND_OR_CREATE_VERSION). Usage: scripts/register-schemas.sh [registry-url]
set -euo pipefail
cd "$(dirname "$0")/.."

REGISTRY="${1:-${APICURIO_URL:-http://localhost:8081}}"
API="$REGISTRY/apis/registry/v3"
GROUP=vigil

echo "waiting for Apicurio at $REGISTRY ..."
for _ in $(seq 1 60); do
  if curl -fsS "$API/system/info" >/dev/null 2>&1; then break; fi
  sleep 2
done
curl -fsS "$API/system/info" >/dev/null

for file in contracts/schemas/*.schema.json; do
  artifact_id="$(basename "$file" .schema.json)"
  body="$(python3 - "$file" "$artifact_id" <<'EOF'
import json, sys
path, artifact_id = sys.argv[1], sys.argv[2]
content = open(path, encoding="utf-8").read()
print(json.dumps({
    "artifactId": artifact_id,
    "artifactType": "JSON",
    "firstVersion": {"content": {"content": content, "contentType": "application/json"}},
}))
EOF
)"
  status="$(curl -sS -o /dev/null -w '%{http_code}' -X POST \
    -H 'Content-Type: application/json' \
    "$API/groups/$GROUP/artifacts?ifExists=FIND_OR_CREATE_VERSION" \
    --data "$body")"
  if [[ "$status" != "200" ]]; then
    echo "failed to register $artifact_id (HTTP $status)" >&2
    exit 1
  fi
  echo "registered $GROUP/$artifact_id"
done
