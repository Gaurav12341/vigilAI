#!/usr/bin/env python3
"""Summarise one Tempo trace by service: span counts, SDK language, notable span names.

Usage: scripts/trace-summary.py <trace_id> [tempo_url]   (exit 1 if the trace is missing)
The last line is a JSON object {service: {language, spans, names}} for other scripts.
"""

import json
import sys
import urllib.error
import urllib.request
from typing import Any

trace_id = sys.argv[1]
tempo = sys.argv[2] if len(sys.argv) > 2 else "http://127.0.0.1:3200"
if not tempo.startswith(("http://", "https://")):
    sys.exit("tempo_url must be http(s)")
url = f"{tempo}/api/v2/traces/{trace_id}"
req = urllib.request.Request(url, headers={"Accept": "application/json"})  # noqa: S310 - scheme checked
try:
    with urllib.request.urlopen(req, timeout=20) as r:  # noqa: S310 - scheme checked
        data = json.load(r)
except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as e:
    print(f"trace {trace_id} not found: {e}", file=sys.stderr)
    sys.exit(1)

out: dict[str, dict[str, Any]] = {}
for rs in data.get("trace", data).get("resourceSpans", []):
    attrs = {a["key"]: a["value"].get("stringValue") for a in rs["resource"]["attributes"]}
    svc = out.setdefault(
        attrs.get("service.name", "?"),
        {"language": attrs.get("telemetry.sdk.language", "?"), "spans": 0, "names": set()},
    )
    for ss in rs.get("scopeSpans", []):
        for s in ss["spans"]:
            svc["spans"] += 1
            svc["names"].add(s["name"])

for name, s in out.items():
    examples = ", ".join(sorted(s["names"])[:6])
    print(f"{name:14} {s['language']:8} {s['spans']:4} spans  e.g. {examples}")
print(json.dumps({k: {**v, "names": sorted(v["names"])} for k, v in out.items()}))
