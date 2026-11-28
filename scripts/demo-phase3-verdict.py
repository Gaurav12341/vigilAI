#!/usr/bin/env python3
"""Scores a demo-phase3 run from the files demo-phase3.sh collected; writes the raw result JSON.

Usage: demo-phase3-verdict.py <workdir> <out.json> <killed_at> <steps_before_kill>
Exit 0 only if every check passes. Numbers are copied from the live system, never adjusted.
"""

import json
import pathlib
import re
import sys

work = pathlib.Path(sys.argv[1])
out, killed_at, steps_before = sys.argv[2], sys.argv[3], int(sys.argv[4])
d = json.loads((work / "detail.json").read_text())
kafka = (work / "kafka.txt").read_text().strip().splitlines()
raw_trace = (work / "trace.json").read_text().strip()
trace = json.loads(raw_trace) if raw_trace.startswith("{") else {}

ce_ids = [m.group(1) for line in kafka if (m := re.search(r"ce_id:([^,\t]+)", line))]
steps = d["steps"]
diag = d.get("diagnosis") or {}
task = d.get("agentTask")
langs = {k: v["language"] for k, v in trace.items()}
checks = {
    "state_proposed": d["incident"]["state"] == "Proposed",
    "diagnosis_category_oom": diag.get("category") == "oom",
    "resumed_after_kill_reattached_same_task": task is not None and task["reattachCount"] >= 1,
    "no_duplicate_steps": len(steps) == len({s["stepId"] for s in steps}),
    "no_repeated_transitions": len(d["transitions"])
    == len({t["toState"] for t in d["transitions"]}),
    "kafka_one_distinct_event_per_step": len(set(ce_ids)) == len(steps),
    "trace_dotnet_python_node": langs.get("orchestrator") == "dotnet"
    and langs.get("rca-agent") == "python"
    and langs.get("mcp-tools") == "nodejs",
}
result = {
    "phase": 3,
    "incidentId": d["incident"]["incidentId"],
    "traceId": d["traceId"],
    "state": d["incident"]["state"],
    "escalationReason": d.get("escalationReason"),
    "diagnosis": diag,
    "killedAt": killed_at,
    "stepsBeforeKill": steps_before,
    "stepsTotal": len(steps),
    "kafkaAgentStepMessages": len(ce_ids),
    "kafkaDistinctCeIds": len(set(ce_ids)),
    "agentTask": task,
    "llmTokensUsed": d["incident"]["llmTokensUsed"],
    "transitions": [t["toState"] for t in d["transitions"]],
    "trace": {k: {"language": v["language"], "spans": v["spans"]} for k, v in trace.items()},
    "steps": [{"stepId": s["stepId"], "kind": s["kind"], "summary": s["summary"]} for s in steps],
    "checks": checks,
    "passed": all(checks.values()),
}
pathlib.Path(out).write_text(json.dumps(result, indent=2) + "\n")

SHOWN = (
    "state",
    "stepsBeforeKill",
    "stepsTotal",
    "kafkaAgentStepMessages",
    "kafkaDistinctCeIds",
    "llmTokensUsed",
)
for k in SHOWN:
    print(f"  {k:24} {result[k]}")
print(f"  {'trace':24} {result['trace']}")
print(
    f"  {'diagnosis':24} {diag.get('category')} {diag.get('confidence')} - "
    f"{(diag.get('rootCause') or d.get('escalationReason') or '')[:300]}"
)
for k, v in checks.items():
    print(("  PASS " if v else "  FAIL ") + k)
print("result written to", out)
sys.exit(0 if result["passed"] else 1)
