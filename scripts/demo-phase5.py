#!/usr/bin/env python3
"""Phase 5 acceptance (CLAUDE.md §12: "DLQ scenarios pass with 0 duplicates") on the lite stack.

For each scenario in evals/scenarios/dlq-*.yaml:
  1. shopflow faults produce real dead letters (orders placed through the API)
  2. the orchestrator's DLQ watcher claims the burst → dlq-agent triages it (REAL LLM via LiteLLM)
  3. the replay_dlq proposal is approved in the console (BFF, the same path as a human click)
  4. the deterministic executor replays through the ledger and verifies → Resolved | Failed,
     or the incident is escalated when no cluster is fixable
  5. this script reads Kafka back: duplicate replays (must be 0), replays dead-lettered again,
     and asks shopflow whether the seeded orders are now fulfilled
Alertmanager alerts for shopflow are silenced during the run, so no RCA investigation spends tokens.
Writes the raw results to docs/acceptance/phase5-<timestamp>.json, pass or fail.

Usage: uv run python scripts/demo-phase5.py [scenario-id ...]   (YES=1 skips the prompt)
"""

from __future__ import annotations

import json
import os
import random
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[1]
ORCH = "http://127.0.0.1:8080"
CONSOLE = "http://127.0.0.1:3001"
SHOPFLOW = "http://127.0.0.1:8090"
ALERTMANAGER = "http://127.0.0.1:9093"
KAFKA_CONTAINER = "vigil-kafka-1"
TERMINAL = {"Resolved", "Rejected", "Failed", "Escalated"}


def log(msg: str) -> None:
    print(f"\033[36m[{datetime.now():%H:%M:%S}]\033[0m {msg}", flush=True)


def env_value(key: str) -> str:
    for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
        if line.startswith(key + "="):
            return line.split("=", 1)[1]
    return ""


ADMIN_TOKEN = env_value("SHOPFLOW_ADMIN_TOKEN")


def http(method: str, url: str, body: Any = None, headers: dict[str, str] | None = None) -> Any:
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={"Content-Type": "application/json", **(headers or {})},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        raw = resp.read()
        return json.loads(raw) if raw else None


def admin(method: str, path: str, body: Any = None) -> Any:
    return http(method, SHOPFLOW + path, body, {"X-Admin-Token": ADMIN_TOKEN})


def place_orders(n: int) -> list[str]:
    ids = []
    for _ in range(n):
        order = http(
            "POST",
            SHOPFLOW + "/orders",
            {
                "customerId": random.randint(1, 50),
                "items": [
                    {
                        "sku": f"SKU-{random.randint(1, 400)}",
                        "quantity": random.randint(1, 3),
                        "unitPrice": 9.99,
                    }
                ],
            },
        )
        ids.append(order["id"])
    return ids


def order_status(order_id: str) -> str | None:
    try:
        return http("GET", f"{SHOPFLOW}/orders/{order_id}")["status"]
    except urllib.error.HTTPError:
        return None


def incidents() -> list[dict[str, Any]]:
    return http("GET", ORCH + "/incidents?limit=200")


def detail(incident_id: str) -> dict[str, Any]:
    return http("GET", f"{ORCH}/incidents/{incident_id}")


def read_topic_headers(topic: str) -> list[dict[str, str]]:
    """Every message's headers in a topic (kafka-console-consumer inside the broker container)."""
    out = subprocess.run(
        [
            "docker",
            "exec",
            KAFKA_CONTAINER,
            "/opt/kafka/bin/kafka-console-consumer.sh",
            "--bootstrap-server",
            "localhost:9092",
            "--topic",
            topic,
            "--from-beginning",
            "--timeout-ms",
            "15000",
            "--property",
            "print.headers=true",
            "--property",
            "print.value=false",
            "--property",
            "headers.separator=|",
        ],
        capture_output=True,
        text=True,
        check=False,
    ).stdout
    rows = []
    for line in out.splitlines():
        if line in ("NO_HEADERS", "") or line.startswith("Processed a total"):
            rows.append({})
            continue
        headers = {}
        for part in line.split("|"):
            key, _, value = part.partition(":")
            headers[key] = value
        rows.append(headers)
    return rows


def consumer_lag() -> int:
    """Total lag of shopflow's fulfillment consumer (kafka-consumer-groups.sh in the broker)."""
    out = subprocess.run(
        [
            "docker",
            "exec",
            KAFKA_CONTAINER,
            "/opt/kafka/bin/kafka-consumer-groups.sh",
            "--bootstrap-server",
            "localhost:9092",
            "--describe",
            "--group",
            "shopflow-fulfillment",
        ],
        capture_output=True,
        text=True,
        check=False,
    ).stdout
    lag = 0
    for line in out.splitlines():
        cols = line.split()
        if len(cols) > 5 and cols[1] == "shopflow.orders.v1" and cols[5].isdigit():
            lag += int(cols[5])
    return lag


def wait_drained(what: str, timeout: float = 600) -> None:
    """Every placed order consumed (fulfilled or dead-lettered), twice in a row."""
    wait_for(
        lambda: consumer_lag() == 0 and (time.sleep(3) or consumer_lag() == 0),
        timeout,
        what,
        every=2,
    )


def clear_backlog() -> None:
    """Dead letters left over from an earlier run open an incident of their own once the DLQ is
    quiet: let it open, reject a replay of it (nobody seeded it on purpose), and wait for it to
    end, so the next scenario's incident covers only that scenario's messages."""
    settle = 45  # > watcher interval (10 s) + settle (20 s)
    while True:
        open_dlq = [i for i in incidents() if i["skill"] == "dlq" and i["state"] not in TERMINAL]
        if not open_dlq:
            known = {i["incidentId"] for i in incidents()}
            time.sleep(settle)
            open_dlq = [
                i for i in incidents() if i["skill"] == "dlq" and i["incidentId"] not in known
            ]
            if not open_dlq:
                return
        iid = open_dlq[0]["incidentId"]
        log(f"backlog: DLQ incident {iid} is not part of this run; waiting for it to end")

        def done_or_waiting(i: str = iid) -> str | None:
            st: str = detail(i)["incident"]["state"]
            return st if st in TERMINAL or st == "AwaitingApproval" else None

        if wait_for(done_or_waiting, 600, f"backlog incident {iid}") == "AwaitingApproval":
            d = detail(iid)
            http(
                "POST",
                f"{CONSOLE}/api/incidents/{iid}/decision",
                {
                    "proposalId": d["proposal"]["proposalId"],
                    "decision": "rejected",
                    "by": "demo-phase5",
                    "reason": "backlog from an earlier run, not part of the scenario",
                },
            )
            wait_for(lambda i=iid: detail(i)["incident"]["state"] in TERMINAL, 120, f"{iid} to end")


def silence_shopflow_alerts() -> str:
    now = datetime.now(UTC)
    body = {
        "matchers": [
            {"name": "alertname", "value": "Shopflow.*", "isRegex": True, "isEqual": True}
        ],
        "startsAt": now.isoformat(),
        "endsAt": (now + timedelta(hours=3)).isoformat(),
        "createdBy": "demo-phase5",
        "comment": "Phase 5 DLQ acceptance: no RCA investigations during the run",
    }
    return http("POST", ALERTMANAGER + "/api/v2/silences", body)["silenceID"]


def wait_for(predicate, timeout: float, what: str, every: float = 3.0):  # type: ignore[no-untyped-def]
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(every)
    raise TimeoutError(f"timed out after {timeout:.0f}s waiting for {what}")


def ledger_counts(d: dict[str, Any]) -> dict[str, int]:
    rows = (d.get("dlq") or {}).get("ledger") or []
    c: Counter[str] = Counter()
    for r in rows:
        c[r["status"]] += r["count"]
        c["disposition:" + r["disposition"]] += r["count"]
    return dict(c)


def models_from_steps(d: dict[str, Any]) -> list[str]:
    models = []
    for s in d["steps"]:
        if s["agent"] == "dlq-agent" and s["summary"].startswith("LLM ("):
            models.append(s["summary"][5:].split(",", 1)[0])
    return models


def run_scenario(sc: dict[str, Any]) -> dict[str, Any]:
    sid = sc["id"]
    started = time.monotonic()
    admin("DELETE", "/admin/faults")
    known = {i["incidentId"] for i in incidents()}
    open_dlq = [i for i in incidents() if i["skill"] == "dlq" and i["state"] not in TERMINAL]
    if open_dlq:
        raise RuntimeError(
            f"an open DLQ incident would hold the new messages back: {open_dlq[0]['incidentId']}"
        )

    seeded: list[str] = []
    for step in sc["seed"]:
        admin(
            "PUT",
            f"/admin/faults/{step['fault']}",
            {"enabled": True, "params": step.get("params", {})},
        )
        log(f"{sid}: {step['fault']} {step.get('params', {})}: placing {step['orders']} orders")
        seeded += place_orders(step["orders"])
    wait_drained(f"{sid}: the consumer to process the seeded orders")
    seeded_at = time.monotonic()

    def new_incident() -> dict[str, Any] | None:
        fresh = [i for i in incidents() if i["skill"] == "dlq" and i["incidentId"] not in known]
        return fresh[0] if fresh else None

    t = sc["timeouts"]
    inc = wait_for(new_incident, t["incident_seconds"], "the DLQ incident")
    iid = inc["incidentId"]
    log(f"{sid}: incident {iid} opened")
    state = wait_for(
        lambda: (s := detail(iid)["incident"]["state"]) in TERMINAL | {"AwaitingApproval"} and s,
        t["incident_seconds"],
        f"{iid} to await approval or end",
    )
    proposed_at = time.monotonic()
    if sc.get("recover_before_approval"):
        admin("DELETE", "/admin/faults")  # the producer / downstream is fixed before the replay
    if state == "AwaitingApproval":
        d = detail(iid)
        log(f"{sid}: proposal {d['proposal']['params']} → approving in the console")
        http(
            "POST",
            f"{CONSOLE}/api/incidents/{iid}/decision",
            {
                "proposalId": d["proposal"]["proposalId"],
                "decision": "approved",
                "by": "demo-phase5",
                "reason": "Phase 5 acceptance",
            },
        )
        state = wait_for(
            lambda: (s := detail(iid)["incident"]["state"]) in TERMINAL and s,
            t["resolve_seconds"],
            f"{iid} to finish",
        )
    admin("DELETE", "/admin/faults")
    wait_drained(f"{sid}: the replays to be consumed")
    d = detail(iid)
    result = (d.get("action") or {}).get("result")
    outcome_detail = result["verification"]["detail"] if result else d.get("escalationReason")
    log(f"{sid}: {state} ({outcome_detail})")

    replays = [
        h
        for h in read_topic_headers("shopflow.orders.v1")
        if h.get("x-vigil-replay-incident") == iid
    ]
    ids = Counter(h.get("x-vigil-replay-id") for h in replays)
    duplicates = sum(n - 1 for n in ids.values() if n > 1)
    redeadlettered = sum(
        1
        for h in read_topic_headers("shopflow.orders.dlq")
        if h.get("x-vigil-replay-incident") == iid
    )
    time.sleep(3)
    fulfilled = sum(1 for o in seeded if order_status(o) == "FULFILLED")
    ledger = ledger_counts(d)
    fixes = (d.get("dlq") or {}).get("fixes") or []
    clusters = [
        {
            "classification": f["classification"],
            "fix_type": f["fixType"],
            "sampled": f["messageCount"],
            "validated": f"{f['validation']['passed']}/{f['validation']['sampleSize']}",
        }
        for f in fixes
    ]
    exp = sc["expect"]
    observed = {
        "outcome": state,
        "replayed": ledger.get("produced", 0),
        "quarantined": ledger.get("quarantined", 0),
        "fulfilled_after_replay": fulfilled,
        "duplicate_replays": duplicates,
    }
    mismatches = [
        f"{k}: expected {exp[k]}, observed {v}" for k, v in observed.items() if exp[k] != v
    ]
    expected_pairs = sorted((c["classification"], c["fix_type"]) for c in exp["clusters"])
    observed_pairs = sorted((c["classification"], c["fix_type"]) for c in clusters)
    if expected_pairs != observed_pairs:
        mismatches.append(f"clusters: expected {expected_pairs}, observed {observed_pairs}")
    return {
        "scenario": sid,
        "incidentId": iid,
        "seededOrders": len(seeded),
        "dlqMessages": (d.get("dlq") or {}).get("messages"),
        "ranges": (d.get("dlq") or {}).get("ranges"),
        **observed,
        "replaysDeadLetteredAgain": redeadlettered,
        "clusters": clusters,
        "ledger": ledger,
        "proposal": d.get("proposal")
        and {
            "action": d["proposal"]["action"],
            "params": d["proposal"]["params"],
            "risk": d["proposal"]["risk"],
        },
        "actionResult": (d.get("action") or {}).get("result"),
        "escalationReason": d.get("escalationReason"),
        "llmTokens": d["incident"]["llmTokensUsed"],
        "llmCalls": len(models_from_steps(d)),
        "llmModels": sorted(set(models_from_steps(d))),
        "steps": len(d["steps"]),
        "secondsSeedingToDecisionPoint": round(proposed_at - seeded_at, 1),
        "secondsTotal": round(time.monotonic() - started, 1),
        "expected": exp,
        "pass": not mismatches,
        "mismatches": mismatches,
    }


def main() -> int:
    wanted = set(sys.argv[1:])
    scenarios = [
        yaml.safe_load(p.read_text(encoding="utf-8"))
        for p in sorted((ROOT / "evals/scenarios").glob("dlq-*.yaml"))
    ]
    scenarios = [s for s in scenarios if not wanted or s["id"] in wanted]
    order = [
        "dlq-schema-drift",
        "dlq-invalid-payload",
        "dlq-mixed",
        "dlq-downstream-timeout",
        "dlq-code-bug",
    ]
    scenarios.sort(key=lambda s: order.index(s["id"]) if s["id"] in order else 99)
    if os.environ.get("YES") != "1":
        print(
            f"This run triages {len(scenarios)} DLQ scenario(s) with the REAL LLM "
            "(LiteLLM → Groq first):"
        )
        print(
            "about one LLM call per failure cluster (+1 retry if a fix fails validation), "
            "~2-4K tokens each."
        )
        if input("Continue? [y/N] ").strip().lower() != "y":
            print("aborted")
            return 1

    for url in (
        ORCH + "/health/ready",
        "http://127.0.0.1:8002/health/ready",
        CONSOLE + "/health/ready",
        SHOPFLOW + "/health/ready",
    ):
        http("GET", url)
    ts = datetime.now(UTC)
    commit = subprocess.run(
        ["git", "rev-parse", "--short", "HEAD"],
        capture_output=True,
        text=True,
        check=False,
        cwd=ROOT,
    ).stdout.strip()
    silence = silence_shopflow_alerts()
    results: list[dict[str, Any]] = []
    try:
        for sc in scenarios:
            try:
                results.append(run_scenario(sc))
            except (TimeoutError, RuntimeError, urllib.error.URLError) as e:
                log(f"{sc['id']}: ERROR {e}")
                results.append({"scenario": sc["id"], "pass": False, "error": str(e)})
            r = results[-1]
            verdict = "PASS" if r["pass"] else "FAIL"
            log(f"{sc['id']}: {verdict} {r.get('mismatches') or r.get('error') or ''}")
    finally:
        admin("DELETE", "/admin/faults")
        http("DELETE", f"{ALERTMANAGER}/api/v2/silence/{silence}")

    ok = [r for r in results if "error" not in r]
    summary = {
        "scenarios": len(results),
        "passed": sum(r["pass"] for r in results),
        "dlqMessages": sum(r.get("dlqMessages") or 0 for r in ok),
        "replayed": sum(r["replayed"] for r in ok),
        "quarantined": sum(r["quarantined"] for r in ok),
        "duplicateReplays": sum(r["duplicate_replays"] for r in ok),
        "replaysDeadLetteredAgain": sum(r["replaysDeadLetteredAgain"] for r in ok),
        "llmCalls": sum(r["llmCalls"] for r in ok),
        "llmTokens": sum(r["llmTokens"] for r in ok),
        "llmModels": sorted({m for r in ok for m in r["llmModels"]}),
    }
    out = ROOT / f"docs/acceptance/phase5-{ts:%Y%m%dT%H%M%SZ}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(
        json.dumps(
            {
                "phase": 5,
                "startedAt": ts.isoformat(),
                "finishedAt": datetime.now(UTC).isoformat(),
                "commit": commit,
                "profile": "lite",
                "summary": summary,
                "results": results,
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    log(f"summary: {json.dumps(summary)}")
    log(f"wrote {out.relative_to(ROOT)}")
    return (
        0 if summary["passed"] == summary["scenarios"] and summary["duplicateReplays"] == 0 else 1
    )


if __name__ == "__main__":
    raise SystemExit(main())
