"""Baseline evidence pack: a fixed set of cheap, read-only queries run before the first LLM call.

No LLM is involved. The pack covers the signals that separate most RCA categories (memory and
restarts, latency and errors per route, error logs, consumer lag, topic depth, firing alerts),
so the model usually needs one to three planning rounds instead of discovering the basics one
tool call at a time. That is the main lever for the Groq free tier (Phases.md).

Queries follow this system's telemetry conventions (job="<namespace>/<service>",
service_name for Loki, .NET runtime metrics); a query that returns nothing is reported as empty.
"""

import json
from dataclasses import dataclass
from typing import Any

from rca_agent.tools import McpToolbox, ToolOutcome

ITEM_CHARS = 700
ECHOED_KEYS = frozenset({"query", "start", "end", "step", "time"})


@dataclass(frozen=True)
class BaselineQuery:
    purpose: str
    tool: str
    arguments: dict[str, Any]


def queries(labels: dict[str, str]) -> list[BaselineQuery]:
    service = (
        labels.get("service") or labels.get("service_name") or labels.get("job", "").split("/")[-1]
    )
    if not service:
        return [BaselineQuery("firing alerts", "obs.active_alerts", {})]
    namespace = labels.get("namespace") or service
    job = f"{namespace}/{service}"
    sel = f'job="{job}"'
    return [
        BaselineQuery(
            "memory: peak working set (30m) per process instance; a new instance = a restart",
            "obs.promql_query",
            {
                "query": f"max by (service_instance_id) "
                f"(max_over_time(dotnet_process_memory_working_set_bytes{{{sel}}}[30m]))"
            },
        ),
        BaselineQuery(
            "memory now per process instance",
            "obs.promql_query",
            {
                "query": "max by (service_instance_id) "
                f"(dotnet_process_memory_working_set_bytes{{{sel}}})"
            },
        ),
        BaselineQuery(
            "p99 latency per route (5m), seconds",
            "obs.promql_query",
            {
                "query": "histogram_quantile(0.99, sum by (le, http_route) "
                f"(rate(http_server_request_duration_seconds_bucket{{{sel}}}[5m])))"
            },
        ),
        BaselineQuery(
            "5xx responses per second per route (5m)",
            "obs.promql_query",
            {
                "query": "sum by (http_route) (rate(http_server_request_duration_seconds_count"
                f'{{{sel},http_response_status_code=~"5.."}}[5m]))'
            },
        ),
        BaselineQuery(
            "error log lines per logger (30m)",
            "obs.logql_query",
            {
                "query": f'sum by (scope_name) (count_over_time({{service_name="{service}"}} '
                '| detected_level="error" [30m]))',
                "start": "now-30m",
            },
        ),
        BaselineQuery(
            "newest error log lines (untrusted)",
            "obs.logql_query",
            {
                "query": f'{{service_name="{service}"}} | detected_level="error"',
                "start": "now-30m",
                "limit": 5,
            },
        ),
        BaselineQuery("Kafka consumer lag per group", "kafka.consumer_lag", {}),
        BaselineQuery(
            "Kafka topics and retained message counts (DLQ depth)", "kafka.list_topics", {}
        ),
        BaselineQuery("firing alerts", "obs.active_alerts", {}),
    ]


async def collect(
    tools: McpToolbox, labels: dict[str, str], available: set[str]
) -> list[tuple[str, ToolOutcome]]:
    """Runs the pack (only tools this investigation may use). Each result is compacted."""
    out: list[tuple[str, ToolOutcome]] = []
    for q in queries(labels):
        if q.tool not in available:
            continue
        outcome = await tools.call(q.tool, q.arguments)
        outcome.text = compact(outcome.text)
        out.append((q.purpose, outcome))
    return out


def compact(text: str, limit: int = ITEM_CHARS) -> str:
    """Minified JSON (whitespace costs tokens), clipped."""
    try:
        value = json.loads(text)
        if isinstance(value, dict):
            # The prompt already shows the query next to the result; drop the tool's echo of it.
            value = {k: v for k, v in value.items() if k not in ECHOED_KEYS}
        text = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    except (json.JSONDecodeError, TypeError):
        text = " ".join(text.split())
    return text if len(text) <= limit else text[:limit] + "…[truncated]"
