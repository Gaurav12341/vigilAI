"""rca-agent as an A2A v1 server, driven over JSON-RPC the way the orchestrator drives it."""

import asyncio
import uuid
from contextlib import AbstractAsyncContextManager
from datetime import UTC, datetime
from typing import Any

import httpx

from rca_agent.config import Settings
from rca_agent.main import build_app
from rca_agent.tools import McpToolbox
from vigil_contracts.models import AgentStep, Diagnosis

from .fakes import DIAGNOSIS, ScriptedLlm, inproc_toolbox, plan

SETTINGS = Settings(
    mcp_url="http://unused/mcp",
    llm_base_url="http://unused",
    llm_api_key="",
    llm_model="fake",
    llm_timeout_seconds=5,
    confidence_threshold=0.85,
    public_url="http://rca-agent:8001",
)
HEADERS = {"A2A-Version": "1.0"}


def toolbox() -> AbstractAsyncContextManager[McpToolbox]:
    return inproc_toolbox()


def investigation(incident_id: str, **overrides: Any) -> dict[str, Any]:
    body: dict[str, Any] = {
        "incidentId": incident_id,
        "stepId": "investigate",
        "alert": {
            "name": "ShopflowMemoryHigh",
            "labels": {"alertname": "ShopflowMemoryHigh", "namespace": "shopflow"},
            "annotations": {"summary": "shopflow working set above 250MiB"},
            "firstSeen": datetime.now(UTC).isoformat(),
        },
        "budget": {"maxToolCalls": 5, "maxLlmTokens": 50000, "deadlineSeconds": 120},
        "environment": "lite",
    }
    body.update(overrides)
    return body


async def rpc(client: httpx.AsyncClient, method: str, params: dict[str, Any]) -> dict[str, Any]:
    r = await client.post(
        "/a2a",
        json={"jsonrpc": "2.0", "id": str(uuid.uuid4()), "method": method, "params": params},
        headers=HEADERS,
    )
    r.raise_for_status()
    body = r.json()
    assert "error" not in body, body
    result: dict[str, Any] = body["result"]
    return result


async def send(client: httpx.AsyncClient, context_id: str, data: dict[str, Any]) -> dict[str, Any]:
    result = await rpc(
        client,
        "SendMessage",
        {
            "message": {
                "role": "ROLE_USER",
                "messageId": context_id + ":1",
                "contextId": context_id,
                "parts": [{"data": data}],
            },
            "configuration": {"returnImmediately": True},
        },
    )
    task: dict[str, Any] = result["task"]
    return task


async def wait_terminal(client: httpx.AsyncClient, task_id: str) -> dict[str, Any]:
    for _ in range(200):
        task = await rpc(client, "GetTask", {"id": task_id})
        if task["status"]["state"] in (
            "TASK_STATE_COMPLETED",
            "TASK_STATE_FAILED",
            "TASK_STATE_REJECTED",
            "TASK_STATE_CANCELED",
        ):
            return task
        await asyncio.sleep(0.02)
    raise AssertionError("task did not finish")


async def test_agent_card_is_served() -> None:
    app = build_app(SETTINGS, llm=ScriptedLlm([]), toolbox=toolbox)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://t"
    ) as client:
        card = (await client.get("/.well-known/agent-card.json")).json()
    assert card["name"] == "rca-agent"
    assert card["supportedInterfaces"][0]["url"] == "http://rca-agent:8001/a2a"
    assert card["skills"][0]["id"] == "incident-rca"


async def test_investigation_runs_as_a_long_running_task_with_step_artifacts() -> None:
    llm = ScriptedLlm(
        [
            plan("obs.promql_range", {"query": "mem"}),
            plan(None, finding="leak", top=0.9, ready=True),
            DIAGNOSIS,
        ]
    )
    app = build_app(SETTINGS, llm=llm, toolbox=toolbox)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://t"
    ) as client:
        task = await send(client, "inc-a2a:investigate", investigation("inc-a2a"))
        assert task["contextId"] == "inc-a2a:investigate"
        done = await wait_terminal(client, task["id"])

        # Re-attach by contextId (what the orchestrator does after a crash mid-send).
        listed = await rpc(
            client, "ListTasks", {"contextId": "inc-a2a:investigate", "includeArtifacts": True}
        )

    assert done["status"]["state"] == "TASK_STATE_COMPLETED"
    artifacts = {a["artifactId"]: a for a in done["artifacts"]}
    steps = [
        AgentStep.model_validate(a["parts"][0]["data"])
        for k, a in artifacts.items()
        if k.startswith("step-")
    ]
    assert [s.stepId for s in steps] == [f"step-{n:04d}" for n in range(1, len(steps) + 1)]
    assert all(s.incidentId == "inc-a2a" for s in steps)
    diagnosis = Diagnosis.model_validate(artifacts["diagnosis"]["parts"][0]["data"])
    assert diagnosis.category.value == "oom"
    assert artifacts["diagnosis"]["metadata"]["llmTokens"] == 450
    assert [t["id"] for t in listed["tasks"]] == [task["id"]]


async def test_invalid_request_is_rejected() -> None:
    app = build_app(SETTINGS, llm=ScriptedLlm([]), toolbox=toolbox)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://t"
    ) as client:
        bad = investigation(
            "inc-bad", budget={"maxToolCalls": 500, "maxLlmTokens": 5000, "deadlineSeconds": 60}
        )
        task = await send(client, "inc-bad:investigate", bad)
        done = await wait_terminal(client, task["id"])
    assert done["status"]["state"] == "TASK_STATE_REJECTED"
    assert "maxToolCalls" in done["status"]["message"]["parts"][0]["text"]


async def test_llm_failure_fails_the_task_with_a_reason() -> None:
    app = build_app(SETTINGS, llm=ScriptedLlm(["not json"]), toolbox=toolbox)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://t"
    ) as client:
        task = await send(client, "inc-f:investigate", investigation("inc-f"))
        done = await wait_terminal(client, task["id"])
    assert done["status"]["state"] == "TASK_STATE_FAILED"
    assert "LlmError" in done["status"]["message"]["parts"][0]["text"]
