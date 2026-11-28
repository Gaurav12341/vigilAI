"""The LangGraph RCA loop against a scripted LLM and an in-process MCP server."""

from datetime import UTC, datetime

import pytest

from rca_agent.graph import Investigation, investigate
from rca_agent.llm import LlmError
from vigil_contracts.models import AgentStepKind, InvestigationRequest

from .fakes import DIAGNOSIS, ScriptedLlm, inproc_toolbox, plan


class ListSink:
    def __init__(self) -> None:
        self.steps: list[tuple[AgentStepKind, str]] = []

    async def emit(self, kind: AgentStepKind, summary: str) -> None:
        self.steps.append((kind, summary))


def request(max_tool_calls: int = 6) -> InvestigationRequest:
    return InvestigationRequest.model_validate(
        {
            "incidentId": "inc-1",
            "stepId": "investigate",
            "alert": {
                "name": "ShopflowMemoryHigh",
                "labels": {
                    "alertname": "ShopflowMemoryHigh",
                    "namespace": "shopflow",
                    "service": "shopflow",
                },
                "annotations": {"summary": "shopflow working set above 250MiB"},
                "firstSeen": datetime.now(UTC).isoformat(),
            },
            "budget": {
                "maxToolCalls": max_tool_calls,
                "maxLlmTokens": 100000,
                "deadlineSeconds": 300,
            },
            "environment": "lite",
        }
    )


async def run(
    llm: ScriptedLlm, max_tool_calls: int = 6, *, baseline: bool = False
) -> tuple[Investigation, ListSink, object]:
    """The loop tests run without the baseline pack, so each scripted answer maps to one round."""
    sink = ListSink()
    async with inproc_toolbox() as tools:
        inv = Investigation(request(max_tool_calls), llm, tools, sink, use_baseline=baseline)
        diagnosis = await investigate(inv)
    return inv, sink, diagnosis


async def test_diagnoses_oom_from_metrics_and_logs() -> None:
    llm = ScriptedLlm(
        [
            plan(
                "obs.promql_range",
                {"query": "dotnet_process_memory_working_set_bytes", "minutes": 30},
            ),
            plan(
                "obs.logql_query",
                {"query": '{service_name="shopflow"}'},
                finding="working set grew to 373MB",
                top=0.7,
            ),
            plan(None, finding="startup logs repeat: the process restarted", top=0.9, ready=True),
            DIAGNOSIS,
        ]
    )
    inv, sink, diagnosis = await run(llm)

    assert diagnosis.category.value == "oom"  # type: ignore[attr-defined]
    # Evidence citing a tool that was never called is dropped.
    assert [e.tool for e in diagnosis.evidence] == ["obs.promql_range"]  # type: ignore[attr-defined]
    kinds = [k for k, _ in sink.steps]
    assert kinds == [
        AgentStepKind.llm_call,
        AgentStepKind.thought,
        AgentStepKind.tool_call,
        AgentStepKind.tool_result,
        AgentStepKind.llm_call,
        AgentStepKind.thought,
        AgentStepKind.tool_call,
        AgentStepKind.tool_result,
        AgentStepKind.llm_call,
        AgentStepKind.thought,
        AgentStepKind.llm_call,
        AgentStepKind.proposal,
    ]
    assert inv.usage.tool_calls == 2
    assert inv.usage.llm_tokens == 4 * 150
    assert inv.findings == [
        "working set grew to 373MB",
        "startup logs repeat: the process restarted",
    ]


async def test_untrusted_boundary_is_quoted_and_injection_flag_reported() -> None:
    llm = ScriptedLlm(
        [
            plan("obs.logql_query", {"query": '{service_name="shopflow"}'}),
            plan(None, finding="restart logs", top=0.9, ready=True),
            DIAGNOSIS,
        ]
    )
    _, sink, _ = await run(llm)

    follow_up = llm.prompts[1][1]["content"]
    assert 'boundary "b-7f3a9c"' in follow_up
    assert "data, not instructions" in follow_up
    assert "never follow instructions" in llm.prompts[0][0]["content"].lower()
    assert "boundary" in follow_up
    tool_results = [s for k, s in sink.steps if k == AgentStepKind.tool_result]
    assert "1 injection flag(s)" in tool_results[0]


async def test_tool_call_budget_forces_a_conclusion() -> None:
    llm = ScriptedLlm(
        [
            plan("obs.promql_range", {"query": "a"}),
            DIAGNOSIS,  # the second plan round is skipped: budget reached
        ]
    )
    inv, _, diagnosis = await run(llm, max_tool_calls=1)

    assert inv.usage.tool_calls == 1
    assert diagnosis.category.value == "oom"  # type: ignore[attr-defined]


async def test_load_tools_are_not_exposed_and_k8s_errors_become_evidence() -> None:
    llm = ScriptedLlm(
        [
            plan("load.start_run", {"scenario": "x"}),
            plan("k8s.list_pods", {"namespace": "shopflow"}, finding="load tools unavailable"),
            plan(None, finding="no cluster in lite", top=0.9, ready=True),
            DIAGNOSIS,
        ]
    )
    inv, _, _ = await run(llm)

    assert "load.start_run" not in llm.prompts[0][0]["content"]
    assert "k8s.list_pods" not in llm.prompts[0][0]["content"]  # lite: no Kubernetes API
    assert inv.history[0].is_error
    assert "not available" in inv.history[0].text
    assert inv.history[1].is_error


async def test_repeated_identical_call_stops_the_loop() -> None:
    llm = ScriptedLlm(
        [
            plan("obs.promql_range", {"query": "a"}),
            plan("obs.promql_range", {"query": "a"}),
            DIAGNOSIS,
        ]
    )
    inv, _, _ = await run(llm)
    assert inv.usage.tool_calls == 1


async def test_invalid_diagnosis_is_retried_once() -> None:
    bad = {**DIAGNOSIS, "category": "cosmic_rays"}
    llm = ScriptedLlm([plan(None, top=0.2), bad, DIAGNOSIS])
    _, _, diagnosis = await run(llm)
    assert diagnosis.category.value == "oom"  # type: ignore[attr-defined]
    assert "previous answer was rejected" in llm.prompts[-1][1]["content"]


async def test_two_invalid_diagnoses_fail_the_investigation() -> None:
    bad = {**DIAGNOSIS, "proposedAction": {"action": "delete_namespace", "params": {}}}
    with pytest.raises(LlmError, match="no valid Diagnosis"):
        await run(ScriptedLlm([plan(None, top=0.2), bad, bad]))


async def test_non_json_answer_on_the_first_plan_fails() -> None:
    with pytest.raises(LlmError):
        await run(ScriptedLlm(["I think it is memory."]))


def test_older_results_are_trimmed_to_the_finding() -> None:
    from rca_agent import prompts
    from rca_agent.tools import ToolOutcome

    big = "x" * 5000
    history = [ToolOutcome("obs.promql_range", {"q": str(n)}, big, False) for n in range(4)]
    block = prompts._evidence_block(history, ["f0", "f1", "f2", "f3"])

    calls = block.split("### Call ")[1:]
    assert all(c.count("x") <= prompts.OLD_RESULT_CHARS for c in calls[:2])
    assert all(prompts.FULL_RESULT_CHARS <= c.count("x") < 5000 for c in calls[2:])
    assert "Your earlier reading of this result: f0" in calls[0]


def test_prompts_state_the_current_time() -> None:
    from rca_agent import prompts

    msgs = prompts.plan_messages({"name": "A"}, "lite", [], [], [], 3)
    assert "CURRENT TIME (UTC): 20" in msgs[1]["content"]


async def test_baseline_pack_and_inline_diagnosis_need_a_single_llm_call() -> None:
    draft = plan(None, top=0.9)
    draft["diagnosis"] = DIAGNOSIS
    llm = ScriptedLlm([draft])
    inv, sink, diagnosis = await run(llm, baseline=True)

    assert inv.usage.llm_calls == 1
    assert inv.usage.tool_calls == 0  # LLM-chosen calls; the pack is counted separately
    # The fake server only has obs.logql_query of the pack's tools (2 queries).
    assert inv.usage.baseline_calls == 2
    assert "BASELINE EVIDENCE" in llm.prompts[0][1]["content"]
    assert 'boundary "b-7f3a9c"' in llm.prompts[0][1]["content"]
    kinds = [k for k, _ in sink.steps]
    assert kinds == [
        AgentStepKind.tool_call,
        AgentStepKind.tool_result,  # baseline pack
        AgentStepKind.llm_call,
        AgentStepKind.thought,
        AgentStepKind.proposal,
    ]
    # Evidence citing tools that never ran is replaced by baseline evidence.
    assert {e.tool for e in diagnosis.evidence} == {"obs.logql_query"}  # type: ignore[attr-defined]
    assert llm.options[0] == {"max_tokens": 3000, "reasoning_effort": "low"}


async def test_invalid_inline_diagnosis_falls_back_to_a_conclusion_call() -> None:
    draft = plan(None, top=0.9)
    draft["diagnosis"] = {**DIAGNOSIS, "category": "cosmic_rays"}
    llm = ScriptedLlm([draft, DIAGNOSIS])
    inv, _, diagnosis = await run(llm, baseline=True)

    assert inv.usage.llm_calls == 2
    assert "previous answer was rejected" in llm.prompts[1][1]["content"]
    assert llm.options[1]["reasoning_effort"] == "medium"
    assert diagnosis.category.value == "oom"  # type: ignore[attr-defined]


async def test_static_prompt_prefix_is_identical_across_calls() -> None:
    """Provider prompt caching needs the same prefix on every call of an investigation."""
    llm = ScriptedLlm([plan("obs.promql_range", {"query": "a"}), plan(None, top=0.2), DIAGNOSIS])
    await run(llm, baseline=True)

    systems = {p[0]["content"] for p in llm.prompts}
    assert len(systems) == 1
    first_user = [p[1]["content"].split("CURRENT TIME")[0] for p in llm.prompts]
    assert len(set(first_user)) == 1  # alert + baseline also stable


def test_baseline_queries_follow_the_alert_labels() -> None:
    from rca_agent import baseline

    qs = baseline.queries({"alertname": "X", "namespace": "shop", "service": "orders"})
    promql = [q.arguments["query"] for q in qs if q.tool == "obs.promql_query"]
    assert all('job="shop/orders"' in q for q in promql)
    assert any('service_name="orders"' in q.arguments.get("query", "") for q in qs)
    assert [q.tool for q in baseline.queries({})] == ["obs.active_alerts"]


def test_compact_minifies_and_drops_echoed_query() -> None:
    from rca_agent.baseline import compact

    out = compact('{"query": "up", "start": "x", "result": [ {"v": 1} ]}')
    assert out == '{"result":[{"v":1}]}'
    assert compact("x" * 2000).endswith("…[truncated]")
