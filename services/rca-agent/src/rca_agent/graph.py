"""The RCA hypothesis-test loop as a LangGraph state graph.

    plan ──(next tool, budget left)──▶ act ──▶ plan
      └──(confident / no useful call / budget spent)──▶ conclude ──▶ END

plan: the LLM updates its hypotheses from the evidence and picks the tool call that best
separates them. act: one read-only MCP call. conclude: the LLM writes a Diagnosis, validated
against the generated contract model; evidence may only cite tools that were actually called.
Every step is reported through a StepSink (→ A2A artifacts → orchestrator → Kafka/console).
"""

import json
import time
from dataclasses import dataclass, field
from typing import Any, Literal, Protocol, TypedDict

from langgraph.graph import END, START, StateGraph
from pydantic import ValidationError

from rca_agent import prompts
from rca_agent.llm import LlmClient, LlmError, LlmReply, parse_json_object
from rca_agent.tools import McpToolbox, ToolOutcome
from vigil_contracts.models import (
    AgentStepKind,
    Diagnosis,
    Evidence,
    InvestigationRequest,
)

# Stop planning when this little time is left, so there is time to conclude.
CONCLUDE_RESERVE_SECONDS = 25.0
TOKEN_RESERVE_FRACTION = 0.15


class StepSink(Protocol):
    async def emit(self, kind: AgentStepKind, summary: str) -> None: ...


class RcaState(TypedDict, total=False):
    hypotheses: list[dict[str, Any]]
    next_tool: dict[str, Any] | None
    conclude_reason: str | None
    diagnosis: Diagnosis | None


@dataclass
class Usage:
    llm_tokens: int = 0
    tool_calls: int = 0
    llm_calls: int = 0


@dataclass
class Investigation:
    """Everything one investigation needs; the graph nodes close over it."""

    request: InvestigationRequest
    llm: LlmClient
    tools: McpToolbox
    sink: StepSink
    confidence_threshold: float = 0.85
    usage: Usage = field(default_factory=Usage)
    history: list[ToolOutcome] = field(default_factory=list)
    findings: list[str] = field(default_factory=list)
    started: float = field(default_factory=time.monotonic)

    @property
    def alert(self) -> dict[str, Any]:
        a = self.request.alert
        return {
            "name": a.name,
            "labels": a.labels,
            "annotations": a.annotations,
            "firstSeen": a.firstSeen.isoformat(),
        }

    @property
    def environment(self) -> str:
        env = self.request.environment
        return env.value if env is not None else "lite"

    def seconds_left(self) -> float:
        return self.request.budget.deadlineSeconds - (time.monotonic() - self.started)

    def budget_stop(self) -> str | None:
        b = self.request.budget
        if self.usage.tool_calls >= b.maxToolCalls:
            return f"tool-call budget reached ({b.maxToolCalls})"
        if self.usage.llm_tokens >= b.maxLlmTokens * (1 - TOKEN_RESERVE_FRACTION):
            return f"LLM token budget nearly spent ({self.usage.llm_tokens}/{b.maxLlmTokens})"
        if self.seconds_left() < CONCLUDE_RESERVE_SECONDS:
            return "wall-time budget nearly spent"
        return None

    async def ask(self, messages: list[dict[str, str]]) -> tuple[LlmReply, dict[str, Any]]:
        reply = await self.llm.chat(messages, json_mode=True)
        self.usage.llm_tokens += reply.total_tokens
        self.usage.llm_calls += 1
        await self.sink.emit(
            AgentStepKind.llm_call,
            f"{reply.model}: {reply.input_tokens} tokens in, {reply.output_tokens} out "
            f"(total {self.usage.llm_tokens})",
        )
        return reply, parse_json_object(reply.content)


def build_graph(inv: Investigation) -> Any:
    async def plan(state: RcaState) -> RcaState:
        stop = inv.budget_stop()
        if stop:
            return {"next_tool": None, "conclude_reason": stop}
        try:
            _, answer = await inv.ask(
                prompts.plan_messages(
                    inv.alert,
                    inv.environment,
                    inv.tools.tools,
                    inv.history,
                    inv.findings,
                    inv.request.budget.maxToolCalls - inv.usage.tool_calls,
                )
            )
        except LlmError as e:
            if not inv.history:
                raise
            return {"next_tool": None, "conclude_reason": f"planning failed ({e}); concluding"}

        if len(inv.findings) < len(inv.history):
            finding = str(answer.get("last_result_finding") or "").strip()
            inv.findings.append(finding or "(no reading recorded)")

        hypotheses = _hypotheses(answer.get("hypotheses"))
        reasoning = str(answer.get("reasoning") or "")[:1200]
        ranked = ", ".join(f"{h['category']} {h['likelihood']:.2f}" for h in hypotheses[:4])
        last = f"Finding: {inv.findings[-1]} " if inv.findings else ""
        await inv.sink.emit(
            AgentStepKind.thought, f"{last}Hypotheses: {ranked or 'none'}. {reasoning}"
        )

        top = hypotheses[0]["likelihood"] if hypotheses else 0.0
        next_tool = answer.get("next_tool")
        if inv.history and (
            (answer.get("ready_to_conclude") is True and top >= inv.confidence_threshold)
            or top >= max(inv.confidence_threshold, 0.95)
        ):
            return {"hypotheses": hypotheses, "next_tool": None, "conclude_reason": "confident"}
        if not isinstance(next_tool, dict) or not isinstance(next_tool.get("name"), str):
            return {
                "hypotheses": hypotheses,
                "next_tool": None,
                "conclude_reason": "no further call proposed",
            }
        args = next_tool.get("arguments") if isinstance(next_tool.get("arguments"), dict) else {}
        if any(h.name == next_tool["name"] and h.arguments == args for h in inv.history):
            return {"hypotheses": hypotheses, "next_tool": None, "conclude_reason": "repeated call"}
        return {
            "hypotheses": hypotheses,
            "next_tool": {"name": next_tool["name"], "arguments": args},
            "conclude_reason": None,
        }

    async def act(state: RcaState) -> RcaState:
        call = state.get("next_tool") or {}
        name, args = str(call.get("name")), dict(call.get("arguments") or {})
        await inv.sink.emit(
            AgentStepKind.tool_call, f"{name} {json.dumps(args, ensure_ascii=False)[:1500]}"
        )
        outcome = await inv.tools.call(name, args)
        inv.usage.tool_calls += 1
        inv.history.append(outcome)
        status = "error" if outcome.is_error else "ok"
        flags = f", {outcome.injection_flags} injection flag(s)" if outcome.injection_flags else ""
        await inv.sink.emit(
            AgentStepKind.tool_result,
            f"{name} → {status}, {len(outcome.text)} chars{flags}: {_preview(outcome.text)}",
        )
        return {"next_tool": None}

    async def conclude(state: RcaState) -> RcaState:
        error: str | None = None
        for _ in range(2):
            _, answer = await inv.ask(
                prompts.conclude_messages(
                    inv.alert, inv.history, inv.findings, state.get("hypotheses", []), error
                )
            )
            try:
                diagnosis = Diagnosis.model_validate(answer)
            except ValidationError as e:
                error = "; ".join(
                    f"{'.'.join(str(p) for p in err['loc'])}: {err['msg']}"
                    for err in e.errors()[:5]
                )
                continue
            diagnosis = _grounded(diagnosis, inv)
            await inv.sink.emit(
                AgentStepKind.proposal,
                f"{diagnosis.category.value} (confidence {diagnosis.confidence:.2f}): "
                f"{diagnosis.rootCause} → {diagnosis.proposedAction.action.value} "
                f"{json.dumps(diagnosis.proposedAction.params)}",
            )
            return {"diagnosis": diagnosis}
        raise LlmError(f"no valid Diagnosis after 2 attempts: {error}")

    def route(state: RcaState) -> Literal["act", "conclude"]:
        return "act" if state.get("next_tool") else "conclude"

    g = StateGraph(RcaState)
    g.add_node("plan", plan)
    g.add_node("act", act)
    g.add_node("conclude", conclude)
    g.add_edge(START, "plan")
    g.add_conditional_edges("plan", route, {"act": "act", "conclude": "conclude"})
    g.add_edge("act", "plan")
    g.add_edge("conclude", END)
    return g.compile()


async def investigate(inv: Investigation) -> Diagnosis:
    graph = build_graph(inv)
    # Each plan/act round is 2 graph steps; leave headroom over the tool-call budget.
    limit = 4 * inv.request.budget.maxToolCalls + 10
    final: RcaState = await graph.ainvoke({}, config={"recursion_limit": limit})
    diagnosis = final.get("diagnosis")
    if diagnosis is None:
        raise LlmError("investigation ended without a diagnosis")
    return diagnosis


def _hypotheses(raw: Any) -> list[dict[str, Any]]:
    out = []
    for h in raw if isinstance(raw, list) else []:
        if not isinstance(h, dict) or h.get("category") not in prompts.CATEGORIES:
            continue
        try:
            likelihood = min(1.0, max(0.0, float(h.get("likelihood", 0))))
        except (TypeError, ValueError):
            likelihood = 0.0
        out.append(
            {
                "category": h["category"],
                "statement": str(h.get("statement", ""))[:300],
                "likelihood": likelihood,
            }
        )
    return sorted(out, key=lambda h: h["likelihood"], reverse=True)


def _grounded(d: Diagnosis, inv: Investigation) -> Diagnosis:
    """Keep only evidence from tools that were really called; fall back to the recorded findings."""
    called = {h.name for h in inv.history if not h.is_error}
    evidence = [e for e in d.evidence if e.tool in called]
    if not evidence:
        evidence = [
            Evidence(tool=h.name, query=json.dumps(h.arguments, ensure_ascii=False), finding=f)
            for h, f in zip(inv.history, inv.findings, strict=False)
            if not h.is_error and f
        ]
    return d.model_copy(update={"evidence": evidence})


def _preview(text: str, n: int = 400) -> str:
    one_line = " ".join(text.split())
    return one_line if len(one_line) <= n else one_line[:n] + "…"
