"""The RCA hypothesis-test loop as a LangGraph state graph.

    prefetch ──▶ plan ──(next tool, budget left)──▶ act ──▶ plan
                   ├──(plan already holds a valid Diagnosis)──▶ finish ──▶ END
                   └──(no useful call / budget spent / invalid diagnosis)──▶ conclude ──▶ END

prefetch: the baseline evidence pack (fixed read-only queries, no LLM). plan: the LLM updates its
hypotheses and either picks the tool call that best separates them or, when one category is
clearly supported, returns the Diagnosis directly (saves a call). act: one read-only MCP call.
conclude: a dedicated Diagnosis call when planning stopped without one. Every Diagnosis is
validated against the generated contract model and its evidence may only cite tools that ran.
Every step is reported through a StepSink (→ A2A artifacts → orchestrator → Kafka/console).
"""

import json
import time
from dataclasses import dataclass, field
from typing import Any, Literal, Protocol, TypedDict

from langgraph.graph import END, START, StateGraph
from pydantic import ValidationError

from rca_agent import baseline as baseline_pack
from rca_agent import prompts
from rca_agent.llm import LlmClient, LlmError, LlmReply, parse_json_object
from rca_agent.tools import McpToolbox, ToolOutcome, ToolSpec
from vigil_contracts.models import (
    AgentStepKind,
    Diagnosis,
    Evidence,
    InvestigationRequest,
)

# Stop planning when this little time is left, so there is time to conclude.
CONCLUDE_RESERVE_SECONDS = 25.0
TOKEN_RESERVE_FRACTION = 0.15
PLAN_MAX_TOKENS = 3000
CONCLUDE_MAX_TOKENS = 4000


class StepSink(Protocol):
    async def emit(self, kind: AgentStepKind, summary: str) -> None: ...


class RcaState(TypedDict, total=False):
    hypotheses: list[dict[str, Any]]
    next_tool: dict[str, Any] | None
    conclude_reason: str | None
    diagnosis: Diagnosis | None
    draft_error: str | None


@dataclass
class Usage:
    llm_tokens: int = 0
    tool_calls: int = 0
    llm_calls: int = 0
    baseline_calls: int = 0
    cached_tokens: int = 0


@dataclass
class Investigation:
    """Everything one investigation needs; the graph nodes close over it."""

    request: InvestigationRequest
    llm: LlmClient
    tools: McpToolbox
    sink: StepSink
    confidence_threshold: float = 0.8
    usage: Usage = field(default_factory=Usage)
    history: list[ToolOutcome] = field(default_factory=list)
    findings: list[str] = field(default_factory=list)
    baseline: list[tuple[str, ToolOutcome]] = field(default_factory=list)
    use_baseline: bool = True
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

    @property
    def available_tools(self) -> list[ToolSpec]:
        """In lite there is no Kubernetes API: k8s.* is left out (saves tokens and dead calls)."""
        if self.environment == "lite":
            return [t for t in self.tools.tools if not t.name.startswith("k8s.")]
        return list(self.tools.tools)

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

    async def ask(
        self, messages: list[dict[str, str]], *, max_tokens: int, reasoning_effort: str
    ) -> tuple[LlmReply, dict[str, Any]]:
        reply = await self.llm.chat(
            messages, json_mode=True, max_tokens=max_tokens, reasoning_effort=reasoning_effort
        )
        self.usage.llm_tokens += reply.total_tokens
        self.usage.cached_tokens += reply.cached_tokens
        self.usage.llm_calls += 1
        cached = f", {reply.cached_tokens} cached" if reply.cached_tokens else ""
        await self.sink.emit(
            AgentStepKind.llm_call,
            f"{reply.model}: {reply.input_tokens} tokens in{cached}, {reply.output_tokens} out "
            f"(total {self.usage.llm_tokens})",
        )
        return reply, parse_json_object(reply.content)


def build_graph(inv: Investigation) -> Any:
    async def prefetch(state: RcaState) -> RcaState:
        if not inv.use_baseline:
            return {}
        available = {t.name for t in inv.available_tools}
        names = [
            q.tool for q in baseline_pack.queries(inv.request.alert.labels) if q.tool in available
        ]
        if not names:
            return {}
        await inv.sink.emit(
            AgentStepKind.tool_call,
            f"baseline evidence pack: {len(names)} read-only queries "
            f"({', '.join(sorted(set(names)))})",
        )
        inv.baseline = await baseline_pack.collect(inv.tools, inv.request.alert.labels, available)
        inv.usage.baseline_calls = len(inv.baseline)
        ok = sum(1 for _, c in inv.baseline if not c.is_error)
        flags = sum(c.injection_flags for _, c in inv.baseline)
        lines = "; ".join(
            f"{p.split(':')[0]}: {'error' if c.is_error else _preview(c.text, 80)}"
            for p, c in inv.baseline
        )
        await inv.sink.emit(
            AgentStepKind.tool_result,
            f"baseline: {ok}/{len(inv.baseline)} ok"
            + (f", {flags} injection flag(s)" if flags else "")
            + f". {lines}",
        )
        return {}

    async def plan(state: RcaState) -> RcaState:
        stop = inv.budget_stop()
        if stop:
            return {"next_tool": None, "conclude_reason": stop}
        try:
            _, answer = await inv.ask(
                prompts.plan_messages(
                    inv.alert,
                    inv.environment,
                    inv.available_tools,
                    inv.history,
                    inv.findings,
                    inv.request.budget.maxToolCalls - inv.usage.tool_calls,
                    inv.baseline,
                ),
                max_tokens=PLAN_MAX_TOKENS,
                reasoning_effort="low",
            )
        except LlmError as e:
            if not inv.history and not inv.baseline:
                raise
            return {"next_tool": None, "conclude_reason": f"planning failed ({e}); concluding"}

        if len(inv.findings) < len(inv.history):
            finding = str(answer.get("finding") or answer.get("last_result_finding") or "").strip()
            inv.findings.append(finding or "(no reading recorded)")

        hypotheses = _hypotheses(answer.get("hypotheses"))
        ranked = ", ".join(f"{h['category']} {h['likelihood']:.2f}" for h in hypotheses[:4])
        last = f"Finding: {inv.findings[-1]} " if inv.findings else ""
        await inv.sink.emit(AgentStepKind.thought, f"{last}Hypotheses: {ranked or 'none'}.")

        has_evidence = bool(inv.history or inv.baseline)
        top = hypotheses[0]["likelihood"] if hypotheses else 0.0
        draft = answer.get("diagnosis")
        if has_evidence and isinstance(draft, dict) and top >= inv.confidence_threshold:
            try:
                return {
                    "hypotheses": hypotheses,
                    "next_tool": None,
                    "diagnosis": Diagnosis.model_validate(draft),
                }
            except ValidationError as e:
                # Fall through to a dedicated conclusion call that is told what was wrong.
                return {
                    "hypotheses": hypotheses,
                    "next_tool": None,
                    "conclude_reason": "invalid draft",
                    "draft_error": _errors(e),
                }
        if has_evidence and top >= max(inv.confidence_threshold, 0.95):
            return {"hypotheses": hypotheses, "next_tool": None, "conclude_reason": "confident"}

        next_tool = answer.get("next_tool")
        if not isinstance(next_tool, dict) or not isinstance(next_tool.get("name"), str):
            return {
                "hypotheses": hypotheses,
                "next_tool": None,
                "conclude_reason": "no further call proposed",
            }
        args = next_tool.get("arguments") if isinstance(next_tool.get("arguments"), dict) else {}
        repeated = any(
            h.name == next_tool["name"] and h.arguments == args for h in inv.history
        ) or any(c.name == next_tool["name"] and c.arguments == args for _, c in inv.baseline)
        if repeated:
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
        if name not in {t.name for t in inv.available_tools}:
            outcome = ToolOutcome(
                name, args, f"tool '{name}' is not available in this environment", True
            )
        else:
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
        error: str | None = state.get("draft_error")
        for _ in range(2):
            _, answer = await inv.ask(
                prompts.conclude_messages(
                    inv.alert,
                    inv.history,
                    inv.findings,
                    state.get("hypotheses", []),
                    error,
                    environment=inv.environment,
                    tools=inv.available_tools,
                    baseline=inv.baseline,
                ),
                max_tokens=CONCLUDE_MAX_TOKENS,
                reasoning_effort="medium",
            )
            try:
                return {"diagnosis": Diagnosis.model_validate(answer)}
            except ValidationError as e:
                error = _errors(e)
        raise LlmError(f"no valid Diagnosis after 2 attempts: {error}")

    async def finish(state: RcaState) -> RcaState:
        diagnosis = state.get("diagnosis")
        if diagnosis is None:
            raise LlmError("finish reached without a diagnosis")
        diagnosis = _grounded(diagnosis, inv)
        await inv.sink.emit(
            AgentStepKind.proposal,
            f"{diagnosis.category.value} (confidence {diagnosis.confidence:.2f}): "
            f"{diagnosis.rootCause} → {diagnosis.proposedAction.action.value} "
            f"{json.dumps(diagnosis.proposedAction.params)}",
        )
        return {"diagnosis": diagnosis}

    def route(state: RcaState) -> Literal["act", "conclude", "finish"]:
        if state.get("diagnosis") is not None:
            return "finish"
        return "act" if state.get("next_tool") else "conclude"

    g = StateGraph(RcaState)
    g.add_node("prefetch", prefetch)
    g.add_node("plan", plan)
    g.add_node("act", act)
    g.add_node("conclude", conclude)
    g.add_node("finish", finish)
    g.add_edge(START, "prefetch")
    g.add_edge("prefetch", "plan")
    g.add_conditional_edges(
        "plan", route, {"act": "act", "conclude": "conclude", "finish": "finish"}
    )
    g.add_edge("act", "plan")
    g.add_edge("conclude", "finish")
    g.add_edge("finish", END)
    return g.compile()


async def investigate(inv: Investigation) -> Diagnosis:
    graph = build_graph(inv)
    # Each plan/act round is 2 graph steps; leave headroom over the tool-call budget.
    limit = 4 * inv.request.budget.maxToolCalls + 12
    final: RcaState = await graph.ainvoke({}, config={"recursion_limit": limit})
    diagnosis = final.get("diagnosis")
    if diagnosis is None:
        raise LlmError("investigation ended without a diagnosis")
    return diagnosis


def _errors(e: ValidationError) -> str:
    return "; ".join(
        f"{'.'.join(str(p) for p in err['loc'])}: {err['msg']}" for err in e.errors()[:5]
    )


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
    """Keep only evidence from tools that really ran (baseline or calls); else use the findings."""
    called = {h.name for h in inv.history if not h.is_error} | {
        c.name for _, c in inv.baseline if not c.is_error
    }
    evidence = [e for e in d.evidence if e.tool in called]
    if not evidence:
        evidence = [
            Evidence(tool=h.name, query=json.dumps(h.arguments, ensure_ascii=False), finding=f)
            for h, f in zip(inv.history, inv.findings, strict=False)
            if not h.is_error and f
        ] or [
            Evidence(tool=c.name, query=json.dumps(c.arguments, ensure_ascii=False), finding=p)
            for p, c in inv.baseline
            if not c.is_error
        ][:3]
    return d.model_copy(update={"evidence": evidence})


def _preview(text: str, n: int = 400) -> str:
    one_line = " ".join(text.split())
    return one_line if len(one_line) <= n else one_line[:n] + "…"
