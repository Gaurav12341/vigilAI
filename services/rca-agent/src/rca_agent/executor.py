"""A2A server side of rca-agent: one long-running task per investigation.

The orchestrator sends an InvestigationRequest as a data part (contextId = incidentId:stepId)
and polls the task. Each AgentStep is published as its own artifact (artifact id = step id),
so a client that re-attaches after a restart reads the complete, ordered step list from
tasks/get. The Diagnosis is the final artifact ``diagnosis``; then the task completes.
"""

import logging
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from typing import Any

from a2a.helpers import get_data_parts, new_data_part, new_text_message
from a2a.server.agent_execution import AgentExecutor, RequestContext
from a2a.server.events import EventQueue
from a2a.server.tasks import TaskUpdater
from a2a.types.a2a_pb2 import Task, TaskState, TaskStatus
from opentelemetry import trace
from opentelemetry.trace import Status, StatusCode
from pydantic import ValidationError

from rca_agent.graph import Investigation, Usage, investigate
from rca_agent.llm import LlmClient, LlmError
from rca_agent.tools import McpToolbox
from vigil_contracts.models import AgentStep, AgentStepAgent, AgentStepKind, InvestigationRequest

log = logging.getLogger("rca_agent.executor")
_tracer = trace.get_tracer("rca_agent.executor")

ToolboxFactory = Callable[[], AbstractAsyncContextManager[McpToolbox]]


class ArtifactStepSink:
    """Publishes each step as an A2A artifact ``step-NNNN`` with cumulative usage metadata."""

    def __init__(self, updater: TaskUpdater, incident_id: str, usage: Usage) -> None:
        self._updater = updater
        self._incident_id = incident_id
        self._usage = usage
        self.count = 0

    async def emit(self, kind: AgentStepKind, summary: str) -> None:
        self.count += 1
        step_id = f"step-{self.count:04d}"
        ctx = trace.get_current_span().get_span_context()
        step = AgentStep(
            incidentId=self._incident_id,
            stepId=step_id,
            agent=AgentStepAgent.rca_agent,
            kind=kind,
            summary=summary[:4000],
            traceId=format(ctx.trace_id, "032x") if ctx.is_valid else "0" * 32,
        )
        await self._updater.add_artifact(
            [new_data_part(step.model_dump(mode="json"))],
            artifact_id=step_id,
            name="AgentStep",
            metadata={"llmTokens": self._usage.llm_tokens, "toolCalls": self._usage.tool_calls},
        )


class RcaAgentExecutor(AgentExecutor):
    def __init__(
        self, llm: LlmClient, toolbox: ToolboxFactory, confidence_threshold: float
    ) -> None:
        self._llm = llm
        self._toolbox = toolbox
        self._threshold = confidence_threshold

    async def execute(self, context: RequestContext, event_queue: EventQueue) -> None:
        task_id, context_id = context.task_id or "", context.context_id or ""
        if context.current_task is None:
            await event_queue.enqueue_event(
                Task(
                    id=task_id,
                    context_id=context_id,
                    status=TaskStatus(state=TaskState.TASK_STATE_SUBMITTED),
                )
            )
        updater = TaskUpdater(event_queue, task_id, context_id)

        request = _parse_request(context)
        if isinstance(request, str):
            await updater.reject(new_text_message(request, context_id=context_id, task_id=task_id))
            return

        await updater.start_work()
        usage = Usage()
        sink = ArtifactStepSink(updater, request.incidentId, usage)
        with _tracer.start_as_current_span("invoke_agent rca-agent") as span:
            span.set_attribute("gen_ai.operation.name", "invoke_agent")
            span.set_attribute("gen_ai.agent.name", "rca-agent")
            span.set_attribute("gen_ai.conversation.id", context_id)
            span.set_attribute("vigil.incident.id", request.incidentId)
            try:
                async with self._toolbox() as tools:
                    inv = Investigation(request, self._llm, tools, sink, self._threshold, usage)
                    diagnosis = await investigate(inv)
            except (LlmError, ExceptionGroup, OSError) as e:
                reason = _reason(e)
                span.set_status(Status(StatusCode.ERROR, reason[:200]))
                log.warning("investigation %s failed: %s", request.incidentId, reason)
                await updater.failed(
                    new_text_message(reason, context_id=context_id, task_id=task_id)
                )
                return
            span.set_attribute("vigil.diagnosis.category", diagnosis.category.value)
            span.set_attribute("vigil.diagnosis.confidence", diagnosis.confidence)
            span.set_attribute("gen_ai.usage.total_tokens", usage.llm_tokens)
            span.set_attribute("vigil.tool_calls", usage.tool_calls)

        await updater.add_artifact(
            [new_data_part(diagnosis.model_dump(mode="json"))],
            artifact_id="diagnosis",
            name="Diagnosis",
            metadata={
                "llmTokens": usage.llm_tokens,
                "toolCalls": usage.tool_calls,
                "llmCalls": usage.llm_calls,
            },
        )
        await updater.complete()

    async def cancel(self, context: RequestContext, event_queue: EventQueue) -> None:
        updater = TaskUpdater(event_queue, context.task_id or "", context.context_id or "")
        await updater.cancel()


def _parse_request(context: RequestContext) -> InvestigationRequest | str:
    message = context.message
    if message is None:
        return "no message"
    data: list[Any] = get_data_parts(list(message.parts))
    if len(data) != 1 or not isinstance(data[0], dict):
        return "expected exactly one data part holding an InvestigationRequest"
    try:
        # Protobuf Values carry numbers as doubles; lax validation turns 10.0 back into 10.
        return InvestigationRequest.model_validate(data[0])
    except ValidationError as e:
        return "invalid InvestigationRequest: " + "; ".join(
            f"{'.'.join(str(p) for p in err['loc'])}: {err['msg']}" for err in e.errors()[:5]
        )


def _reason(e: BaseException) -> str:
    if isinstance(e, ExceptionGroup):
        return "; ".join(_reason(x) for x in e.exceptions)
    return f"{type(e).__name__}: {e}"
