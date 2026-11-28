"""Read-only MCP tools for the RCA loop (mcp-tools over Streamable HTTP).

Each tool call is an ``execute_tool {name}`` span; its W3C ``traceparent`` is injected into the
MCP HTTP request (mcp 2.x uses httpx2, which the OTel httpx instrumentation does not see), so
mcp-tools continues the same trace: orchestrator (.NET) → rca-agent (Python) → mcp-tools (Node).
"""

import json
import re
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, field
from types import TracebackType
from typing import Any

import httpx2
from mcp import Client
from mcp.client.streamable_http import streamable_http_client
from opentelemetry import propagate, trace
from opentelemetry.trace import SpanKind, Status, StatusCode

_tracer = trace.get_tracer("rca_agent.tools")

# RCA investigates; it never generates load. load.* belongs to perf-agent.
ALLOWED_PREFIXES = ("obs.", "k8s.", "kafka.")
MAX_RESULT_CHARS = 6000
_BOUNDARY = re.compile(r'"boundary"\s*:\s*"([^"]{4,100})"')


@dataclass(frozen=True)
class ToolSpec:
    name: str
    description: str
    input_schema: dict[str, Any]


@dataclass
class ToolOutcome:
    name: str
    arguments: dict[str, Any]
    text: str
    is_error: bool
    boundaries: list[str] = field(default_factory=list)
    injection_flags: int = 0


ClientFactory = Callable[[httpx2.AsyncClient], AbstractAsyncContextManager[Client]]


def http_client_factory(url: str) -> ClientFactory:
    def make(http: httpx2.AsyncClient) -> AbstractAsyncContextManager[Client]:
        return Client(streamable_http_client(url, http_client=http), read_timeout_seconds=60)

    return make


class McpToolbox:
    """One MCP session per investigation. Only allow-listed read-only tools are exposed."""

    def __init__(self, factory: ClientFactory) -> None:
        self._factory = factory
        self._headers: dict[str, str] = {}
        self._http = httpx2.AsyncClient(
            timeout=httpx2.Timeout(30.0, read=90.0),
            event_hooks={"request": [self._inject]},
        )
        self._cm: AbstractAsyncContextManager[Client] | None = None
        self._client: Client | None = None
        self.tools: list[ToolSpec] = []

    async def _inject(self, request: httpx2.Request) -> None:
        for k, v in self._headers.items():
            request.headers[k] = v

    async def __aenter__(self) -> "McpToolbox":
        self._set_trace_headers()
        self._cm = self._factory(self._http)
        self._client = await self._cm.__aenter__()
        listed = await self._client.list_tools()
        self.tools = [
            ToolSpec(t.name, t.description or "", dict(t.input_schema or {}))
            for t in listed.tools
            if t.name.startswith(ALLOWED_PREFIXES)
        ]
        return self

    async def __aexit__(
        self, et: type[BaseException] | None, ev: BaseException | None, tb: TracebackType | None
    ) -> None:
        try:
            if self._cm is not None:
                await self._cm.__aexit__(et, ev, tb)
        except BaseExceptionGroup as group:
            # The MCP client's task group re-wraps an error raised inside `async with`;
            # surface the caller's own exception instead of a one-element group.
            leaves = _leaves(group)
            if ev is not None and len(leaves) == 1 and leaves[0] is ev:
                raise ev from None
            raise
        finally:
            await self._http.aclose()

    def allowed(self, name: str) -> bool:
        return any(t.name == name for t in self.tools)

    async def call(self, name: str, arguments: dict[str, Any]) -> ToolOutcome:
        if self._client is None:
            raise RuntimeError("toolbox not entered")
        if not self.allowed(name):
            return ToolOutcome(
                name, arguments, f"tool '{name}' is not available to rca-agent", True
            )
        with _tracer.start_as_current_span(f"execute_tool {name}", kind=SpanKind.CLIENT) as span:
            span.set_attribute("gen_ai.operation.name", "execute_tool")
            span.set_attribute("gen_ai.tool.name", name)
            self._set_trace_headers()
            try:
                result = await self._client.call_tool(name, arguments)
            except Exception as e:  # transport errors become evidence of failure, not a crash
                span.set_status(Status(StatusCode.ERROR, type(e).__name__))
                return ToolOutcome(
                    name, arguments, f"tool call failed: {type(e).__name__}: {e}", True
                )
            finally:
                self._headers = {}
            text = _result_text(result.content, result.structured_content)
            if result.is_error:
                span.set_status(Status(StatusCode.ERROR, "tool error"))
            flags = text.count("possible_prompt_injection")
            span.set_attribute("vigil.mcp.injection_flags", flags)
            return ToolOutcome(
                name,
                arguments,
                text
                if len(text) <= MAX_RESULT_CHARS
                else text[:MAX_RESULT_CHARS] + " …[truncated]",
                bool(result.is_error),
                sorted(set(_BOUNDARY.findall(text))),
                flags,
            )

    def _set_trace_headers(self) -> None:
        carrier: dict[str, str] = {}
        propagate.inject(carrier)
        self._headers = carrier


def _result_text(content: list[Any], structured: Any) -> str:
    parts = [getattr(c, "text", "") for c in content if getattr(c, "type", "") == "text"]
    text = "\n".join(p for p in parts if p)
    if not text and structured is not None:
        text = json.dumps(structured, ensure_ascii=False)
    return text


def _leaves(group: BaseExceptionGroup[BaseException]) -> list[BaseException]:
    out: list[BaseException] = []
    for e in group.exceptions:
        out.extend(_leaves(e) if isinstance(e, BaseExceptionGroup) else [e])
    return out
