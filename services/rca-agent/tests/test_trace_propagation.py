"""The caller's trace continues into mcp-tools: traceparent is injected on MCP HTTP requests."""

import asyncio
import socket

import uvicorn
from opentelemetry import trace
from starlette.types import ASGIApp, Receive, Scope, Send

from rca_agent.tools import McpToolbox, http_client_factory
from vigil_service.telemetry import configure_telemetry

from .fakes import fake_mcp_server


class CaptureTraceparent:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app
        self.seen: list[str] = []

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http":
            headers = {k.decode(): v.decode() for k, v in scope["headers"]}
            if "traceparent" in headers:
                self.seen.append(headers["traceparent"])
        await self.app(scope, receive, send)


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port: int = s.getsockname()[1]
        return port


async def test_tool_call_carries_the_execute_tool_span_as_parent() -> None:
    configure_telemetry("rca-agent-test")
    srv = fake_mcp_server()
    capture = CaptureTraceparent(srv.streamable_http_app())
    port = free_port()
    server = uvicorn.Server(
        uvicorn.Config(capture, host="127.0.0.1", port=port, log_level="warning", lifespan="on")
    )
    serving = asyncio.create_task(server.serve())
    try:
        while not server.started:  # noqa: ASYNC110 - uvicorn exposes only a flag
            await asyncio.sleep(0.05)
        tracer = trace.get_tracer("test")
        with tracer.start_as_current_span("investigation") as root:
            async with McpToolbox(http_client_factory(f"http://127.0.0.1:{port}/mcp")) as tools:
                outcome = await tools.call("obs.promql_range", {"query": "up"})
        trace_id = format(root.get_span_context().trace_id, "032x")
    finally:
        server.should_exit = True
        await serving

    assert not outcome.is_error, outcome.text
    assert capture.seen, "no traceparent header reached the MCP server"
    assert all(tp.split("-")[1] == trace_id for tp in capture.seen)
    # The tool request is parented to the execute_tool span, not to the root.
    root_span_id = format(root.get_span_context().span_id, "016x")
    assert any(tp.split("-")[2] != root_span_id for tp in capture.seen)
