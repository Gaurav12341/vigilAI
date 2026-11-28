"""rca-agent entrypoint: FastAPI app with health endpoints + an A2A v1 server (JSON-RPC at /a2a)."""

import os
from contextlib import AbstractAsyncContextManager

from a2a.server.request_handlers import DefaultRequestHandlerV2
from a2a.server.routes import (
    add_a2a_routes_to_fastapi,
    create_agent_card_routes,
    create_jsonrpc_routes,
)
from a2a.server.tasks import InMemoryTaskStore
from a2a.types.a2a_pb2 import AgentCapabilities, AgentCard, AgentInterface, AgentSkill
from fastapi import FastAPI

from rca_agent.config import Settings
from rca_agent.executor import RcaAgentExecutor, ToolboxFactory
from rca_agent.llm import LiteLlmClient, LlmClient
from rca_agent.tools import McpToolbox, http_client_factory
from vigil_service import create_app, run

SERVICE = "rca-agent"
A2A_PATH = "/a2a"


def agent_card(public_url: str) -> AgentCard:
    return AgentCard(
        name=SERVICE,
        description="Vigil incident RCA agent: investigates an alert with read-only observability "
        "tools (MCP) and returns a structured Diagnosis.",
        version="0.3.0",
        supported_interfaces=[
            AgentInterface(
                url=public_url.rstrip("/") + A2A_PATH,
                protocol_binding="JSONRPC",
                protocol_version="1.0",
            )
        ],
        capabilities=AgentCapabilities(streaming=False),
        default_input_modes=["application/json"],
        default_output_modes=["application/json"],
        skills=[
            AgentSkill(
                id="incident-rca",
                name="Incident root-cause analysis",
                description="Input: InvestigationRequest (data part). "
                "Output: AgentStep artifacts and a Diagnosis artifact.",
                tags=["rca", "observability", "kubernetes", "kafka"],
            )
        ],
    )


def build_app(
    settings: Settings | None = None,
    llm: LlmClient | None = None,
    toolbox: ToolboxFactory | None = None,
) -> FastAPI:
    settings = settings or Settings.from_env()
    if llm is None:
        llm = LiteLlmClient(
            settings.llm_base_url,
            settings.llm_api_key,
            settings.llm_model,
            settings.llm_timeout_seconds,
        )
    if toolbox is None:
        factory = http_client_factory(settings.mcp_url)

        def toolbox() -> AbstractAsyncContextManager[McpToolbox]:
            return McpToolbox(factory)

    card = agent_card(settings.public_url)
    executor = RcaAgentExecutor(llm, toolbox, settings.confidence_threshold)
    # In-memory task store: an rca-agent restart loses running tasks; the orchestrator detects
    # TaskNotFound and re-sends (steps already recorded are kept). Durable store: later phase.
    handler = DefaultRequestHandlerV2(
        agent_executor=executor, task_store=InMemoryTaskStore(), agent_card=card
    )

    app = create_app(SERVICE)
    add_a2a_routes_to_fastapi(
        app,
        agent_card_routes=create_agent_card_routes(card),
        jsonrpc_routes=create_jsonrpc_routes(handler, A2A_PATH),
    )
    return app


def main() -> None:
    os.environ.setdefault("PORT", "8001")
    run(build_app(), SERVICE)


if __name__ == "__main__":
    main()
