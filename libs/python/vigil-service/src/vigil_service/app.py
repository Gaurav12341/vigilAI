"""FastAPI app factory with /health/live and /health/ready."""

import os
from collections.abc import Awaitable, Callable

import uvicorn
from fastapi import FastAPI, Response, status

from vigil_service.logging import configure_json_logging
from vigil_service.telemetry import configure_telemetry, instrument_app

ReadinessCheck = Callable[[], Awaitable[bool]]


async def _always_ready() -> bool:
    return True


def create_app(service: str, *, ready: ReadinessCheck = _always_ready) -> FastAPI:
    """Create a FastAPI app with liveness and readiness endpoints.

    Liveness only says the process is serving requests. Readiness runs ``ready``,
    which services use to check their dependencies (Kafka, MCP server, ...).
    """
    configure_telemetry(service)
    app = FastAPI(title=service, docs_url=None, redoc_url=None)
    instrument_app(app)

    @app.get("/health/live")
    async def live() -> dict[str, str]:
        return {"status": "live", "service": service}

    @app.get("/health/ready")
    async def readiness(response: Response) -> dict[str, str]:
        if await ready():
            return {"status": "ready", "service": service}
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return {"status": "not_ready", "service": service}

    return app


def run(app: FastAPI, service: str) -> None:
    """Serve ``app`` with uvicorn. Config from env; SIGTERM triggers graceful shutdown."""
    configure_json_logging(service, os.environ.get("LOG_LEVEL", "INFO"))
    configure_telemetry(service)  # after logging setup so the OTLP log handler is kept
    uvicorn.run(
        app,
        host=os.environ.get("HOST", "0.0.0.0"),  # noqa: S104 - containers must bind all interfaces
        port=int(os.environ.get("PORT", "8000")),
        log_config=None,
        timeout_graceful_shutdown=int(os.environ.get("SHUTDOWN_TIMEOUT_SECONDS", "20")),
    )
