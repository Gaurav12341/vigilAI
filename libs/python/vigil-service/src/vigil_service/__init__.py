"""Shared scaffolding for Vigil Python services (CLAUDE.md §14)."""

from vigil_service.app import ReadinessCheck, create_app, run
from vigil_service.logging import configure_json_logging
from vigil_service.telemetry import configure_telemetry

__all__ = ["ReadinessCheck", "configure_json_logging", "configure_telemetry", "create_app", "run"]
