"""Shared scaffolding for Vigil Python services (CLAUDE.md §14)."""

from vigil_service.app import ReadinessCheck, create_app, run
from vigil_service.logging import configure_json_logging

__all__ = ["ReadinessCheck", "configure_json_logging", "create_app", "run"]
