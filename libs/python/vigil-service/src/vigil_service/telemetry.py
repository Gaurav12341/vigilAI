"""OpenTelemetry setup for Vigil Python services: traces, metrics and logs over OTLP/HTTP.

Export is enabled only when OTEL_EXPORTER_OTLP_ENDPOINT is set; the standard OTEL_* env vars
configure the exporters. Without it, providers still exist (spans/metrics are created and
dropped), so code paths are identical in tests and production.
"""

import logging
import os

from fastapi import FastAPI
from opentelemetry import metrics, trace
from opentelemetry._logs import set_logger_provider
from opentelemetry.exporter.otlp.proto.http._log_exporter import OTLPLogExporter
from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.sdk._logs import LoggerProvider, LoggingHandler
from opentelemetry.sdk._logs.export import BatchLogRecordProcessor
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

_configured = False


def export_enabled() -> bool:
    return bool(os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT"))


def configure_telemetry(service: str, namespace: str = "vigil") -> None:
    """Install global tracer/meter/logger providers once per process."""
    global _configured
    if _configured:
        return
    resource = Resource.create(
        {
            "service.name": service,
            "service.namespace": namespace,
            "deployment.environment.name": os.environ.get("DEPLOYMENT_ENVIRONMENT", "local"),
        }
    )

    tracer_provider = TracerProvider(resource=resource)
    readers = []
    if export_enabled():
        tracer_provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
        readers.append(PeriodicExportingMetricReader(OTLPMetricExporter()))
    trace.set_tracer_provider(tracer_provider)
    metrics.set_meter_provider(MeterProvider(resource=resource, metric_readers=readers))

    if export_enabled():
        logger_provider = LoggerProvider(resource=resource)
        logger_provider.add_log_record_processor(BatchLogRecordProcessor(OTLPLogExporter()))
        set_logger_provider(logger_provider)
        logging.getLogger().addHandler(LoggingHandler(logger_provider=logger_provider))

    _configured = True


def instrument_app(app: FastAPI) -> None:
    """Trace incoming requests, except health probes."""
    FastAPIInstrumentor.instrument_app(app, excluded_urls="health/live,health/ready")
