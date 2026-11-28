from fastapi.testclient import TestClient

from vigil_service import create_app


def test_live_and_ready() -> None:
    client = TestClient(create_app("svc"))
    assert client.get("/health/live").json() == {"status": "live", "service": "svc"}
    assert client.get("/health/ready").status_code == 200


def test_not_ready_returns_503() -> None:
    async def not_ready() -> bool:
        return False

    client = TestClient(create_app("svc", ready=not_ready))
    resp = client.get("/health/ready")
    assert resp.status_code == 503
    assert resp.json()["status"] == "not_ready"


def test_requests_are_traced_but_health_probes_are_not() -> None:
    from opentelemetry import trace
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

    exporter = InMemorySpanExporter()
    provider = trace.get_tracer_provider()
    assert isinstance(provider, TracerProvider)
    provider.add_span_processor(SimpleSpanProcessor(exporter))

    app = create_app("svc")

    @app.get("/work")
    async def work() -> dict[str, bool]:
        return {"ok": True}

    client = TestClient(app)
    client.get("/health/live")
    client.get("/work")

    routes = {
        str(s.attributes["http.route"])
        for s in exporter.get_finished_spans()
        if s.attributes and "http.route" in s.attributes
    }
    assert "/work" in routes
    assert not any(r.startswith("/health") for r in routes)
