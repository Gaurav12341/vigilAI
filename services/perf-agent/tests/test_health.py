from fastapi.testclient import TestClient

from perf_agent.main import build_app


def test_health() -> None:
    client = TestClient(build_app())
    assert client.get("/health/live").status_code == 200
    assert client.get("/health/ready").json()["service"] == "perf-agent"
