# syntax=docker/dockerfile:1
# Build context: repository root.  docker build -f services/rca-agent/Dockerfile .
FROM python:3.13.17-slim-trixie AS build
COPY --from=ghcr.io/astral-sh/uv:0.13.8 /uv /usr/local/bin/uv
ENV UV_LINK_MODE=copy UV_COMPILE_BYTECODE=1 UV_PYTHON_DOWNLOADS=never UV_PROJECT_ENVIRONMENT=/app/.venv
WORKDIR /src
# Workspace metadata first (layer cache), then sources. Only rca-agent and its workspace deps.
COPY pyproject.toml uv.lock ./
COPY contracts/generated/python/ contracts/generated/python/
COPY libs/python/ libs/python/
COPY services/rca-agent/ services/rca-agent/
COPY services/perf-agent/pyproject.toml services/perf-agent/
COPY evals/pyproject.toml evals/
RUN mkdir -p services/perf-agent/src/perf_agent evals/src/vigil_eval \
 && uv sync --frozen --no-dev --no-editable --package rca-agent

FROM python:3.13.17-slim-trixie
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin vigil
WORKDIR /app
COPY --from=build /app/.venv /app/.venv
ENV PATH=/app/.venv/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    OTEL_INSTRUMENTATION_A2A_SDK_ENABLED=false \
    PORT=8001
USER 10001
EXPOSE 8001
HEALTHCHECK --interval=10s --timeout=3s --retries=5 \
  CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8001/health/ready', timeout=2)"]
CMD ["rca-agent"]
