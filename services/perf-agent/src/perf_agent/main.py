"""perf-agent entrypoint. Phase 0: health endpoints only; the agent loop lands in a later phase."""

import os

from fastapi import FastAPI

from vigil_service import create_app, run

SERVICE = "perf-agent"


def build_app() -> FastAPI:
    return create_app(SERVICE)


def main() -> None:
    os.environ.setdefault("PORT", "8002")
    run(build_app(), SERVICE)


if __name__ == "__main__":
    main()
