"""rca-agent configuration from environment variables."""

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    mcp_url: str
    llm_base_url: str
    llm_api_key: str
    llm_model: str
    llm_timeout_seconds: float
    confidence_threshold: float
    public_url: str

    @staticmethod
    def from_env() -> "Settings":
        return Settings(
            mcp_url=os.environ.get("MCP_URL", "http://localhost:8003/mcp"),
            llm_base_url=os.environ.get("LLM_BASE_URL", "http://localhost:4000").rstrip("/"),
            llm_api_key=os.environ.get("LLM_API_KEY", ""),
            # LiteLLM model group with provider failover (deploy/litellm/config.yaml).
            llm_model=os.environ.get("LLM_MODEL", "vigil-default"),
            llm_timeout_seconds=float(os.environ.get("LLM_TIMEOUT_SECONDS", "90")),
            confidence_threshold=float(os.environ.get("RCA_CONFIDENCE_THRESHOLD", "0.85")),
            public_url=os.environ.get("PUBLIC_URL", "http://localhost:8001"),
        )
