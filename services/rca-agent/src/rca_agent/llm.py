"""LLM access through the LiteLLM proxy (OpenAI-compatible chat completions).

Every call is a ``chat {model}`` CLIENT span with the OpenTelemetry GenAI semantic
conventions (gen_ai.operation.name, gen_ai.request.model, gen_ai.usage.*). The HTTP request
itself is traced by the httpx instrumentation, so the trace continues into LiteLLM.
"""

import json
from dataclasses import dataclass
from typing import Any, Protocol

import httpx
from opentelemetry import trace
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.trace import SpanKind, Status, StatusCode

_tracer = trace.get_tracer("rca_agent.llm")


@dataclass(frozen=True)
class LlmReply:
    content: str
    model: str
    input_tokens: int
    output_tokens: int
    finish_reason: str | None = None

    @property
    def total_tokens(self) -> int:
        return self.input_tokens + self.output_tokens


class LlmError(RuntimeError):
    """The LLM gateway failed or returned something unusable."""


class LlmClient(Protocol):
    async def chat(self, messages: list[dict[str, str]], *, json_mode: bool = True) -> LlmReply: ...


class LiteLlmClient:
    """Chat completions against the LiteLLM proxy. Temperature 0 for reproducible evals."""

    def __init__(self, base_url: str, api_key: str, model: str, timeout_seconds: float) -> None:
        self._model = model
        self._http = httpx.AsyncClient(
            base_url=base_url,
            timeout=httpx.Timeout(timeout_seconds, connect=5.0),
            headers={"Authorization": f"Bearer {api_key}"} if api_key else {},
        )
        HTTPXClientInstrumentor.instrument_client(self._http)

    async def aclose(self) -> None:
        await self._http.aclose()

    async def chat(self, messages: list[dict[str, str]], *, json_mode: bool = True) -> LlmReply:
        body: dict[str, Any] = {"model": self._model, "messages": messages, "temperature": 0}
        if json_mode:
            body["response_format"] = {"type": "json_object"}
        with _tracer.start_as_current_span(f"chat {self._model}", kind=SpanKind.CLIENT) as span:
            span.set_attribute("gen_ai.operation.name", "chat")
            span.set_attribute("gen_ai.provider.name", "litellm")
            span.set_attribute("gen_ai.request.model", self._model)
            span.set_attribute("gen_ai.request.temperature", 0.0)
            try:
                response = await self._http.post("/v1/chat/completions", json=body)
            except httpx.HTTPError as e:
                span.set_status(Status(StatusCode.ERROR, type(e).__name__))
                raise LlmError(f"LLM gateway unreachable: {type(e).__name__}") from e
            if response.status_code >= 400:
                span.set_status(Status(StatusCode.ERROR, f"HTTP {response.status_code}"))
                raise LlmError(
                    f"LLM gateway returned HTTP {response.status_code}: {response.text[:300]}"
                )
            reply = _parse(response.json(), self._model)
            span.set_attribute("gen_ai.response.model", reply.model)
            span.set_attribute("gen_ai.usage.input_tokens", reply.input_tokens)
            span.set_attribute("gen_ai.usage.output_tokens", reply.output_tokens)
            if reply.finish_reason:
                span.set_attribute("gen_ai.response.finish_reasons", [reply.finish_reason])
            return reply


def _parse(data: dict[str, Any], requested_model: str) -> LlmReply:
    try:
        choice = data["choices"][0]
        content = choice["message"].get("content") or ""
    except (KeyError, IndexError, TypeError) as e:
        raise LlmError(f"unexpected LLM response shape: {json.dumps(data)[:300]}") from e
    usage = data.get("usage") or {}
    return LlmReply(
        content=content,
        model=str(data.get("model") or requested_model),
        input_tokens=int(usage.get("prompt_tokens") or 0),
        output_tokens=int(usage.get("completion_tokens") or 0),
        finish_reason=choice.get("finish_reason"),
    )


def parse_json_object(text: str) -> dict[str, Any]:
    """Parse the model's JSON answer; tolerate a fenced block or leading prose."""
    s = text.strip()
    if s.startswith("```"):
        s = s.split("\n", 1)[1] if "\n" in s else s
        s = s.rsplit("```", 1)[0]
    start, end = s.find("{"), s.rfind("}")
    if start < 0 or end <= start:
        raise LlmError("LLM answer contained no JSON object")
    try:
        value = json.loads(s[start : end + 1])
    except json.JSONDecodeError as e:
        raise LlmError(f"LLM answer was not valid JSON: {e.msg}") from e
    if not isinstance(value, dict):
        raise LlmError("LLM answer was not a JSON object")
    return value
