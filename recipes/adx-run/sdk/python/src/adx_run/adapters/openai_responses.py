"""OpenAI Responses API adapter (lifecycle events, usage, SSE).

Typed lifecycle events map to ``Event(kind="response.<type>")``; terminal
output is the final ``response`` object, usage from its ``usage`` field.
"""

from __future__ import annotations

import json
from typing import AsyncIterator

from ..errors import PlanValidationError
from ..results import (
    OUTCOME_TERMINAL,
    CorrelationIds,
    Event,
    RawResponse,
    RunError,
    RunResult,
    UsageMetrics,
)
from . import AdapterCapabilities, AdapterRequest, HarnessAdapter
from .http_sse import SseParser, public_headers, serialize_input
from .openai_chat import _business_error

_DEFAULT_BODY_BUDGET = 4 * 1024 * 1024
_RESPONSES_DEFAULT_PATH = "/v1/responses"


class OpenAiResponsesAdapter(HarnessAdapter):
    """Responses API: one request, typed lifecycle events, final response object."""

    name = "openai_responses"
    capabilities = AdapterCapabilities(streaming=True, transports=("http",))

    def __init__(self, *, path: str = _RESPONSES_DEFAULT_PATH, body_budget: int = _DEFAULT_BODY_BUDGET) -> None:
        self._path = path
        self._body_budget = body_budget

    def set_body_budget(self, budget: int) -> None:
        self._body_budget = budget

    def validate_request(self, request: AdapterRequest) -> None:
        if isinstance(request.input, dict) and "input" not in request.input:
            raise PlanValidationError("openai_responses input must be a Responses body with 'input'")

    async def invoke(self, transport, request: AdapterRequest) -> RunResult:
        self.validate_request(request)
        path = request.path if request.path != "/" else self._path
        headers = dict(request.headers)
        content = serialize_input(request.input, headers)
        business = await transport.business_request(
            "POST", path, headers=headers or None, content=content, query=list(request.query)
        )
        platform_error = await business.platform_error()
        if platform_error is not None:
            status = "outcome_unknown" if getattr(platform_error, "kind", "") == "outcome_unknown" else "failed"
            return RunResult(
                status=status,
                error=RunError.from_platform(platform_error),
                ids=CorrelationIds(
                    binding_id=getattr(platform_error, "binding_id", None) or business.binding_id,
                    trace_id=business.trace_id,
                    invocation_id=request.request_id,
                ),
                metadata={"platform_error": platform_error},
            )
        body = await business.read_all(self._body_budget)
        ids = CorrelationIds(
            binding_id=business.binding_id, trace_id=business.trace_id, invocation_id=request.request_id
        )
        raw = RawResponse(status=business.status, headers=public_headers(business), body=body)
        if business.status >= 400:
            return RunResult(status="failed", error=_business_error(business.status, body), ids=ids, raw=raw)
        try:
            payload = json.loads(body)
        except (json.JSONDecodeError, UnicodeDecodeError):
            return _mismatch(body, ids, raw)
        if not isinstance(payload, dict) or "id" not in payload or "object" not in payload:
            return _mismatch(body, ids, raw)
        usage = UsageMetrics.from_openai(payload.get("usage"))
        state = payload.get("status")
        if state is not None and state != "completed":
            # An unfinished Responses object is a business failure, never a
            # success with partial output. ``status`` is optional in the
            # schema, so an object that omits it is not evidence of failure.
            detail = payload.get("error") if state == "failed" else payload.get("incomplete_details")
            reason = None
            if isinstance(detail, dict):
                reason = detail.get("message") or detail.get("reason")
            return RunResult(
                status="failed",
                output=payload,
                error=RunError(
                    code=f"response.{state}",
                    message=str(reason or f"response status {state!r}"),
                    detail=detail,
                    outcome=OUTCOME_TERMINAL,
                ),
                usage=usage,
                ids=ids,
                raw=raw,
            )
        return RunResult(
            status="succeeded",
            output=payload,
            usage=usage,
            ids=ids,
            raw=raw,
            metadata={"model": payload.get("model")} if payload.get("model") else {},
        )

    async def stream(self, transport, request: AdapterRequest) -> AsyncIterator[Event]:
        """Yield ``response.<type>`` events; the terminal object rides ``response.completed``."""
        self.validate_request(request)
        path = request.path if request.path != "/" else self._path
        headers = dict(request.headers)
        payload = request.input
        if isinstance(payload, dict):
            payload = {**payload, "stream": True}
        content = serialize_input(payload, headers)
        business = await transport.business_request(
            "POST", path, headers=headers or None, content=content, query=list(request.query)
        )
        platform_error = await business.platform_error()
        if platform_error is not None:
            yield Event(kind="notice", name="platform_error", data=platform_error.kind)
            return
        if business.status >= 400:
            body = await business.read_all(self._body_budget)
            yield Event(kind="notice", name="business_error", data=_business_error(business.status, body).to_json())
            return
        parser = SseParser(self._body_budget)
        chunks = business.stream_bytes()
        try:
            async for chunk in chunks:
                for _name, data in parser.feed(chunk):
                    if data == "[DONE]":
                        return
                    for event in _response_events(data):
                        yield event
            for _name, data in parser.finish():
                if data == "[DONE]":
                    continue
                for event in _response_events(data):
                    yield event
        finally:
            # ``[DONE]`` and an abandoned stream both release the response.
            await chunks.aclose()


def _response_events(data: str) -> list[Event]:
    try:
        payload = json.loads(data)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return [Event(kind="notice", name="event_parse_error", data=data)]
    if not isinstance(payload, dict) or "type" not in payload:
        return [Event(kind="notice", name="event_parse_error", data=data)]
    event_type = str(payload["type"])
    return [Event(kind=f"response.{event_type}", name=event_type, data=payload)]


def _mismatch(body: bytes, ids: CorrelationIds, raw: RawResponse) -> RunResult:
    return RunResult(
        status="failed",
        error=RunError(
            code="protocol_mismatch",
            message="response is not a Responses API object",
            outcome=OUTCOME_TERMINAL,
        ),
        ids=ids,
        raw=raw,
        output=body.decode("utf-8", "replace"),
    )
