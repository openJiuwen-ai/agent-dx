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
from .http_sse import (
    SseParser,
    business_error_event,
    public_headers,
    serialize_input,
    stream_mismatch,
    stream_truncated,
    strip_utf8_bom,
)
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
        if business.status >= 300:
            return RunResult(status="failed", error=_business_error(business.status, body), ids=ids, raw=raw)
        try:
            payload = json.loads(strip_utf8_bom(body))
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
        """Yield ``response.<type>`` events; the terminal object rides ``response.completed``.

        An ``error`` event, an unparsable frame or a stream that ends before
        the terminal event ends the stream with a ``business_error`` notice.
        """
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
        if business.status >= 300:
            body = await business.read_all(self._body_budget)
            yield business_error_event(_business_error(business.status, body))
            return
        parser = SseParser(self._body_budget)
        chunks = business.stream_bytes()

        async def frames():
            async for chunk in chunks:
                for frame in parser.feed(chunk):
                    yield frame
            for frame in parser.finish():
                yield frame

        completed = False
        try:
            async for _name, data in frames():
                if data == "[DONE]":
                    # Compat proxies append a bare [DONE] after a truncation;
                    # it only ends the loop, never counts as the terminal
                    # event, so a stream without one still reports truncated.
                    break
                events = _response_events(data)
                for event in events:
                    yield event
                if events[-1].name == "business_error":
                    return
                completed = completed or events[-1].name in _TERMINAL_EVENTS
            if not completed:
                yield stream_truncated()
        finally:
            # ``[DONE]`` and an abandoned stream both release the response.
            await chunks.aclose()


#: The event types (an event's ``name``) after which the response is over,
#: with or without a following ``[DONE]``.
_TERMINAL_EVENTS = ("response.completed", "response.incomplete", "response.failed")


def _response_events(data: str) -> list[Event]:
    """The event of one data frame; a failure ends with a ``business_error`` notice."""
    try:
        payload = json.loads(data)
    except (json.JSONDecodeError, UnicodeDecodeError):
        payload = None
    if not isinstance(payload, dict) or "type" not in payload:
        # An unparsable frame is a protocol failure, never an event to skip.
        return [stream_mismatch("Responses API event", data)]
    event_type = str(payload["type"])
    if event_type == "error":
        # A 200 stream can still report an error mid-way.
        return [
            business_error_event(
                RunError(
                    code=str(payload.get("code") or "response.error"),
                    message=str(payload.get("message") or "the stream reported an error"),
                    detail=payload,
                    outcome=OUTCOME_TERMINAL,
                )
            )
        ]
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
