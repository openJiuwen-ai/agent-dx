"""OpenAI Chat Completions adapter (plain and SSE streaming).

Usage extracted when the protocol reports it; missing ``usage`` stays
*unknown*, never zero. Protocol mismatch → failed result with structured
error (raw body kept), never an exception or silent fallback.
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

_SSE_CONTENT_TYPE = "text/event-stream"
_DEFAULT_BODY_BUDGET = 4 * 1024 * 1024
_CHAT_DEFAULT_PATH = "/v1/chat/completions"


class OpenAiChatAdapter(HarnessAdapter):
    """Chat Completions: messages in, assistant message and usage out."""

    name = "openai_chat"
    capabilities = AdapterCapabilities(streaming=True, transports=("http",))

    def __init__(self, *, path: str = _CHAT_DEFAULT_PATH, body_budget: int = _DEFAULT_BODY_BUDGET) -> None:
        self._path = path
        self._body_budget = body_budget

    def set_body_budget(self, budget: int) -> None:
        self._body_budget = budget

    def validate_request(self, request: AdapterRequest) -> None:
        if isinstance(request.input, dict) and "messages" not in request.input:
            raise PlanValidationError("openai_chat input must be a Chat Completions body with 'messages'")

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
            return _openai_platform_failure(business, platform_error, request.request_id)
        body = await business.read_all(self._body_budget)
        ids = CorrelationIds(
            binding_id=business.binding_id, trace_id=business.trace_id, invocation_id=request.request_id
        )
        raw = RawResponse(status=business.status, headers=public_headers(business), body=body)
        if business.status >= 300:
            return RunResult(
                status="failed",
                error=_business_error(business.status, body),
                ids=ids,
                raw=raw,
            )
        return _chat_result(body, ids, raw)

    async def stream(self, transport, request: AdapterRequest) -> AsyncIterator[Event]:
        """Yield ``chunk`` events for each SSE delta; ``usage`` rides the last chunk.

        An error frame, an unparsable frame or a stream that ends before the
        turn is complete ends the stream with a ``business_error`` notice.
        """
        self.validate_request(request)
        path = request.path if request.path != "/" else self._path
        headers = dict(request.headers)
        payload = dict(request.input) if isinstance(request.input, dict) else request.input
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

        # The turn is complete at ``[DONE]`` or at a chunk carrying a
        # ``finish_reason``: servers that omit ``[DONE]`` still report one.
        completed = False
        try:
            async for _name, data in frames():
                if data == "[DONE]":
                    return
                events = _chunk_events(data, request.request_id)
                for event in events:
                    yield event
                if events[-1].name == "business_error":
                    return
                completed = completed or _finished(events)
            if not completed:
                yield stream_truncated()
        finally:
            # ``[DONE]`` and an abandoned stream both release the response.
            await chunks.aclose()


def _chat_result(body: bytes, ids: CorrelationIds, raw: RawResponse) -> RunResult:
    try:
        payload = json.loads(strip_utf8_bom(body))
    except (json.JSONDecodeError, UnicodeDecodeError):
        return RunResult(
            status="failed",
            error=RunError(
                code="protocol_mismatch",
                message="response is not a Chat Completions object",
                outcome=OUTCOME_TERMINAL,
            ),
            ids=ids,
            raw=raw,
            output=body.decode("utf-8", "replace"),
        )
    if not isinstance(payload, dict) or "choices" not in payload:
        return RunResult(
            status="failed",
            error=RunError(
                code="protocol_mismatch",
                message="response has no 'choices' array",
                outcome=OUTCOME_TERMINAL,
            ),
            ids=ids,
            raw=raw,
            output=payload,
        )
    choices = payload.get("choices")
    if not isinstance(choices, list) or not choices or not isinstance(choices[0], dict):
        return RunResult(
            status="failed",
            error=RunError(
                code="protocol_mismatch",
                message="response has no Chat Completions choice object",
                outcome=OUTCOME_TERMINAL,
            ),
            ids=ids,
            raw=raw,
            output=payload,
        )
    message = choices[0].get("message")
    usage = UsageMetrics.from_openai(payload.get("usage"))
    return RunResult(
        status="succeeded",
        output=message,
        usage=usage,
        ids=ids,
        raw=raw,
        metadata={"model": payload.get("model")} if payload.get("model") else {},
    )


def _chunk_events(data: str, request_id: str | None) -> list[Event]:
    """The events of one data frame; a failure ends with a ``business_error`` notice."""
    try:
        payload = json.loads(data)
    except (json.JSONDecodeError, UnicodeDecodeError):
        payload = None
    if not isinstance(payload, dict):
        # An unparsable frame is a protocol failure, never a chunk to skip.
        return [stream_mismatch("Chat Completions chunk", data)]
    if isinstance(payload.get("error"), dict):
        # A 200 stream can still report an error mid-way.
        error = payload["error"]
        return [
            business_error_event(
                RunError(
                    code=str(error.get("code") or "stream_error"),
                    message=str(error.get("message") or "the stream reported an error"),
                    detail=error,
                    outcome=OUTCOME_TERMINAL,
                )
            )
        ]
    event = Event(kind="chunk", data=payload, name=None)
    if request_id and payload.get("id"):
        return [event, Event(kind="notice", name="request_id", data=str(payload.get("id")))]
    return [event]


def _finished(events: list[Event]) -> bool:
    """Whether a chunk carries a ``finish_reason``: the turn ended at it."""
    for event in events:
        if event.kind != "chunk" or not isinstance(event.data, dict):
            continue
        for choice in event.data.get("choices", []):
            if isinstance(choice, dict) and choice.get("finish_reason") is not None:
                return True
    return False


def _business_error(status: int, body: bytes) -> RunError:
    try:
        payload = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return RunError(
            code=f"http_{status}", message="business request failed", outcome=OUTCOME_TERMINAL
        )
    if isinstance(payload, dict) and isinstance(payload.get("error"), dict):
        error = payload["error"]
        return RunError(
            code=str(error.get("code") or f"http_{status}"),
            message=str(error.get("message") or "business request failed"),
            detail=error.get("param"),
            outcome=OUTCOME_TERMINAL,
        )
    return RunError(
        code=f"http_{status}", message="business request failed", detail=payload, outcome=OUTCOME_TERMINAL
    )


def _openai_platform_failure(business, platform_error, request_id: str | None) -> RunResult:
    error = RunError.from_platform(platform_error)
    ids = CorrelationIds(
        binding_id=getattr(platform_error, "binding_id", None) or business.binding_id,
        trace_id=business.trace_id,
        invocation_id=request_id,
    )
    status = "outcome_unknown" if getattr(platform_error, "kind", "") == "outcome_unknown" else "failed"
    return RunResult(status=status, error=error, ids=ids, metadata={"platform_error": platform_error})
