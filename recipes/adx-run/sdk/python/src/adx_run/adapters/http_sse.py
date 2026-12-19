"""Baseline adapter: any JSON or text response, optional SSE.

Fail-safe raw forwarding: the business body passes untouched (platform
identity still applies), no business semantics assumed. SSE frames
(``text/event-stream``) surface as ``delta`` events uninterpreted.
"""

from __future__ import annotations

import json
from typing import AsyncIterator

from ..errors import ResponseLimitExceededError
from ..results import OUTCOME_TERMINAL, CorrelationIds, Event, RawResponse, RunError, RunResult
from ..transport import BusinessResponse
from . import AdapterCapabilities, AdapterRequest, HarnessAdapter

__all__ = [
    "HttpSseAdapter",
    "SseParser",
    "public_headers",
    "serialize_input",
]

_SSE_CONTENT_TYPE = "text/event-stream"
_DEFAULT_BODY_BUDGET = 4 * 1024 * 1024


class HttpSseAdapter(HarnessAdapter):
    """Generic JSON/SSE adapter; the default when no protocol is declared."""

    name = "http_sse"
    capabilities = AdapterCapabilities(streaming=True, transports=("http",))

    def __init__(self, *, body_budget: int = _DEFAULT_BODY_BUDGET) -> None:
        self._body_budget = body_budget

    def set_body_budget(self, budget: int) -> None:
        self._body_budget = budget

    async def invoke(self, transport, request: AdapterRequest) -> RunResult:
        headers = dict(request.headers)
        content = serialize_input(request.input, headers)
        business = await transport.business_request(
            "POST" if content is not None else "GET",
            request.path,
            headers=headers or None,
            content=content,
            query=list(request.query),
        )
        platform_error = await business.platform_error()
        if platform_error is not None:
            return _platform_failure(business, platform_error)
        body = await business.read_all(self._body_budget)
        raw = RawResponse(status=business.status, headers=public_headers(business), body=body)
        ids = CorrelationIds(
            binding_id=business.binding_id,
            trace_id=business.trace_id,
            invocation_id=request.request_id,
        )
        if business.status >= 400:
            return RunResult(
                status="failed",
                error=RunError(
                    code=f"http_{business.status}",
                    message="business request failed",
                    outcome=OUTCOME_TERMINAL,
                ),
                ids=ids,
                raw=raw,
                output=_try_json(body),
            )
        output, parse_error = _parse_output(body)
        if parse_error is not None:
            # Raw mode: the body is the output; never fail on unknown shapes.
            return RunResult(status="succeeded", output=body.decode("utf-8", "replace"), ids=ids, raw=raw)
        return RunResult(status="succeeded", output=output, ids=ids, raw=raw)

    async def stream(self, transport, request: AdapterRequest) -> AsyncIterator[Event]:
        """Stream SSE ``data`` frames as ``delta`` events; a plain body yields one event."""
        headers = dict(request.headers)
        content = serialize_input(request.input, headers)
        business = await transport.business_request(
            "POST" if content is not None else "GET",
            request.path,
            headers=headers or None,
            content=content,
            query=list(request.query),
        )
        platform_error = await business.platform_error()
        if platform_error is not None:
            yield Event(kind="notice", name="platform_error", data=platform_error.kind)
            return
        content_type = business.headers.get("content-type", "")
        if content_type.startswith(_SSE_CONTENT_TYPE):
            frames = _sse_frames(business, self._body_budget)
            try:
                async for name, data in frames:
                    yield Event(kind="delta", name=name, data=data)
            finally:
                # A consumer that stops early closes the frames, which closes
                # the response underneath.
                await frames.aclose()
            return
        body = await business.read_all(self._body_budget)
        yield Event(kind="delta", data=_try_json(body))


def _platform_failure(business: BusinessResponse, platform_error) -> RunResult:
    error = RunError.from_platform(platform_error)
    if getattr(platform_error, "kind", "") == "outcome_unknown":
        return RunResult(
            status="outcome_unknown",
            error=error,
            ids=CorrelationIds(
                binding_id=getattr(platform_error, "binding_id", None) or business.binding_id,
                trace_id=business.trace_id,
            ),
            metadata={"platform_error": platform_error},
        )
    return RunResult(
        status="failed",
        error=error,
        ids=CorrelationIds(binding_id=business.binding_id, trace_id=business.trace_id),
        metadata={"platform_error": platform_error},
    )


def serialize_input(input_value: object, headers: dict[str, str]) -> bytes | None:
    if input_value is None:
        return None
    if isinstance(input_value, bytes):
        headers.setdefault("content-type", "application/octet-stream")
        return input_value
    if isinstance(input_value, str):
        headers.setdefault("content-type", "text/plain")
        return input_value.encode("utf-8")
    headers.setdefault("content-type", "application/json")
    return json.dumps(input_value).encode("utf-8")


def _parse_output(body: bytes) -> tuple[object, str | None]:
    if not body:
        return None, None
    try:
        return json.loads(body), None
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None, "not-json"


def _try_json(body: bytes) -> object:
    value, _ = _parse_output(body)
    return value if value is not None else body.decode("utf-8", "replace")


def public_headers(business: BusinessResponse) -> dict[str, str]:
    return {
        key: value
        for key, value in business.headers.items()
        if key.lower() not in ("x-adx-binding-id", "x-trace-id")
    }


class SseParser:
    """Incremental SSE frame parser (``event:``, ``data:``, blank dispatch)."""

    def __init__(self, budget: int) -> None:
        self._budget = budget
        self._buffer = b""
        self._event_name: str | None = None
        self._data: list[bytes] = []
        self._total = 0

    def feed(self, chunk: bytes):
        """Feed one chunk; yields ``(event_name, data_text)`` frames."""
        self._total += len(chunk)
        if self._total > self._budget:
            raise ResponseLimitExceededError(f"SSE stream exceeded the {self._budget}-byte budget")
        self._buffer += chunk
        while b"\n" in self._buffer:
            line, self._buffer = self._buffer.split(b"\n", 1)
            frame = self._line(line)
            if frame is not None:
                yield frame

    def finish(self):
        """Flush a trailing partial line without a newline terminator."""
        if self._buffer:
            frame = self._line(self._buffer)
            self._buffer = b""
            if frame is not None:
                yield frame
        # A stream ending without a blank line still dispatches pending data.
        if self._data or self._event_name is not None:
            frame = self._dispatch()
            if frame is not None:
                yield frame

    def _line(self, line: bytes):
        if line.endswith(b"\r"):
            line = line[:-1]
        if not line:
            return self._dispatch()
        if line.startswith(b":"):
            return None  # comment
        field, separator, value = line.partition(b":")
        value = value[1:] if value.startswith(b" ") else value
        if field == b"event":
            self._event_name = value.decode("utf-8", "replace")
            return None
        if field == b"data":
            self._data.append(value)
            return None
        return None  # id/retry/unknown fields are ignored

    def _dispatch(self):
        if not self._data:
            self._event_name = None
            return None
        data = b"\n".join(self._data).decode("utf-8", "replace")
        name = self._event_name
        self._data = []
        self._event_name = None
        return name, data


async def _sse_frames(business: BusinessResponse, budget: int) -> AsyncIterator[tuple[str | None, str]]:
    """Parse SSE frames incrementally under a byte budget."""
    parser = SseParser(budget)
    chunks = business.stream_bytes()
    try:
        async for chunk in chunks:
            for frame in parser.feed(chunk):
                yield frame
        for frame in parser.finish():
            yield frame
    finally:
        await chunks.aclose()
