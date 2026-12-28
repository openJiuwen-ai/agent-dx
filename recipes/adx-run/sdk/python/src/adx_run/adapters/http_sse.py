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
#: The byte-order mark the SSE grammar and RFC 8259 allow at the very start.
_UTF8_BOM = b"\xef\xbb\xbf"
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
            return _platform_failure(business, platform_error, request.request_id)
        body = await business.read_all(self._body_budget)
        raw = RawResponse(status=business.status, headers=public_headers(business), body=body)
        ids = CorrelationIds(
            binding_id=business.binding_id,
            trace_id=business.trace_id,
            invocation_id=request.request_id,
        )
        if business.status >= 300:
            # Redirects are followed by no one here (the client never
            # follows them), so an unexpected 3xx is a failure signal like a
            # 4xx/5xx, never HTML to stream as output.
            return RunResult(
                status="failed",
                error=_business_failure(business.status),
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
        """Stream SSE ``data`` frames as ``delta`` events.

        A plain body yields one event; a failed business status ends the
        stream with a ``business_error`` notice instead of streaming the error
        body as output.
        """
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
        if business.status >= 300:
            # A business failure (an unexpected 3xx included) is a failure
            # signal, never streamed as output (the same ``business_error``
            # notice as the OpenAI adapters).
            await business.aclose()
            yield business_error_event(_business_failure(business.status))
            return
        # The media type only: parameters after ``;`` and any case variant of
        # the name must not change the routing (and ``text/event-stream+xml``
        # is not an event stream).
        media_type = business.headers.get("content-type", "").split(";", 1)[0].strip().lower()
        if media_type == _SSE_CONTENT_TYPE:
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


def _business_failure(status: int) -> RunError:
    return RunError(code=f"http_{status}", message="business request failed", outcome=OUTCOME_TERMINAL)


def business_error_event(error: RunError) -> Event:
    """A stream's failure signal: the ``business_error`` notice that ends it."""
    return Event(kind="notice", name="business_error", data=error.to_json())


def stream_mismatch(what: str, data: str) -> Event:
    """A stream frame that is not a ``what`` event: a protocol failure, not a skipped frame."""
    return business_error_event(
        RunError(
            code="protocol_mismatch",
            message=f"the stream carried a frame that is not a {what}",
            detail=data,
            outcome=OUTCOME_TERMINAL,
        )
    )


def stream_truncated() -> Event:
    """A stream that ended before the protocol's terminal marker."""
    return business_error_event(
        RunError(
            code="stream_truncated",
            message="the stream ended before the response was complete",
            outcome=OUTCOME_TERMINAL,
        )
    )


def _platform_failure(business: BusinessResponse, platform_error, request_id: str | None) -> RunResult:
    error = RunError.from_platform(platform_error)
    if getattr(platform_error, "kind", "") == "outcome_unknown":
        return RunResult(
            status="outcome_unknown",
            error=error,
            ids=CorrelationIds(
                binding_id=getattr(platform_error, "binding_id", None) or business.binding_id,
                trace_id=business.trace_id,
                invocation_id=request_id,
            ),
            metadata={"platform_error": platform_error},
        )
    return RunResult(
        status="failed",
        error=error,
        ids=CorrelationIds(
            binding_id=business.binding_id, trace_id=business.trace_id, invocation_id=request_id
        ),
        metadata={"platform_error": platform_error},
    )


def serialize_input(input_value: object, headers: dict[str, str]) -> bytes | None:
    if input_value is None:
        return None
    if isinstance(input_value, bytes):
        _set_content_type(headers, "application/octet-stream", own=False)
        return input_value
    if isinstance(input_value, str):
        _set_content_type(headers, "text/plain", own=False)
        return input_value.encode("utf-8")
    _set_content_type(headers, "application/json", own=True)
    return json.dumps(input_value).encode("utf-8")


def _set_content_type(headers: dict[str, str], value: str, *, own: bool) -> None:
    """One content type on the wire, whatever case the caller spelled it in.

    For bytes and text the caller's own type (any case variant) wins — the
    body is passed through untouched. For a JSON body the adapter serializes
    it, so its type replaces the caller's instead of riding next to it.
    """
    existing = [key for key in headers if key.lower() == "content-type"]
    if existing and not own:
        return
    for key in existing:
        del headers[key]
    headers["content-type"] = value


def strip_utf8_bom(body: bytes) -> bytes:
    """Drop one leading UTF-8 BOM; RFC 8259 lets a JSON parser ignore it."""
    return body[3:] if body.startswith(_UTF8_BOM) else body


def _parse_output(body: bytes) -> tuple[object, str | None]:
    if not body:
        return None, None
    try:
        return json.loads(strip_utf8_bom(body)), None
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
        #: One U+FEFF may precede the stream (SSE grammar); it is dropped
        #: once the first bytes decide whether it is there.
        self._bom_pending = True

    def feed(self, chunk: bytes):
        """Feed one chunk; yields ``(event_name, data_text)`` frames."""
        if self._bom_pending and (chunk or self._buffer):
            # One U+FEFF may precede the stream (SSE grammar); buffer the
            # start until the bytes decide whether it is there, then let the
            # settled bytes flow as the chunk.
            self._buffer += chunk
            if self._buffer.startswith(_UTF8_BOM):
                self._buffer = self._buffer[3:]
                self._bom_pending = False
            elif len(self._buffer) >= 3:
                self._bom_pending = False
            if self._bom_pending:
                return
            chunk, self._buffer = self._buffer, b""
            if not chunk:
                return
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
