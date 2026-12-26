"""Two-layer error taxonomy: local failures versus structured server errors.

Local = before a request reaches the server (config, validation, delivery);
server = the structured error kinds of the Agent v2 envelope
(``{"code", "message", "error": {"kind", "message"}}``, see
``recipes/adx-run/gateway/src/agent_response.rs``).
"""

from __future__ import annotations

import json
from typing import Any

_REDACTED = "[redacted]"


class AdxRunError(Exception):
    """Base class for every failure raised by the adx-run SDK."""


# ---------------------------------------------------------------- local layer


class ConfigError(AdxRunError):
    """Invalid connection settings: endpoint, token, CA or timeout."""


class PlanValidationError(AdxRunError):
    """Local validation failed; no request was sent (fail-closed)."""


class TransportError(AdxRunError):
    """The request could not be delivered; it is safe to retry unchanged."""


class ResponseLimitExceededError(AdxRunError):
    """Client-side response budget exceeded; output discarded, never truncated."""


class UnsupportedCapabilityError(AdxRunError):
    """A requested capability is not supported by the adapter or the backend."""


class InvalidStateError(AdxRunError):
    """The runtime rejected an operation because of its lifecycle state."""


class CleanupPendingError(AdxRunError):
    """Deletion outcome unknown; the attached CleanupHandle retries the same scope."""

    def __init__(self, message: str, *, handle: Any) -> None:
        self.handle = handle
        super().__init__(message)


class PrewarmFailedError(AdxRunError):
    """A Golden preparation task ended in the ``failed`` terminal state."""

    def __init__(self, message: str, *, reason: str = "", template: Any = None) -> None:
        self.reason = reason
        self.template = template
        super().__init__(message)


# -------------------------------------------------------------- server layer


class ServerError(AdxRunError):
    """A structured non-success response returned by adx-run-ingress."""

    kind = "server_error"

    def __init__(
        self,
        message: str = "",
        *,
        status: int = 0,
        trace_id: str | None = None,
        raw_body: Any = None,
    ) -> None:
        self.status = status
        self.trace_id = trace_id
        self.raw_body = raw_body
        text = message or self.kind.replace("_", " ")
        if status:
            text = f"server returned HTTP {status} [{self.kind}]: {text}"
        else:
            text = f"[{self.kind}] {text}"
        if trace_id:
            text = f"{text} (trace {trace_id})"
        super().__init__(text)


class InvalidError(ServerError):
    """HTTP 400, kind ``invalid``: malformed input rejected by the server."""

    kind = "invalid"


class UnsupportedError(ServerError):
    """HTTP 501, kind ``unsupported``: the backend refuses the operation."""

    kind = "unsupported"


class NotFoundError(ServerError):
    """HTTP 404, kind ``not_found``: the referenced object does not exist."""

    kind = "not_found"


class NotReadyError(ServerError):
    """HTTP 503, kind ``not_ready``: the target exists but is not ready yet."""

    kind = "not_ready"


class ConflictError(ServerError):
    """HTTP 409, kind ``conflict``: a conflicting state or request."""

    kind = "conflict"


class RevisionConflictError(ConflictError):
    """CAS-rejected alias PUT; carries ``current_revision`` for rebasing."""

    kind = "conflict"

    def __init__(
        self,
        message: str = "",
        *,
        current_revision: str | None = None,
        status: int = 409,
        trace_id: str | None = None,
        raw_body: Any = None,
    ) -> None:
        self.current_revision = current_revision
        super().__init__(message, status=status, trace_id=trace_id, raw_body=raw_body)


class UnavailableError(ServerError):
    """HTTP 503, kind ``unavailable``: pure-read failure or timeout, retry safe."""

    kind = "unavailable"


class OutcomeUnknownError(ServerError):
    """HTTP 503, kind ``outcome_unknown``: may have been written.

    Retry with the captured binding identity, never a new one — the server
    keeps durable state under the original id.
    """

    kind = "outcome_unknown"

    def __init__(
        self,
        message: str = "",
        *,
        binding_id: str | None = None,
        status: int = 503,
        trace_id: str | None = None,
        raw_body: Any = None,
    ) -> None:
        self.binding_id = binding_id
        if binding_id:
            guidance = (
                f"the request may have been committed; retry with binding id "
                f"{binding_id!r} (never create a new binding to bypass it)"
            )
        else:
            guidance = "the request may have been committed; retry with the original identity"
        message = f"{message}; {guidance}" if message else guidance
        super().__init__(message, status=status, trace_id=trace_id, raw_body=raw_body)


class SchedulingCancelledError(ServerError):
    """HTTP 503, kind ``scheduling_cancelled``: scheduling failed or was cancelled."""

    kind = "scheduling_cancelled"

    def __init__(
        self,
        message: str = "",
        *,
        failure: Any = None,
        status: int = 503,
        trace_id: str | None = None,
        raw_body: Any = None,
    ) -> None:
        self.failure = failure
        super().__init__(message, status=status, trace_id=trace_id, raw_body=raw_body)


class CreationDeferredError(ServerError):
    """HTTP 503, kind ``creation_deferred``: creation queued server-side.

    Retry after ``retry_after_unix_ms`` (the server's authoritative hint).
    """

    kind = "creation_deferred"

    def __init__(
        self,
        message: str = "",
        *,
        retry_after_unix_ms: int = 0,
        status: int = 503,
        trace_id: str | None = None,
        raw_body: Any = None,
    ) -> None:
        self.retry_after_unix_ms = retry_after_unix_ms
        if not message:
            message = f"creation deferred; retry after unix ms {retry_after_unix_ms}"
        super().__init__(message, status=status, trace_id=trace_id, raw_body=raw_body)


class AdmissionQueueFullError(ServerError):
    """HTTP 429, kind ``admission_queue_full``: no slot to queue the request; retry after a backoff."""

    kind = "admission_queue_full"


class AdmissionWaitTimeoutError(ServerError):
    """HTTP 429, kind ``admission_wait_timeout``: no slot within the wait budget; retry after a backoff."""

    kind = "admission_wait_timeout"


class AuthenticationError(ServerError):
    """HTTP 401: missing, invalid or expired tenant credentials."""

    kind = "unauthenticated"


_KIND_MAP: dict[str, type[ServerError]] = {
    "invalid": InvalidError,
    "unsupported": UnsupportedError,
    "not_found": NotFoundError,
    "not_ready": NotReadyError,
    "conflict": ConflictError,
    "unavailable": UnavailableError,
    "outcome_unknown": OutcomeUnknownError,
    "scheduling_cancelled": SchedulingCancelledError,
    "creation_deferred": CreationDeferredError,
    "admission_queue_full": AdmissionQueueFullError,
    "admission_wait_timeout": AdmissionWaitTimeoutError,
}


def classify_platform_error(
    status: int,
    body: bytes | str | None,
    *,
    trace_id: str | None = None,
    token: str = "",
) -> ServerError | None:
    """Classify a data-plane response as platform error or business response.

    Only a body parsing to a *known* error envelope counts as platform; other
    bodies belong to the business harness (``None``). A non-envelope 401 is
    platform authentication; OpenAI-style ``error`` objects are business.
    """
    if status < 400:
        return None
    try:
        text = body.decode("utf-8") if isinstance(body, bytes) else (body or "")
        value = json.loads(text) if text else None
    except (UnicodeDecodeError, json.JSONDecodeError):
        value = None
    envelope = value.get("error") if isinstance(value, dict) else None
    if isinstance(envelope, dict) and "kind" in envelope:
        kind = envelope.get("kind")
        if isinstance(kind, str) and kind in _KIND_MAP:
            return error_from_response(status, body, trace_id=trace_id, token=token)
        return None
    if status == 401 and not isinstance(envelope, dict):
        return AuthenticationError(
            "authentication failed: check the tenant token",
            status=status,
            trace_id=trace_id,
            raw_body=_redact_body(body, token),
        )
    return None


def redact(text: str, token: str) -> str:
    """Replace the tenant token with ``[redacted]`` wherever it appears."""
    if token:
        return text.replace(token, _REDACTED)
    return text


def error_from_response(
    status: int,
    body: bytes | str | None,
    *,
    trace_id: str | None = None,
    token: str = "",
) -> ServerError:
    """Map one management-plane error response to a typed exception.

    Unknown kinds and non-envelope bodies degrade to :class:`ServerError`;
    the redacted raw body is preserved.
    """
    if status == 401:
        return AuthenticationError(
            "authentication failed: check the tenant token",
            status=status,
            trace_id=trace_id,
            raw_body=_redact_body(body, token),
        )
    value: Any
    try:
        text = body.decode("utf-8") if isinstance(body, bytes) else (body or "")
        value = json.loads(text) if text else None
    except (UnicodeDecodeError, json.JSONDecodeError):
        value = None
    safe_body = _redact_body(value, token)
    envelope = value.get("error") if isinstance(value, dict) else None
    if not isinstance(envelope, dict) or "kind" not in envelope:
        if status == 503:
            # The ingress answers an auth-dependency outage with a plain 503
            # (error-contract.md): a platform unavailability — the request
            # never reached execution — not an unknown server error.
            return UnavailableError(
                "server returned a plain 503",
                status=status,
                trace_id=trace_id,
                raw_body=safe_body,
            )
        return ServerError(
            "server returned a non-envelope error response",
            status=status,
            trace_id=trace_id,
            raw_body=safe_body,
        )
    kind = envelope.get("kind")
    detail = envelope.get("message")
    detail_text = _detail_to_text(detail, token)
    error_type = _KIND_MAP.get(kind) if isinstance(kind, str) else None
    if error_type is None:
        return ServerError(
            f"unknown server error kind {kind!r}: {detail_text}",
            status=status,
            trace_id=trace_id,
            raw_body=safe_body,
        )
    if error_type is CreationDeferredError:
        retry_ms = detail.get("retry_after_unix_ms") if isinstance(detail, dict) else None
        if isinstance(retry_ms, int) and retry_ms >= 0:
            return CreationDeferredError(
                detail_text,
                retry_after_unix_ms=retry_ms,
                status=status,
                trace_id=trace_id,
                raw_body=safe_body,
            )
        return ServerError(
            f"malformed creation_deferred envelope: {detail_text}",
            status=status,
            trace_id=trace_id,
            raw_body=safe_body,
        )
    if error_type is SchedulingCancelledError:
        return SchedulingCancelledError(
            detail_text,
            failure=_redact_value(detail, token),
            status=status,
            trace_id=trace_id,
            raw_body=safe_body,
        )
    return error_type(
        detail_text,
        status=status,
        trace_id=trace_id,
        raw_body=safe_body,
    )


def _detail_to_text(detail: Any, token: str) -> str:
    if detail is None:
        return ""
    if isinstance(detail, str):
        return redact(detail, token)
    try:
        return redact(json.dumps(detail, ensure_ascii=False), token)
    except (TypeError, ValueError):
        return redact(str(detail), token)


def _redact_value(value: Any, token: str) -> Any:
    if isinstance(value, str):
        return redact(value, token)
    if isinstance(value, dict):
        return {key: _redact_value(item, token) for key, item in value.items()}
    if isinstance(value, list):
        return [_redact_value(item, token) for item in value]
    return value


def _redact_body(body: bytes | str | None, token: str) -> Any:
    if body is None:
        return None
    if isinstance(body, bytes):
        try:
            body = body.decode("utf-8")
        except UnicodeDecodeError:
            return redact(body.decode("utf-8", errors="replace"), token)
    return _redact_value(body, token)
