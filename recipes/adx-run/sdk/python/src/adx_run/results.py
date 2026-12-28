"""Normalized invocation results, events and usage metrics.

The facade-level types every adapter produces: a terminal :class:`RunResult`
(status/output/error/usage/ids), a stream of :class:`Event` objects, and
optional :class:`UsageMetrics` from the business protocol. Usage fields
default to ``None`` meaning *unknown*, never zero.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Mapping

#: Terminal statuses. ``outcome_unknown`` is a first-class status because the
#: server reports it as an error code (503) rather than an exception state.
#: ``input_required`` is reserved for the multi-turn hang state (ACP); no M1
#: adapter produces it, but declaring it now keeps exhaustive status handling
#: from breaking when it goes live.
RUN_STATUSES = ("succeeded", "failed", "cancelled", "outcome_unknown", "input_required")

#: Resend advice on a failed result: never resend, resend the same logical
#: operation (same binding identity), or retry after a backoff.
RETRY_NEVER = "never"
RETRY_SAME_OPERATION = "same_operation"
RETRY_AFTER_BACKOFF = "after_backoff"

#: What is known about server-side side effects of a failed invocation.
OUTCOME_NOT_STARTED = "not_started"
OUTCOME_UNKNOWN = "unknown"
OUTCOME_TERMINAL = "terminal"

#: Envelope kind -> (retry, outcome). Rejections never reach the business
#: harness (not_started); transient kinds advise a backoff retry; only
#: ``outcome_unknown`` may have been committed. A ``not_found`` is the
#: authoritative absence of the object (error-contract.md): terminal, never
#: "rejected before it started".
_PLATFORM_FAILURES: dict[str, tuple[str, str]] = {
    "outcome_unknown": (RETRY_SAME_OPERATION, OUTCOME_UNKNOWN),
    "creation_deferred": (RETRY_AFTER_BACKOFF, OUTCOME_NOT_STARTED),
    "unavailable": (RETRY_AFTER_BACKOFF, OUTCOME_NOT_STARTED),
    "not_ready": (RETRY_AFTER_BACKOFF, OUTCOME_NOT_STARTED),
    "invalid": (RETRY_NEVER, OUTCOME_NOT_STARTED),
    "unsupported": (RETRY_NEVER, OUTCOME_NOT_STARTED),
    "not_found": (RETRY_NEVER, OUTCOME_TERMINAL),
    "conflict": (RETRY_NEVER, OUTCOME_NOT_STARTED),
    "unauthenticated": (RETRY_NEVER, OUTCOME_NOT_STARTED),
    "scheduling_cancelled": (RETRY_NEVER, OUTCOME_NOT_STARTED),
    "admission_wait_timeout": (RETRY_AFTER_BACKOFF, OUTCOME_NOT_STARTED),
    "admission_queue_full": (RETRY_AFTER_BACKOFF, OUTCOME_NOT_STARTED),
}


@dataclass(frozen=True)
class UsageMetrics:
    """Token usage extracted from the business protocol; unknown stays ``None``."""

    input_tokens: int | None = None
    cached_input_tokens: int | None = None
    output_tokens: int | None = None
    total_tokens: int | None = None
    cost_usd: float | None = None
    metadata: Mapping[str, Any] = field(default_factory=dict)

    @classmethod
    def from_openai(cls, usage: Mapping[str, Any] | None) -> "UsageMetrics | None":
        """Map an OpenAI ``usage`` object; ``None`` when nothing was reported.

        Accepts both field conventions: Chat Completions
        (``prompt_tokens``/``completion_tokens``) and the Responses API
        (``input_tokens``/``output_tokens``).
        """
        if not isinstance(usage, Mapping):
            return None
        input_tokens = _optional_int(usage.get("input_tokens"))
        output_tokens = _optional_int(usage.get("output_tokens"))
        if input_tokens is None:
            input_tokens = _optional_int(usage.get("prompt_tokens"))
        if output_tokens is None:
            output_tokens = _optional_int(usage.get("completion_tokens"))
        cached = None
        for details_key in ("prompt_tokens_details", "input_tokens_details"):
            details = usage.get(details_key)
            if isinstance(details, Mapping):
                cached = _optional_int(details.get("cached_tokens"))
                if cached is not None:
                    break
        metrics = cls(
            input_tokens=input_tokens,
            cached_input_tokens=cached,
            output_tokens=output_tokens,
            total_tokens=_optional_int(usage.get("total_tokens")),
        )
        if all(value is None for value in (metrics.input_tokens, metrics.output_tokens, metrics.total_tokens)):
            return None
        return metrics


def _optional_int(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


@dataclass(frozen=True)
class Event:
    """One normalized streaming event.

    ``kind`` groups by origin: ``delta`` (raw SSE data), ``chunk`` (protocol
    chunks), ``response.*`` / ``acp.*`` (API lifecycle), ``notice``
    (transport notices such as identity capture).
    """

    kind: str
    name: str | None = None
    data: Any = None
    timestamp_ms: int | None = None

    def to_json(self) -> dict[str, Any]:
        result: dict[str, Any] = {"kind": self.kind}
        if self.name is not None:
            result["name"] = self.name
        if self.data is not None:
            result["data"] = self.data
        if self.timestamp_ms is not None:
            result["timestamp_ms"] = self.timestamp_ms
        return result


@dataclass(frozen=True)
class RunError:
    """Failure attached to a failed result.

    ``retry`` = resend advice (``never`` / ``same_operation`` for the same
    binding identity / ``after_backoff`` for transient rejections);
    ``outcome`` = what is known about server-side side effects
    (``not_started`` / ``unknown`` / ``terminal``). Never inferred from
    ``status``.
    """

    code: str = ""
    message: str = ""
    detail: Any = None
    retry: str = RETRY_NEVER
    outcome: str = OUTCOME_UNKNOWN

    @classmethod
    def from_platform(cls, platform_error: Any) -> "RunError":
        """Classify one platform error envelope with resend advice."""
        kind = getattr(platform_error, "kind", "")
        retry, outcome = _PLATFORM_FAILURES.get(kind, (RETRY_NEVER, OUTCOME_UNKNOWN))
        return cls(code=kind, message=str(platform_error), retry=retry, outcome=outcome)

    def to_json(self) -> dict[str, Any]:
        result: dict[str, Any] = {}
        if self.code:
            result["code"] = self.code
        if self.message:
            result["message"] = self.message
        if self.detail is not None:
            result["detail"] = self.detail
        result["retry"] = self.retry
        result["outcome"] = self.outcome
        return result


@dataclass(frozen=True)
class CorrelationIds:
    """Correlation identity for one invocation.

    ``environment_id`` is deliberately absent (the SDK hides the environment
    layer; diagnostics that need it go through ``AgentRuntime.refresh_status()``).
    """

    binding_id: str | None = None
    trace_id: str | None = None
    invocation_id: str | None = None
    binding_generation: str | None = None
    resolved_version: str | None = None


@dataclass(frozen=True)
class RawResponse:
    """The un-normalized business response, as an escape hatch."""

    status: int
    headers: dict[str, str] = field(default_factory=dict)
    body: bytes = b""

    def to_json(self) -> dict[str, Any]:
        return {"status": self.status, "headers": dict(self.headers), "body": self.body.decode("utf-8", "replace")}


@dataclass(frozen=True)
class RunResult:
    """One terminal invocation result, normalized across protocols."""

    status: str
    output: Any = None
    error: RunError | None = None
    usage: UsageMetrics | None = None
    events: tuple[Event, ...] = ()
    ids: CorrelationIds = field(default_factory=CorrelationIds)
    raw: RawResponse | None = None
    metadata: Mapping[str, Any] = field(default_factory=dict)

    @property
    def succeeded(self) -> bool:
        return self.status == "succeeded"

    def to_json(self) -> dict[str, Any]:
        result: dict[str, Any] = {"status": self.status}
        if self.output is not None:
            result["output"] = self.output
        if self.error is not None:
            result["error"] = self.error.to_json()
        if self.usage is not None:
            result["usage"] = {
                key: value for key, value in vars(self.usage).items() if value is not None
            }
        if self.events:
            result["events"] = [event.to_json() for event in self.events]
        if self.ids != CorrelationIds():
            result["ids"] = {
                key: value for key, value in vars(self.ids).items() if value is not None
            }
        if self.raw is not None:
            result["raw"] = self.raw.to_json()
        if self.metadata:
            result["metadata"] = {key: _jsonable(value) for key, value in self.metadata.items()}
        return result


def _jsonable(value: Any) -> Any:
    """One metadata value in a JSON-serializable form.

    A metadata value may be an exception the SDK attached for diagnostics
    (``platform_error``, ``metadata_error``): it keeps its type and message.
    Anything else the encoder cannot write down becomes its text.
    """
    if isinstance(value, BaseException):
        return {"type": type(value).__name__, "message": str(value)}
    try:
        json.dumps(value)
    except (TypeError, ValueError):
        return str(value)
    return value
