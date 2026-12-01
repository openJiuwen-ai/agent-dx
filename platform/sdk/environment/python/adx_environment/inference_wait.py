"""Pluggable inference-request detection for the inference-wait pause feature.

Pipeline position (design proposal §5.2(e)): the parking-registry fingerprint
lookup happens BEFORE this detector.  A fingerprint hit short-circuits
detection entirely (a hit is, by construction, a retry of an inference
request); the detector only classifies new, previously unseen requests.

Classification contract (design §5.2(a) / D4, v2 scope §1):

* Implementations must be cheap, synchronous and side-effect free — they run
  inline on the TunnelClient event loop for every unhit request.
* ``TunnelRequestInfo.stream`` is ``None`` while a chunked request body is
  still incomplete.  Detection is skipped in that case (D4 fail-safe) and the
  caller counts the request as non-inference until the body completes
  (design §5.2(e) WS-session accounting).
* v2 scope: only SSE requests (``stream=True``) are inference calls.  A
  non-streaming model call is NOT inference here — it counts as ordinary
  non-inference traffic and blocks the purity condition while in flight.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import FrozenSet, Optional, Protocol, Sequence, Tuple


@dataclass(frozen=True)
class TunnelRequestInfo:
    """One outbound HTTP request as observed at the tunnel frame boundary."""

    method: str
    # Includes the query string; the fingerprint also uses the full value.
    path: str
    headers: Sequence[Tuple[str, str]]
    # ``None`` while a chunked (V2) request body is still incomplete.
    body: Optional[bytes]
    # ``None`` when the body is absent/incomplete/unparseable: classification
    # must be skipped (D4 fail-safe).  ``False`` when the JSON body carries no
    # "stream" field — both OpenAI and Anthropic default to non-streaming.
    stream: Optional[bool]

    @classmethod
    def from_request(
        cls,
        method: str,
        path: str,
        headers: Sequence[Tuple[str, str]],
        body: Optional[bytes],
    ) -> "TunnelRequestInfo":
        """Build info for a newly observed request.

        ``body=None`` (chunked body still arriving) yields ``stream=None`` so
        the detector skips classification; the caller keeps the request in
        the non-inference counter until the body completes.
        """
        return cls(method, path, headers, body, parse_stream_flag(body))


def parse_stream_flag(body: Optional[bytes]) -> Optional[bool]:
    """Extract the ``"stream"`` boolean from a complete JSON request body.

    Returns ``None`` for missing bodies, non-JSON bodies or non-boolean
    values so callers treat the request as unclassifiable (fail-safe).
    A JSON object without the field defaults to ``False``: both OpenAI and
    Anthropic default to non-streaming responses.
    """
    if body is None:
        return None
    try:
        payload = json.loads(body)
    except ValueError:
        # Covers both bad JSON (json.JSONDecodeError) and undecodable bytes
        # (UnicodeDecodeError) — both are ValueError subclasses.
        return None
    if not isinstance(payload, dict):
        return None
    flag = payload.get("stream")
    if flag is None:
        return False
    if isinstance(flag, bool):
        return flag
    return None


class InferenceRequestDetector(Protocol):
    """Classifies outbound tunnel requests (design §5.2(a), D4).

    v2 scope (design §1, 2026-12-02): a detector marks **SSE streaming**
    inference calls only — ``is_inference_request`` returns True just for
    requests whose body carries ``"stream": true``.  Non-streaming model
    calls fall out of the covered scope and count as non-inference traffic
    for the purity condition.  Custom implementations must uphold this
    contract for their requests.
    """

    def is_inference_request(self, info: TunnelRequestInfo) -> bool:
        """Return True when the request is a streaming inference call."""
        ...  # pragma: no cover - protocol


class _PathPrefixDetector:
    """Shared POST + path matching for the built-in detectors."""

    _paths: FrozenSet[str] = frozenset()

    def is_inference_request(self, info: TunnelRequestInfo) -> bool:
        # Skip classification for incomplete bodies (D4 fail-safe).
        if info.method.upper() != "POST":
            return False
        # v2 scope: only SSE (stream=true) requests are inference calls;
        # stream=None (unclassifiable) stays fail-safe non-inference.
        if info.stream is not True:
            return False
        path = info.path.split("?", 1)[0]
        return path in self._paths

    def __repr__(self) -> str:  # pragma: no cover - diagnostic aid
        return f"{type(self).__name__}(paths={sorted(self._paths)})"


class OpenAIDetector(_PathPrefixDetector):
    """Detects OpenAI-compatible inference endpoints (vLLM / SGLang et al.)."""

    _paths = frozenset(
        {
            "/v1/chat/completions",
            "/v1/completions",
            "/v1/responses",
            "/v1/embeddings",
        }
    )


class AnthropicDetector(_PathPrefixDetector):
    """Detects Anthropic Messages API inference endpoints."""

    _paths = frozenset(
        {
            "/v1/messages",
            "/v1/messages/count_tokens",
            "/v1/embeddings",
        }
    )


class DefaultInferenceDetector:
    """Union of the built-in detectors — the default classification policy.

    A custom policy is supplied by passing any
    ``InferenceRequestDetector`` implementation to ``InferenceWaitPolicy``.
    The SSE-scope gate applies inside the path detectors themselves, so a
    custom detector inherits it only by building on them.
    """

    def __init__(
        self,
        detectors: Optional[Sequence[InferenceRequestDetector]] = None,
    ):
        self._detectors: Tuple[InferenceRequestDetector, ...] = (
            tuple(detectors)
            if detectors is not None
            else (OpenAIDetector(), AnthropicDetector())
        )

    def is_inference_request(self, info: TunnelRequestInfo) -> bool:
        return any(d.is_inference_request(info) for d in self._detectors)

    def __repr__(self) -> str:  # pragma: no cover - diagnostic aid
        return f"DefaultInferenceDetector({self._detectors!r})"
