"""Per-environment in-flight tracking for the inference-wait pause feature.

Design §5.2(b).  Tracks, for one environment's tunnel session:

* **Inference requests** — registered individually (send time for the age
  condition, a ``delivered`` flag kept for observability).
* **Non-inference HTTP requests** — a bare counter ("existence blocks" is
  all the trigger needs).  Chunked bodies that are still incomplete are
  counted here too until classification completes (design §5.2(e): unknown
  classification blocks triggering, fail-safe).
* **Application WebSocket streams** — a bare counter for the WS-silence
  condition.

WS-session boundary (2026-11-21 audit, correctness): this state is
*session-scoped*.  A WS disconnect (reconnect, replacement, or the route
quiesce of a self-triggered pause) resets everything — the waiting
responsibility for anything still upstream transfers to the parking
registry (fingerprint), and a harness retry re-registers freshly.  Without
this reset, stale registrations would re-trigger a pause immediately after
an external resume (design §8).

v3 continuation exception: calls that survive the drop (the call registry
and their delivery tasks cross sessions) are re-registered with their
original age clocks via :meth:`restore_inference` right after the reset,
so a jitter reconnect cannot erase the age condition for a live
collection.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from enum import Enum
from typing import Callable, Dict, Hashable, Optional

__all__ = [
    "InflightEvent",
    "InferenceInflight",
    "EnvInflightState",
]


class InflightEvent(Enum):
    """Events the trigger (M4) subscribes to for event-driven evaluation.

    The tracker only reports state transitions; it never evaluates trigger
    conditions itself.
    """

    #: An inference request was registered; its age clock starts now.
    INFERENCE_REGISTERED = "inference_registered"
    #: An inference request finished delivering to the harness and was
    #: removed (its ``delivered`` flag cleared with it).
    INFERENCE_COMPLETED = "inference_completed"
    #: The non-inference counter reached zero (unblocks purity).
    NON_INFERENCE_ZERO = "non_inference_zero"
    #: The first response frame for a request was sent to the harness —
    #: delivery-quiet is broken until INFERENCE_COMPLETED.
    DELIVERY_STARTED = "delivery_started"
    #: An application WebSocket stream opened.
    WS_OPENED = "ws_opened"
    #: An application WebSocket stream closed.
    WS_CLOSED = "ws_closed"
    #: The WS session dropped: all in-flight state was cleared (design
    #: §5.2(b) session boundary).  Fires exactly once per disconnect.
    SESSION_RESET = "session_reset"


@dataclass
class InferenceInflight:
    """One registered inference request (design §5.2(b))."""

    #: Tunnel request id used by the frame layer to address this request.
    rid: Hashable
    #: Monotonic send time; the age condition uses ``now - sent_at``.
    sent_at: float
    #: Set when the first response frame is sent to the harness
    #: (observability only since v2 removed the delivery-quiet condition).
    delivered: bool = False
    #: Whether this request may trigger a pause by its age (D4).  v2's
    #: covered scope is SSE inference, which always stays eligible.
    trigger_eligible: bool = True


class EnvInflightState:
    """In-flight state for one environment's tunnel session.

    The ``on_event`` callback runs synchronously on the event loop; the
    trigger uses it to schedule condition evaluation.
    """

    def __init__(
        self,
        on_event: Optional[Callable[[InflightEvent, object], None]] = None,
        clock: Callable[[], float] = time.monotonic,
    ):
        self._on_event = on_event
        self._clock = clock
        self._inference: Dict[Hashable, InferenceInflight] = {}
        self._non_inference = 0
        self._ws_streams = 0

    # -- event helper --------------------------------------------------------

    def set_event_handler(self, handler: Callable[[InflightEvent, object], None]) -> None:
        """Attach (or replace) the transition-event handler.

        Bound after construction: the trigger that consumes these events
        needs this state object at *its* construction, so the wiring call
        happens once the trigger exists (see TunnelClient._proxy_loop).
        """
        self._on_event = handler

    def _emit(self, event: InflightEvent, arg: object = None) -> None:
        if self._on_event is not None:
            self._on_event(event, arg)

    # -- inference requests ---------------------------------------------------

    def register_inference(self, rid: Hashable, trigger_eligible: bool = True) -> InferenceInflight:
        """Register an inference request (send time = now).

        Called by the frame layer after fingerprint miss + detector hit, or
        when a fingerprint-hit replay is forwarded to delivery.  Replays
        register like new requests: the age clock starts at the retry's send
        time (design §8).  ``trigger_eligible=False`` marks requests that
        must not trigger by age (streaming inference when the policy has not
        opted streaming in, D4) while still counting for purity and
        delivery-quiet.
        """
        record = InferenceInflight(rid=rid, sent_at=self._clock(), trigger_eligible=trigger_eligible)
        self._inference[rid] = record
        self._emit(InflightEvent.INFERENCE_REGISTERED, record)
        return record

    def restore_inference(self, rid: Hashable, sent_at: float, delivered: bool = False) -> None:
        """Re-register an inference request with its original age clock.

        v3 continuation: a WS session drop must not lose the age tracking
        of calls that survive it (the call registry and the delivery tasks
        cross sessions); the session-reset path restores them from the
        registry right after :meth:`reset_session`.
        """
        if rid in self._inference:
            return
        record = InferenceInflight(rid=rid, sent_at=sent_at, delivered=delivered)
        self._inference[rid] = record
        self._emit(InflightEvent.INFERENCE_REGISTERED, record)

    def mark_delivered(self, rid: Hashable) -> None:
        """First response frame sent to the harness: delivery-quiet broken."""
        record = self._inference.get(rid)
        if record is None or record.delivered:
            return
        record.delivered = True
        self._emit(InflightEvent.DELIVERY_STARTED, rid)

    def complete_inference(self, rid: Hashable) -> None:
        """Last response frame delivered (or terminal): remove and clear."""
        if self._inference.pop(rid, None) is not None:
            self._emit(InflightEvent.INFERENCE_COMPLETED, rid)

    def abandon_inference(self, rid: Hashable) -> None:
        """Remove without the completed event (internal rollback paths)."""
        self._inference.pop(rid, None)

    # -- non-inference counter -------------------------------------------------

    def non_inflight_increment(self) -> None:
        """A non-inference request (or an unclassified chunked body) arrived."""
        self._non_inference += 1

    def non_inflight_decrement(self) -> None:
        """A non-inference request finished delivering; zero fires an event.

        The decrement fires once at the zero crossing, not for later
        re-increments — the trigger re-evaluates on this edge only.
        """
        if self._non_inference > 0:
            self._non_inference -= 1
            if self._non_inference == 0:
                self._emit(InflightEvent.NON_INFERENCE_ZERO, None)

    # -- application WebSocket streams -------------------------------------------

    def ws_opened(self) -> None:
        self._ws_streams += 1
        self._emit(InflightEvent.WS_OPENED, None)

    def ws_closed(self) -> None:
        if self._ws_streams > 0:
            self._ws_streams -= 1
            self._emit(InflightEvent.WS_CLOSED, None)

    # -- session boundary ---------------------------------------------------------

    def reset_session(self) -> None:
        """WS dropped: clear everything; waiting transfers to the registry.

        Fires SESSION_RESET so the trigger re-evaluates (fail-safe: after
        the reset no in-flight inference remains, so a plain evaluation
        cannot trigger).
        """
        had_any = bool(self._inference) or self._non_inference or self._ws_streams
        self._inference.clear()
        self._non_inference = 0
        self._ws_streams = 0
        if had_any:
            self._emit(InflightEvent.SESSION_RESET, None)

    # -- queries (trigger conditions) ---------------------------------------------

    def oldest_inference_sent_at(self) -> Optional[float]:
        """Send time of the oldest trigger-eligible inference request (condition ①)."""
        eligible = [r.sent_at for r in self._inference.values() if r.trigger_eligible]
        if not eligible:
            return None
        return min(eligible)

    @property
    def inference_count(self) -> int:
        return len(self._inference)

    @property
    def non_inference_count(self) -> int:
        return self._non_inference

    @property
    def ws_stream_count(self) -> int:
        return self._ws_streams

    def any_delivery_in_progress(self) -> bool:
        """Whether any inference response is mid-delivery (condition ②b)."""
        return any(r.delivered for r in self._inference.values())
