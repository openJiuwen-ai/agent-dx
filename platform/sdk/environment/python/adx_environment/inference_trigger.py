"""The inference-wait trigger for one environment (design §5.2(b), E8).

Evaluates the three-condition conjunction on every relevant event and fires
``Environment.pause()`` on a dedicated worker thread when it holds:

* preconditions: the SDK's view of the environment is Running, the trigger
  is not in its self-pause state, no single-flight attempt is in progress,
  and the parking registry is within its total-byte ceiling (D12);
* ① age: the oldest in-flight inference request is at least
  ``threshold_seconds`` old (D3, default 1800);
* ② purity: no non-inference request in flight;
* ③ WS silence: no open application WebSocket streams.

v2 revisions (design E8, 2026-12-02): the "delivery quiet" condition is
deleted — heartbeat comments make it permanently false and the thing it
protected (never bisecting a live passthrough delivery) does not exist in
the collect-then-deliver mode; the optional throughput condition is
disabled — freezing through the generation period means healthily
flowing streams freeze too.  SSE inference requests are the covered scope
(the detector only marks those); they always count toward the age
condition.

Event sources: :class:`EnvInflightState` events plus an age timer scheduled
at ``oldest_sent_at + threshold``.

Concurrency model (design §5.2(b), correctness): ``pause()`` blocks for the
duration of a checkpoint, so it MUST NOT run on the TunnelClient event
loop — this module owns the worker thread and hops results back with
``loop.call_soon_threadsafe``.  Failure classification (review P2-1):
a Conflict (the environment is not Running from the platform's view, e.g.
someone else paused it) clears the single-flight silently without retry;
an OUTCOME_UNKNOWN pause (RPC timed out mid-checkpoint — the server may
still settle it) KEEPS the self-pause so reconnect suppression holds and
the status poll reconciles, never re-firing with a new operation identity;
other failures release the single-flight and retry on the next event.
"""

from __future__ import annotations

import asyncio
import threading
import time
from dataclasses import dataclass
from typing import Callable, Optional

from .inflight import EnvInflightState, InflightEvent
from .iwp_metrics import IwpMetrics
from .parking import ParkingRegistry

__all__ = ["InferenceWaitPolicy", "InferenceWaitTrigger"]


@dataclass
class InferenceWaitPolicy:
    """Per-environment tuning (design §5.3; defaults per D3/D2/E11/E2)."""

    threshold_seconds: float = 1800.0
    #: Process-wide cap shared across environments (the SDK deduplicates a
    #: single instance and hands every trigger the same semaphore).
    max_concurrent_pauses: int = 2
    #: Delivery-keepalive interval for waiting SSE streams (E11: the last
    #: pre-freeze comment is the harness's entire budget for the freeze
    #: window, so keep it comfortably below the harness read timeout).
    heartbeat_interval_seconds: float = 30.0
    #: Rescue-window retention for solidified cache entries after their
    #: calls settled (E2): in-window retries are served from the cache
    #: (no second upstream billing); it also bounds the ACK-timeout GC.
    rescue_window_seconds: float = 300.0


class InferenceWaitTrigger:
    """Trigger state machine for one environment.

    ``pause_callable`` is an already-bound, blocking callable returning the
    authoritative PAUSED result; the wiring layer (design M8) supplies
    ``lambda: environment.pause()``.  It may raise ``EnvironmentError``-style
    exceptions; outcome detection is left to ``outcome_classifier``
    (default reads the transport's ``code``/``outcome`` attributes for
    ``OUTCOME_UNKNOWN`` — review P2-1 — then falls back to Conflict string
    markers, defaulting to a plain failure).
    """

    def __init__(
        self,
        env_id: str,
        inflight: EnvInflightState,
        parking: ParkingRegistry,
        pause_callable: Callable[[], object],
        loop: asyncio.AbstractEventLoop,
        policy: Optional[InferenceWaitPolicy] = None,
        pause_semaphore: Optional[threading.BoundedSemaphore] = None,
        outcome_classifier: Optional[Callable[[BaseException], str]] = None,
        metrics: Optional["IwpMetrics"] = None,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.env_id = env_id
        self._inflight = inflight
        self._parking = parking
        self._pause_callable = pause_callable
        self._loop = loop
        self.policy = policy or InferenceWaitPolicy()
        self._semaphore = pause_semaphore or threading.BoundedSemaphore(
            self.policy.max_concurrent_pauses
        )
        self._classify = outcome_classifier or _default_outcome_classifier
        self.metrics = metrics or IwpMetrics()
        self._clock = clock

        # SDK's view of the environment lifecycle; wiring updates it.
        self._runtime_running = True
        # Self-pause state: set when this trigger fires pause() and kept
        # until the wiring reports resume/external recovery (M6 liaison).
        self._self_pause = False

        self._single_flight = False
        self._age_timer: Optional[asyncio.TimerHandle] = None
        self._closed = False

    # ------------------------------------------------------------------ wiring

    def close(self) -> None:
        """Detach: cancel the age timer (worker threads are daemonised)."""
        self._closed = True
        self._cancel_age_timer()

    def set_runtime_state(self, running: bool) -> None:
        """Wiring reports the environment lifecycle (resume/terminal/etc.)."""
        if self._runtime_running == running:
            return
        self._runtime_running = running
        if running:
            # Leaving terminal/paused view: re-arm the age timer if a wait
            # is still active (external resume case, design §8).
            self._schedule_age_timer()
            self.evaluate()

    # -- self-pause liaisons (M6/M8) ---------------------------------------------

    def enter_self_pause(self) -> None:
        """Wiring marks the start of our own pause() in flight; evaluation
        is suspended while it runs (single-flight covers the call itself,
        this covers the post-PAUSED period until resume completes)."""
        self._self_pause = True
        self.metrics.self_pause_entered(self._clock())
        self.metrics.incr("pause_attempt")

    def exit_self_pause(self) -> None:
        """Wiring marks resume complete (or an external Running poll found)."""
        self._self_pause = False
        self.metrics.self_pause_exited(self._clock())
        self.evaluate()

    @property
    def in_self_pause(self) -> bool:
        return self._self_pause

    @property
    def pause_in_flight(self) -> bool:
        """Whether our own pause() call is still executing (M0: resume must
        wait for it — EnsureRunning rejects Pausing environments)."""
        return self._single_flight

    # ------------------------------------------------------------------ events

    def on_inflight_event(self, event: InflightEvent, arg: object) -> None:
        """Subscription target for :class:`EnvInflightState`."""
        if self._closed:
            return
        if event in (
            InflightEvent.INFERENCE_REGISTERED,
            InflightEvent.NON_INFERENCE_ZERO,
            InflightEvent.INFERENCE_COMPLETED,
            InflightEvent.WS_CLOSED,
            InflightEvent.SESSION_RESET,
        ):
            self._schedule_age_timer()
            self.evaluate()
        # DELIVERY_STARTED and WS_OPENED only ever *block* conditions; no
        # evaluation is needed for them — the unblocking events above
        # re-evaluate.

    # ------------------------------------------------------------------ eval

    def _conditions_met(self) -> bool:
        m = self.metrics
        m.incr("evaluations")
        if not self._runtime_running or self._self_pause or self._single_flight:
            m.incr("blocked_precondition")
            return False
        if not self._parking.within_total_limit():
            m.incr("blocked_budget")  # D12: give up this round rather than OOM
            return False
        oldest = self._inflight.oldest_inference_sent_at()
        if oldest is None:
            m.incr("blocked_age")
            return False
        age = self._clock() - oldest
        if age < self.policy.threshold_seconds:
            m.incr("blocked_age")
            return False
        if self._inflight.non_inference_count != 0:
            m.incr("blocked_purity")
            return False
        if self._inflight.ws_stream_count != 0:
            m.incr("blocked_ws")
            return False
        return True

    def evaluate(self) -> None:
        """Event-driven evaluation; fires pause() when all conditions hold."""
        if self._closed or not self._conditions_met():
            return
        self._fire_pause()

    def _fire_pause(self) -> None:
        self._single_flight = True
        self.enter_self_pause()
        worker = threading.Thread(
            target=self._pause_worker, name=f"iwp-pause-{self.env_id}", daemon=True
        )
        worker.start()

    def _pause_worker(self) -> None:
        acquired = self._semaphore.acquire(timeout=0)
        try:
            if not acquired:
                # Throttled out this round; retry on the next unblocking
                # event rather than queueing behind others (fail-safe).
                return
            try:
                self._pause_callable()
            except BaseException as exc:  # noqa: BLE001 - classified below
                self._loop.call_soon_threadsafe(
                    self._pause_failed, self._classify(exc), repr(exc)
                )
                return
            self._loop.call_soon_threadsafe(self._pause_succeeded)
        finally:
            if acquired:
                self._semaphore.release()

    # -- pause outcomes (event loop) ---------------------------------------------

    def _pause_succeeded(self) -> None:
        self._single_flight = False
        self.metrics.incr("pause_success")
        # Stay in self-pause: reconnect suppression (M6) and evaluation
        # suspension hold until the wiring reports resume completion.

    def _pause_failed(self, outcome: str, detail: str) -> None:
        self._single_flight = False
        if outcome == "conflict":
            # Environment is not Running on the platform side (someone else
            # paused/deleted it): stay silent, no retry loop; runtime-state
            # updates will re-enable evaluation (design §5.2(b)).
            self.metrics.incr("pause_conflict")
            self.metrics.self_pause_exited(self._clock())
            self._self_pause = False
            return
        if outcome == "unknown":
            # Review P2-1: the pause result is unobservable — the RPC timed
            # out mid-checkpoint and the server may still settle it.  KEEP
            # the self-pause so reconnect suppression holds and the status
            # poll (§5.2(d)) reconciles: Running ⇒ the pause never landed
            # (the poll adopts the external-resume exit); Paused ⇒ hold
            # until the delivery-driven resume fires.  Never re-fire with
            # a new operation identity while the old one may be executing.
            self.metrics.incr("pause_unknown")
            return
        self.metrics.incr("pause_failure")
        self.metrics.self_pause_exited(self._clock())
        # Transient failure: release self-pause and retry on the next
        # relevant event (backoff is implicit in event arrival).
        self._self_pause = False

    # -- age timer -------------------------------------------------------------

    def _schedule_age_timer(self) -> None:
        self._cancel_age_timer()
        if self._closed or not self._runtime_running or self._self_pause:
            return
        oldest = self._inflight.oldest_inference_sent_at()
        if oldest is None:
            return
        delay = max(0.0, oldest + self.policy.threshold_seconds - self._clock())
        self._age_timer = self._loop.call_later(delay, self.evaluate)

    def _cancel_age_timer(self) -> None:
        if self._age_timer is not None:
            self._age_timer.cancel()
            self._age_timer = None


def _default_outcome_classifier(exc: BaseException) -> str:
    """Default pause-failure classification: "conflict" | "unknown" | "failure".

    The SDK transport raises ``EnvironmentError`` carrying ``code`` /
    ``outcome`` attributes; ``OUTCOME_UNKNOWN`` means the control-plane
    call timed out while the server may still be executing the checkpoint
    (review P2-1).  Anything else falls back to the legacy Conflict string
    markers ("409" / "conflict"), defaulting to a plain failure.
    """
    code = str(getattr(exc, "code", "") or "").upper()
    outcome = str(getattr(exc, "outcome", "") or "").lower()
    if "OUTCOME_UNKNOWN" in code or outcome == "unknown":
        return "unknown"
    text = str(exc).lower()
    if "409" in text or "conflict" in text:
        return "conflict"
    return "failure"
