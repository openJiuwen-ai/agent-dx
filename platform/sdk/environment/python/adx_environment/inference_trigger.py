"""The inference-wait trigger for one environment.

Evaluates the three-condition conjunction on every relevant event and fires
``Environment.pause()`` on a dedicated worker thread when it holds:

* preconditions: the SDK's view of the environment is Running, the trigger
  is not in its self-pause state, no single-flight attempt is in progress,
  and the parking registry is within its total-byte ceiling;
* ① age: the oldest in-flight inference request is at least
  ``threshold_seconds`` old (default 1800);
* ② purity: no non-inference request in flight;
* ③ WS silence: no open application WebSocket streams.

The "delivery quiet" condition is deleted: a freeze may slice a live
delivery by design and the post-resume flush continues it by offset, so
there is no live-delivery invariant left to protect.  The optional
throughput condition is disabled — freezing through the generation
period means healthily flowing streams freeze too.  SSE inference
requests are the covered scope (the detector only marks those); they
always count toward the age condition.

Event sources: :class:`EnvInflightState` events plus an age timer scheduled
at ``oldest_sent_at + threshold``.

Concurrency model (correctness): ``pause()`` blocks for the
duration of a checkpoint, so it MUST NOT run on the TunnelClient event
loop — this module owns the worker thread and hops results back with
``loop.call_soon_threadsafe``.  Failure classification:
a Conflict (the environment is not Running from the platform's view, e.g.
someone else paused it) clears the single-flight silently without retry;
an OUTCOME_UNKNOWN pause (RPC timed out mid-checkpoint — the server may
still settle it) KEEPS the self-pause so reconnect suppression holds and
the status poll reconciles, never re-firing with a new operation identity;
other failures release the single-flight and retry on the next event.  A
throttled attempt (every process-wide pause slot held) releases both
latches the same way and retries on the next event, counting
``pause_throttled``.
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
    """When the SDK pauses an environment that is waiting for an inference.

    The environment is paused once the oldest streaming inference request
    has waited ``threshold_seconds``, only streaming inference requests are
    in flight and no application WebSocket is open; the SDK resumes it when
    the response arrives.

    Every request is independent.  A request the caller sends again is a
    new inference: the upstream runs again and may charge again.  Only the
    reconnect of the same request resumes without a second upstream
    request.  ``rescue_window_seconds`` is a retention time, not a window in
    which retries are deduplicated.

    One instance may be shared across the environments hosted by one
    process: every trigger built from the same instance then draws the
    same pause throttle, so ``max_concurrent_pauses`` becomes
    the process-wide concurrent-checkpoint cap for that group.  Sharing
    is by instance, not by value — separate instances (even with equal
    fields) get independent throttles.
    """

    threshold_seconds: float = 1800.0
    #: Concurrent-pause cap for every trigger sharing this policy
    #: instance: at most this many environments
    #: pause (checkpoint) at once; single-flight already bounds one
    #: environment to one pause.  Share the policy instance across
    #: environments to make this a process-wide cap.
    max_concurrent_pauses: int = 2
    #: How long a response the SDK collected but could not finish
    #: delivering is kept, counted from the last delivery progress.  While
    #: the tunnel is unreachable the response is kept instead until the
    #: caller's own HTTP wait has ended, since the request may still be
    #: delivered once the tunnel returns.
    rescue_window_seconds: float = 30.0

    def __post_init__(self) -> None:
        # The age threshold is a duration, not a signed quantity: a
        # negative value (or NaN/inf) would silently satisfy the age
        # condition on every evaluation — pause-before-registration for
        # every inference.  Reject at the trust boundary (construction).
        threshold = self.threshold_seconds
        if isinstance(threshold, bool) or not isinstance(threshold, (int, float)):
            raise ValueError(
                "threshold_seconds must be a non-negative number of seconds"
            )
        if not (threshold >= 0) or threshold != threshold or threshold == float("inf"):
            raise ValueError(
                "threshold_seconds must be a finite, non-negative number of seconds"
            )
        # The pause throttle feeds a BoundedSemaphore: 0 never grants (the
        # feature silently never pauses), a negative value raises only on
        # first use (deferred), a bool is a sneaky int, and a float fails the
        # semaphore constructor.  Require a real positive integer up front.
        max_pauses = self.max_concurrent_pauses
        if isinstance(max_pauses, bool) or not isinstance(max_pauses, int) or max_pauses < 1:
            raise ValueError("max_concurrent_pauses must be a positive integer")
        # Rescue retention is a duration, not a signed quantity: a negative
        # value or NaN reads as "never keep" on every comparison (immediate
        # release), and inf pins the response forever (leak).  Reject
        # non-finite and negative values at the trust boundary.
        rescue = self.rescue_window_seconds
        if isinstance(rescue, bool) or not isinstance(rescue, (int, float)):
            raise ValueError(
                "rescue_window_seconds must be a non-negative number of seconds"
            )
        if not (rescue >= 0) or rescue != rescue or rescue == float("inf"):
            raise ValueError(
                "rescue_window_seconds must be a finite, non-negative number of seconds"
            )
        # Lazy shared throttle state (excluded from dataclass semantics —
        # not a field): built on first use, guarded because triggers are
        # constructed on their TunnelClient threads.
        self._semaphore_lock = threading.Lock()
        self._shared_semaphore: Optional[threading.BoundedSemaphore] = None

    def shared_pause_semaphore(self) -> threading.BoundedSemaphore:
        """The pause throttle shared by every trigger built from this policy.

        Lazily built under the instance lock; handing the same semaphore
        to every trigger of one shared policy instance is what makes
        ``max_concurrent_pauses`` a process-wide cap (review #3 fix).
        """
        with self._semaphore_lock:
            if self._shared_semaphore is None:
                self._shared_semaphore = threading.BoundedSemaphore(
                    self.max_concurrent_pauses
                )
            return self._shared_semaphore


class InferenceWaitTrigger:
    """Trigger state machine for one environment.

    ``pause_callable`` is an already-bound, blocking callable returning the
    authoritative PAUSED result; the wiring layer supplies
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
        # An explicit semaphore still wins (tests / advanced wiring);
        # otherwise triggers sharing a policy instance share its
        # throttle (review #3: process-wide cap via a shared policy).
        self._semaphore = pause_semaphore or self.policy.shared_pause_semaphore()
        self._classify = outcome_classifier or _default_outcome_classifier
        self.metrics = metrics or IwpMetrics()
        self._clock = clock

        # Self-pause state: set when this trigger fires pause() and kept
        # until the wiring reports resume/external recovery.
        self._self_pause = False

        self._single_flight = False
        self._age_timer: Optional[asyncio.TimerHandle] = None
        self._closed = False

    # ------------------------------------------------------------------ wiring

    def close(self) -> None:
        """Detach: cancel the age timer and stop taking pause outcomes.

        Called once the tunnel's event loop is gone.  A pause call still
        running in its worker thread then ends quietly instead of handing
        its outcome to a closed loop.
        """
        self._closed = True
        self._cancel_age_timer()

    # -- self-pause liaisons ------------------------------------------------------

    def enter_self_pause(self) -> None:
        """Wiring marks the start of our own pause() in flight; evaluation
        is suspended while it runs (single-flight covers the call itself,
        this covers the post-PAUSED period until resume completes).
        """
        self._self_pause = True
        self.metrics.self_pause_entered(self._clock())
        self.metrics.incr("pause_attempt")

    def exit_self_pause(self) -> None:
        """Wiring marks resume complete (collection terminal: release).

        Never re-evaluates: evaluation is triggered only by NEW in-flight
        facts (a registration, a session restore) — never by the terminal
        states of old ones.  The exit's own snapshot fired a second
        checkpoint milliseconds after Running was observed, stranding the
        request the resume just saved (review P1, the original incident);
        the wait it would act on is always the oldest surviving ledger
        entry, which is exactly the wrong target.  Future work arrives
        with its own registration events.
        """
        self._self_pause = False
        self.metrics.self_pause_exited(self._clock())

    @property
    def in_self_pause(self) -> bool:
        return self._self_pause

    @property
    def pause_in_flight(self) -> bool:
        """Whether our own pause() call is still executing (resume must
        wait for it — EnsureRunning rejects Pausing environments).
        """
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
        if self._self_pause or self._single_flight:
            m.incr("blocked_precondition")
            return False
        if not self._parking.within_total_limit():
            m.incr("blocked_budget")  # give up this round rather than OOM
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

    def _post_outcome(self, callback: Callable[..., None], *args: object) -> None:
        """Hand a pause outcome back to the event loop.

        Dropped once the trigger is closed or its loop is gone: nobody is
        left to receive it (the client stopped while the pause call was
        still running), and a callback into a closed loop would only crash
        the worker thread.  The outcome is not lost — a stopped client has
        no self-pause state left to update.
        """
        if self._closed:
            return
        try:
            self._loop.call_soon_threadsafe(callback, *args)
        except RuntimeError:
            pass  # the loop was closed between the check and the call

    def _pause_worker(self) -> None:
        acquired = self._semaphore.acquire(timeout=0)
        try:
            if not acquired:
                # Throttled out this round; retry on the next unblocking
                # event rather than queueing behind others (fail-safe).
                # The latches set by _fire_pause need a terminal outcome
                # like any other path — a silent return would wedge this
                # trigger in self-pause with evaluation permanently
                # blocked (review finding).
                self._post_outcome(self._pause_throttled)
                return
            try:
                self._pause_callable()
            except BaseException as exc:  # noqa: BLE001 - classified below
                self._post_outcome(self._pause_failed, self._classify(exc), repr(exc))
                return
            self._post_outcome(self._pause_succeeded)
        finally:
            if acquired:
                self._semaphore.release()

    # -- pause outcomes (event loop) ---------------------------------------------

    def _pause_succeeded(self) -> None:
        self._single_flight = False
        self.metrics.incr("pause_success")
        # Stay in self-pause: reconnect suppression and evaluation
        # suspension hold until the wiring reports resume completion.

    def _pause_failed(self, outcome: str, detail: str) -> None:
        self._single_flight = False
        if outcome == "conflict":
            # Environment is not Running on the platform side (someone else
            # paused/deleted it): stay silent, no retry loop; runtime-state
            # updates will re-enable evaluation.
            self.metrics.incr("pause_conflict")
            self.metrics.self_pause_exited(self._clock())
            self._self_pause = False
            return
        if outcome == "unknown":
            # Review P2-1: the pause result is unobservable — the RPC timed
            # out mid-checkpoint and the server may still settle it.  KEEP
            # the self-pause so reconnect suppression holds and the status
            # poll reconciles: Running ⇒ the pause never landed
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

    def _pause_throttled(self) -> None:
        """Outcome: no process-wide pause slot was free.

        Mirrors the transient-failure branch: release both latches and
        wait for the next unblocking event to re-evaluate — re-firing
        immediately while every slot may still be held would only
        hot-loop.  ``pause_throttled`` records the suppression.
        """
        self._single_flight = False
        self.metrics.self_pause_exited(self._clock())
        self._self_pause = False
        self.metrics.incr("pause_throttled")

    # -- age timer -------------------------------------------------------------

    def _schedule_age_timer(self) -> None:
        self._cancel_age_timer()
        if self._closed or self._self_pause:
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
    call timed out while the server may still be executing the checkpoint.
    Anything else falls back to the legacy Conflict string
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
