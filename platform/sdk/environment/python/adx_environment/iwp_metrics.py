"""Observability counters for the inference-wait pause feature.

The trigger's calibration data
comes from these counters, exposed as a plain snapshot for tests and as
INFO-level structured log lines for manual acceptance runs.  No metrics
backend dependency — callers poll :meth:`IwpMetrics.snapshot`.

Counter groups (names are the ``IwpMetrics`` keys):

* ``evaluations`` — trigger evaluations performed;
* ``blocked_age|purity|ws|precondition|budget`` — which condition blocked
  each evaluation (age condition also covers the threshold itself: an
  evaluation before the age threshold counts as ``blocked_age``; the v2
  E8 revision removed the delivery-quiet and throughput conditions);
* ``pause_attempt|pause_success|pause_failure|pause_conflict|pause_unknown``
  — pause outcomes; Conflict (environment not Running on the platform side)
  is listed separately from other failures; ``pause_unknown`` counts
  OUTCOME_UNKNOWN pauses whose server-side settlement the SDK could not
  observe (reconciled by the status poll, review P2-1);
* ``pause_throttled`` — attempts that found every process-wide pause slot
  held; both latches are released and the next event re-evaluates;
* ``resume_abandoned`` — delivery-driven resumes that exhausted their
  retry budget; the self-pause is then abandoned fail-open (the reconnect
  dial reconciles via EnsureRunning);
* ``self_pause_total_micros`` / ``self_pause_count`` — accumulated
  self-pause duration (enter → resume-complete);
* ``external_resume_detected`` — status polls that found the environment
  already Running (someone else resumed it);
* ``hit_miss`` — inference calls classified; every call parks its own
  entry (nothing is shared between calls, so there is no other outcome);
* ``delivery_failed`` — deliveries that did not fully send (WS dropped
  mid-delivery; the entry stays parked for the call's own continuation);
* ``session_reset_quiesce|session_reset_jitter`` — WS session-edge resets,
  split by cause: quiesce (our own pause route-quiesce) vs jitter;
* ``announce_hit|announce_miss`` — pending_calls announcements matched (or
  not) against the call registry (the SDK-restart fallback is
  an announce miss; the call then 504s on execd's re-armed deadline);
* ``settle_delivered|settle_failed|settle_gc`` — call-settlement split by
  source: the stream-completion window (delivered), a local failure
  (failed — the oversize eviction), or the solidify-anchored watchdog
  (gc — every signal channel was dead);
* ``rescue_ttl_expired|rescue_d12_rejected`` — bookkeeping dropped by the
  watchdog past the rescue window / collections that crossed the D12
  per-response ceiling and fell back to pass-through.

The parking-registry watermarks (entry count and total bytes) are read
directly from :class:`adx_environment.parking.ParkingRegistry` on demand;
they are not duplicated here.  "Delivered content equals upstream output"
has no runtime comparator — byte identity is a test/acceptance assertion
(see the layer-1 harness), so no deviation counter exists.

All mutation happens on the TunnelClient event loop; plain dict updates
need no locking.
"""

from __future__ import annotations

from typing import Dict, Mapping

__all__ = ["IwpMetrics"]


class IwpMetrics:
    """Mutable counter bag; :meth:`snapshot` returns a read-only copy."""

    def __init__(self) -> None:
        self._counters: Dict[str, int] = {}
        for name in (
            "evaluations",
            "blocked_age",
            "blocked_purity",
            "blocked_ws",
            "blocked_precondition",
            "blocked_budget",
            "pause_attempt",
            "pause_success",
            "pause_failure",
            "pause_conflict",
            "pause_unknown",
            "pause_throttled",
            "resume_abandoned",
            "self_pause_total_micros",
            "self_pause_count",
            "external_resume_detected",
                                    "hit_miss",
                        "delivery_failed",
            "session_reset_quiesce",
            "session_reset_jitter",
            # ── transparent-continuation groups (protocol V3) ──
            "announce_hit",
            "announce_miss",
            "settle_delivered",
            "settle_failed",
            "settle_gc",
            "rescue_ttl_expired",
            "rescue_d12_rejected",
        ):
            self._counters[name] = 0
        self._self_pause_entered_monotonic: float | None = None

    def incr(self, name: str, by: int = 1) -> None:
        self._counters[name] = self._counters.get(name, 0) + by

    def snapshot(self) -> Mapping[str, int]:
        return dict(self._counters)

    # -- self-pause duration tracking (trigger calls these) ------------------

    def self_pause_entered(self, now: float) -> None:
        """Record the start of a self-pause (trigger enters the state)."""
        if self._self_pause_entered_monotonic is None:
            self._self_pause_entered_monotonic = now
            self.incr("self_pause_count")

    def self_pause_exited(self, now: float) -> None:
        """Record the end of a self-pause (resume completed / conflict)."""
        entered = self._self_pause_entered_monotonic
        if entered is None:
            return
        self._self_pause_entered_monotonic = None
        micros = int(max(0.0, now - entered) * 1_000_000)
        self.incr("self_pause_total_micros", micros)

    def __repr__(self) -> str:  # pragma: no cover - diagnostic aid
        return f"IwpMetrics({self._counters})"
