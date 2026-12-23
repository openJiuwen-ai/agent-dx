"""V3 call registry: call-id-keyed delivery bookkeeping.

The SDK keeps one :class:`CallRecord` per tunnel call id for the whole
life of a call — collection, delivery, settlement.  The registry is the
instance-level truth that survives WS sessions (a checkpoint/restore or a
jitter drop must not lose it); the call's own parking entry (keyed by
``call_key(call_id)``, see :mod:`adx_environment.parking`) holds the
collected bytes that the delivery legs before and after a session edge
both deliver from.  Nothing is shared between calls.

Settlement has exactly two signal sources, both master-protocol natives
(the per-call receipt channel was retired):

* the stream-completion window — execd answers ``window.complete=true``
  when a resumable response stream ends, which the tunnel wiring turns
  into ``settle(call_id, True)``: the entry frees immediately;
* the solidify-anchored TTL watchdog (``rescue_window_seconds``) — the
  only clock still running when every signal channel is dead (a partition
  or a restore that never comes).  Silence must not pin memory forever,
  and the parking byte ceiling is a trigger precondition: a stuck entry
  would silence the feature itself.  The watchdog runs on a timer the
  registry arms on the tunnel's event loop, so an expired entry is
  released on time even when no further traffic arrives.

The anchor refreshes on delivery progress (begin sent, window activity),
so a slow restore burns the window while waiting and a live delivery
keeps it open.

Neither source can arrive while the tunnel is down.  What bounds an
answer then is the caller's wait limit: one whole limit from the moment
the answer became undeliverable (complete, with the tunnel down).  It is
not counted from the request, because execd re-arms a wait that expired
during a checkpoint once the environment is restored — the request's own
deadline cannot show that the caller is gone.  Execd can: once the tunnel
is back it refuses the begin of an answer that nobody waits for any more,
and a complete answer is then released at once.  An answer dropped by the
limit leaves its call id behind, so a later replay of that id is answered
with an error instead of a second inference.

Concurrency: same as :mod:`adx_environment.parking` — event-loop thread
only, no locking.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Callable, Dict, Iterable, List, Optional, Set

from .iwp_metrics import IwpMetrics
from .parking import ParkingEntry, ParkingRegistry

__all__ = ["CallRecord", "CallRegistry"]

#: Record lifecycle: the upstream response body is still being collected.
COLLECTING = "collecting"
#: Collection finished and the cache solidified; delivery may be mid-drain
#: or waiting for a reconnect.
SOLIDIFIED = "solidified"
#: The completion window or the TTL watchdog settled the call.
SETTLED = "settled"


@dataclass
class CallRecord:
    """One tunnel call id (the logical call identity).

    ``response_state`` is the tunnel layer's flow-control bookkeeping for
    the delivery stream (credits/unacked/offsets) once ``http_resp_begin``
    was sent; it is the delivery ledger.
    """

    call_id: str
    #: Parking key of this call (``call_key(call_id)``); never shared
    #: between calls.
    fingerprint: bytes
    entry: ParkingEntry
    registered_at: float
    #: Flow-control state of the delivery stream once begin was sent.
    response_state: Optional[dict] = None
    #: True once response frames started flowing (single-frame send or a
    #: streamed begin); an announce only repairs deliveries that never
    #: started, or whose begin may have been lost.
    delivery_started: bool = False
    #: Seen in a ``pending_calls`` announcement after a restore.
    announced: bool = False
    solidified_at: Optional[float] = None
    state: str = COLLECTING
    #: Settlement outcome: True (delivered) / False (failed) / None pending.
    delivered: Optional[bool] = None


class CallRegistry:
    """All live call records for one environment's tunnel client.

    ``rescue_window_seconds`` is the watchdog: a solidified call is
    released once that long has passed without delivery progress, so
    silence never pins memory.  It keeps one distinction while the tunnel
    is down (:meth:`tunnel_down`): a response that left as one whole frame
    is fully delivered and expires on time, while a call still waiting to
    be delivered does not — nothing could deliver it, and execd may still
    be waiting.  Such calls get a fresh window when the tunnel is back.

    ``caller_wait_limit`` bounds that wait for the tunnel: it is how long
    the caller waits for its response (the tunnel's HTTP timeout, which
    execd enforces).  An answer is kept for one whole limit from the
    moment it became undeliverable (complete, with the tunnel down), not
    from the request — execd gives a wait that expired during a checkpoint
    a fresh budget once the environment is restored, so the request's own
    deadline says nothing about whether the caller is still waiting.  Past
    the limit the answer is released even if the tunnel never comes back;
    :meth:`sweep` then names the call, so the tunnel also stops the task
    that still waits to deliver it.  Without it, an undelivered call waits
    for the tunnel for as long as the client lives.

    Two things keep a late return of the tunnel from stranding or
    repeating a call.  Once the tunnel is back, execd confirms a caller
    that is gone by refusing the begin of its answer ("downstream request
    closed"); the tunnel then releases a complete answer at once.  And a
    call released by the limit leaves its id behind (:meth:`is_dropped`):
    execd may still replay it, and the tunnel then answers with an error
    instead of letting the replay run the inference a second time.
    """

    def __init__(
        self,
        parking: ParkingRegistry,
        metrics: Optional[IwpMetrics] = None,
        rescue_window_seconds: float = 30.0,
        clock: Callable[[], float] = time.monotonic,
        arm_expiry: Optional[Callable[[Optional[float]], None]] = None,
        caller_wait_limit: Optional[float] = None,
        tunnel_expected: Optional[Callable[[], bool]] = None,
    ):
        self._parking = parking
        self._metrics = metrics
        self._rescue_window = rescue_window_seconds
        self._clock = clock
        #: Told, after every change, the earliest time (on ``clock``) at
        #: which :meth:`sweep` would release something — or ``None`` when
        #: nothing is due to expire.  The tunnel turns it into one loop
        #: timer; without it the registry only sweeps when called.
        self._arm_expiry = arm_expiry
        #: Whether the tunnel can carry deliveries; see :meth:`tunnel_down`.
        self._tunnel_up = False
        #: When the tunnel last went down (on ``clock``); ``None`` until then.
        self._tunnel_down_at: Optional[float] = None
        #: Seconds the caller waits for a response, or ``None`` for no bound.
        self._caller_wait_limit = caller_wait_limit
        #: True while the tunnel is expected back for an undeliverable answer
        #: (the SDK's own pause is being released).  Such an answer is kept
        #: and contributes no expiry deadline, so it cannot spin the timer.
        self._tunnel_expected = tunnel_expected
        #: Calls whose answer the limit dropped while the tunnel was down.
        #: Only the ids remain: execd may still replay them.
        self._dropped: Set[str] = set()
        #: Whether execd announced its waiting calls in the current session,
        #: and which calls it listed.
        self._announced = False
        self._listed: Set[str] = set()
        self._records: Dict[str, CallRecord] = {}
        #: Per-fingerprint bookkeeping: outstanding call ids and the
        #: anchor time for the watchdog sweep.
        self._attached: Dict[bytes, Set[str]] = {}
        self._anchors: Dict[bytes, float] = {}

    # -- lookup / registration -------------------------------------------------

    def register(self, call_id: str, fingerprint: bytes, entry: ParkingEntry) -> CallRecord:
        """Register a call against its parking entry.

        A call registered while its entry is still in progress has a live
        upstream collection behind it and is born COLLECTING.  Born state
        follows the entry as a guard: a record whose entry is already
        solidified has no collection to wait on and is born SOLIDIFIED,
        so the session-drop restore — which re-arms the age clock of every
        COLLECTING record as live work — can never re-pause an idle
        environment over a record that no task completes.
        """
        record = CallRecord(
            call_id=call_id,
            fingerprint=fingerprint,
            entry=entry,
            registered_at=self._clock(),
            state=SOLIDIFIED if entry.state == SOLIDIFIED else COLLECTING,
        )
        self._records[call_id] = record
        self._attached.setdefault(fingerprint, set()).add(call_id)
        # The watchdog anchor starts at registration; mark_solidified and
        # delivery progress re-set it.
        self._anchors[fingerprint] = self._clock()
        self._refresh_expiry()
        return record

    def lookup(self, call_id: str) -> Optional[CallRecord]:
        return self._records.get(call_id)

    def iter_collecting(self):
        """Snapshot of records whose upstream collection is still running."""
        return [
            record for record in self._records.values() if record.state == COLLECTING
        ]

    def mark_solidified(self, record: CallRecord) -> None:
        """Collection finished and the cache solidified (terminal response,
        success or error — both are deliverable states, D8).
        """
        record.state = SOLIDIFIED
        record.solidified_at = self._clock()
        self._anchors[record.fingerprint] = record.solidified_at
        self._refresh_expiry()

    def touch_delivery(self, record: CallRecord) -> None:
        """Delivery progress observed (the begin went out, or the stream's
        window activity): restart the watchdog from now.

        Delivery may begin long after the response was collected (a paused
        environment, a slow restore).  Measuring the window from delivery
        activity rather than from the collection end gives the body — plus
        the completion round-trip — a full window.
        """
        self._anchors[record.fingerprint] = self._clock()
        self._refresh_expiry()

    # -- settlement --------------------------------------------------------------

    def settle(self, call_id: str, delivered: bool, *, gc: bool = False) -> Optional[CallRecord]:
        """Settle one call (completion window / local failure / TTL GC).

        Idempotent: an already-settled (or unknown) call id is a no-op —
        window frames can be replayed after reconnects, so duplicates must
        be expected.  Consumes the parking entry when this was the last
        attached call and it settled delivered; a ``failed`` settlement
        (local oversize eviction — the entry is already gone) or a
        last-call release is left to the anchor sweep, which frees the
        entry at anchor + window (bounded, never pinned).
        """
        record = self._records.get(call_id)
        if record is None or record.state == SETTLED:
            return record
        record.state = SETTLED
        record.delivered = delivered
        self._records.pop(call_id, None)
        outstanding = self._attached.get(record.fingerprint)
        if outstanding is not None:
            outstanding.discard(call_id)
            if not outstanding and delivered:
                self._attached.pop(record.fingerprint, None)
                self._anchors.pop(record.fingerprint, None)
                self._parking.consume(record.fingerprint)
            # A failed settlement leaves the (now empty) attached set and
            # the anchor in place: the sweep releases the entry at
            # anchor + window — bounded, never pinned, never orphaned.
        if self._metrics is not None:
            if gc:
                self._metrics.incr("settle_gc")
            elif delivered:
                self._metrics.incr("settle_delivered")
            else:
                self._metrics.incr("settle_failed")
        self._refresh_expiry()
        return record

    # -- sweeps --------------------------------------------------------------------

    def sweep(self) -> List[str]:
        """Watchdog: expire anchored entries and unreachable answers.

        * a solidified record settles by GC once nothing more will happen
          for it: its anchor is past the window (delivery never started or
          went silent), or — while the tunnel is down and it is not yet
          fully delivered, where the window does not apply (see
          :meth:`tunnel_down`) — it has been undeliverable for longer than
          the caller's wait limit;
        * the bookkeeping of a key with no live call attached (a failed
          settlement leaves it behind) is dropped once its anchor expires;
        * v1-mode entries (never registered here) are untouched.

        An answer whose tunnel is expected back (the SDK's own pause is
        being released) is kept whatever the clocks say, and — because it
        contributes no deadline (see :meth:`_earliest_expiry`) — it cannot
        spin the timer.  Once the pause is over the tunnel re-evaluates
        (:meth:`refresh_expiry`) and the answer is released normally.

        Returns the ids of the calls released because the tunnel stayed
        away for a whole limit.  Their id stays on record
        (:meth:`is_dropped`) — execd may still replay the call — and the
        tunnel stops what still waits to deliver the answer.  A call
        released by the ordinary window is not reported (its delivery may
        still be making progress towards a slow caller).
        """
        now = self._clock()
        abandoned: List[str] = []
        for record in list(self._records.values()):
            if record.state != SOLIDIFIED:
                continue
            anchor = self._anchors.get(record.fingerprint)
            if anchor is None:
                continue
            if self._suspended(record):
                if self._held() or not self._unreachable_for_too_long(record, now):
                    continue
                # The id outlives the answer: execd may still replay the call.
                self._dropped.add(record.call_id)
                abandoned.append(record.call_id)
            elif now - anchor <= self._rescue_window:
                continue
            self.settle(record.call_id, True, gc=True)
        for fingerprint, call_ids in list(self._attached.items()):
            if call_ids:
                continue
            anchor = self._anchors.get(fingerprint)
            if anchor is None or now - anchor <= self._rescue_window:
                continue
            self._attached.pop(fingerprint, None)
            self._anchors.pop(fingerprint, None)
            self._parking.consume(fingerprint)
            if self._metrics is not None:
                self._metrics.incr("rescue_ttl_expired")
        self._refresh_expiry()
        return abandoned

    # -- expiry timer -----------------------------------------------------------

    def _earliest_expiry(self) -> Optional[float]:
        """When :meth:`sweep` would next release something, on ``clock``.

        Mirrors what the sweep expires: a solidified record (its delivery
        never started or went silent) and the bookkeeping of a key with no
        live call attached.  A collecting call never expires.
        """
        deadlines = []
        for record in self._records.values():
            if record.state != SOLIDIFIED:
                continue
            if self._suspended(record):
                if self._caller_wait_limit is not None and not self._held():
                    deadlines.append(
                        self._undeliverable_since(record) + self._caller_wait_limit
                    )
                continue
            anchor = self._anchors.get(record.fingerprint)
            if anchor is not None:
                deadlines.append(anchor + self._rescue_window)
        deadlines.extend(
            self._anchors[fingerprint] + self._rescue_window
            for fingerprint, call_ids in self._attached.items()
            if not call_ids and fingerprint in self._anchors
        )
        return min(deadlines) if deadlines else None

    def _refresh_expiry(self) -> None:
        if self._arm_expiry is not None:
            self._arm_expiry(self._earliest_expiry())

    def refresh_expiry(self) -> None:
        """Re-evaluate the expiry timer.

        The tunnel calls this when the SDK's own pause is over: an answer
        that was kept through the release re-enters the clock, so one whose
        window has already passed is released right away.
        """
        self._refresh_expiry()

    def _held(self) -> bool:
        """Whether an undeliverable answer is being kept for the tunnel."""
        return self._tunnel_expected is not None and self._tunnel_expected()

    @staticmethod
    def _fully_sent(record: CallRecord) -> bool:
        """Whether the whole response left as one frame.

        Such a response is delivered as soon as it is sent: no
        announcement or reconnect ever resumes it, so nothing waits for it
        and its record is only bookkeeping.
        """
        return record.delivery_started and record.response_state is None

    def _suspended(self, record: CallRecord) -> bool:
        """Not expirable by the window: the tunnel is down and the call
        still needs it."""
        return not self._tunnel_up and not self._fully_sent(record)

    def _undeliverable_since(self, record: CallRecord) -> float:
        """Return when the answer of ``record`` became undeliverable.

        That is when it was complete with the tunnel down — whichever of
        the two came last.
        """
        since = record.solidified_at
        if since is None:
            # Born solidified (its entry was complete at registration).
            since = record.registered_at
        if self._tunnel_down_at is not None and self._tunnel_down_at > since:
            since = self._tunnel_down_at
        return since

    def _unreachable_for_too_long(self, record: CallRecord, now: float) -> bool:
        """Return whether the answer has been undeliverable for a whole limit."""
        if self._caller_wait_limit is None:
            return False
        return now - self._undeliverable_since(record) > self._caller_wait_limit

    def is_dropped(self, call_id: str) -> bool:
        """Return whether the limit dropped the answer of ``call_id``.

        Execd may still replay the call (a restore re-arms its wait).  The
        tunnel answers such a replay with an error: the inference must not
        run a second time.  The id is kept until execd's announcement after
        a reconnect leaves it out: nothing waits for the call any more, so
        nothing can replay it.
        """
        return call_id in self._dropped

    def announced(self, call_ids: Iterable[str]) -> None:
        """Take execd's list of the calls it still waits for.

        The list arrives after a reconnect.  It decides how long a dropped
        call's id is kept (see :meth:`is_dropped`): ids the list leaves out
        are forgotten when the session ends.
        """
        self._announced = True
        self._listed = set(call_ids)

    def caller_gone(self, call_id: str) -> None:
        """Release the answer of ``call_id``, whose caller execd reports gone.

        Only a collected answer is released: a collection still running
        may be what brings the environment back, and is left alone.
        """
        record = self._records.get(call_id)
        if record is not None and record.state == SOLIDIFIED:
            self.settle(call_id, True, gc=True)

    def tunnel_down(self) -> None:
        """The tunnel went down: no delivery can make progress.

        A call that is not yet fully delivered must not read as silent
        because of the outage itself — a paused environment or a slow
        restore is exactly when the SDK waits the longest.  Such calls stop
        expiring by the window until the tunnel is back; what bounds them
        instead is the caller's wait limit (see ``caller_wait_limit``).
        """
        self._tunnel_up = False
        self._tunnel_down_at = self._clock()
        # Execd said in this session which calls it still waits for, so the
        # dropped calls it left out cannot be replayed any more.
        if self._announced:
            self._dropped.intersection_update(self._listed)
        self._announced = False
        self._listed = set()
        self._refresh_expiry()

    def tunnel_up(self) -> None:
        """The tunnel is back: what survived the outage starts a fresh window.

        Nothing can expire before execd has said which calls it still
        holds, and it does so right after the reconnect.
        """
        self._tunnel_up = True
        now = self._clock()
        for record in self._records.values():
            if record.state == SOLIDIFIED and not self._fully_sent(record):
                self._anchors[record.fingerprint] = now
        self._refresh_expiry()

    def clear(self) -> None:
        """Teardown: drop all bookkeeping (the parking registry itself is
        environment-scoped and cleared by the environment lifecycle).
        """
        self._records.clear()
        self._attached.clear()
        self._anchors.clear()
        self._dropped.clear()
        self._announced = False
        self._listed = set()
        self._refresh_expiry()

    def __len__(self) -> int:
        return len(self._records)
