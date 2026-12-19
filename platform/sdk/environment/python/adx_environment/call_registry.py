"""V3 call registry: call-id-keyed delivery bookkeeping.

The SDK keeps one :class:`CallRecord` per tunnel call id for the whole
life of a call — collection, delivery, settlement.  The registry is the
instance-level truth that survives WS sessions (a checkpoint/restore or a
jitter drop must not lose it); the fingerprint-keyed parking entry stays
the byte cache that both generations share.

Settlement: a record settles exactly once — on a
``call_ack`` (delivered/failed) from execd, on the bounded ACK-timeout GC,
or at teardown.  A parking entry is consumed (freed) only when every call
id attached to it settled *delivered*; a ``failed`` settlement keeps the
entry for the rescue window so a harness retry can still be served from
the cache (rescue layer).

Concurrency: same as :mod:`adx_environment.parking` — event-loop thread
only, no locking.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Callable, Dict, Optional, Set

from .iwp_metrics import IwpMetrics
from .parking import ParkingEntry, ParkingRegistry

__all__ = ["CallRecord", "CallRegistry"]

#: Record lifecycle: the upstream response body is still being collected.
COLLECTING = "collecting"
#: Collection finished and the cache solidified; delivery may be mid-drain
#: or waiting for a reconnect.
SOLIDIFIED = "solidified"
#: call_ack (or the ACK-timeout GC) settled the call.
SETTLED = "settled"


@dataclass
class CallRecord:
    """One tunnel call id (the logical call identity).

    ``response_state`` is the tunnel layer's flow-control bookkeeping for
    the delivery stream (credits/unacked/offsets) once ``http_resp_begin``
    was sent; it is the delivery ledger.
    """

    call_id: str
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

    ``rescue_window_seconds`` bounds how long solidified entries whose
    calls all settled stay available to serve retries from the cache, and
    doubles as the bounded ACK-timeout GC horizon (open detail: the
    ack replays on every reconnect, so a missing ack only means no
    reconnect ever came — GC then assumes settlement).
    """

    def __init__(
        self,
        parking: ParkingRegistry,
        metrics: Optional[IwpMetrics] = None,
        rescue_window_seconds: float = 300.0,
        clock: Callable[[], float] = time.monotonic,
    ):
        self._parking = parking
        self._metrics = metrics
        self._rescue_window = rescue_window_seconds
        self._clock = clock
        self._records: Dict[str, CallRecord] = {}
        #: Per-fingerprint bookkeeping: outstanding call ids and the
        #: anchor time for the rescue-window sweep.
        self._attached: Dict[bytes, Set[str]] = {}
        self._anchors: Dict[bytes, float] = {}
        #: Fingerprints with at least one failed settlement: the entry
        #: stays for the rescue window (the failed caller may retry and
        #: must be served from the cache, E2), released by the sweep.
        self._failed_anchors: Dict[bytes, float] = {}

    # -- lookup / registration -------------------------------------------------

    def register(self, call_id: str, fingerprint: bytes, entry: ParkingEntry) -> CallRecord:
        record = CallRecord(
            call_id=call_id,
            fingerprint=fingerprint,
            entry=entry,
            registered_at=self._clock(),
        )
        self._records[call_id] = record
        self._attached.setdefault(fingerprint, set()).add(call_id)
        # A fresh hit refreshes the rescue window: coverage follows the
        # last retry, not the original solidification.
        self._anchors[fingerprint] = self._clock()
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

    # -- settlement --------------------------------------------------------------

    def settle(self, call_id: str, delivered: bool, *, gc: bool = False) -> Optional[CallRecord]:
        """Settle one call (call_ack / dead-call report / ACK-timeout GC).

        Idempotent: an already-settled (or unknown) call id is a no-op —
        execd replays ``call_ack`` frames after reconnects until their
        journal TTL expires, so duplicates must be expected.  Consumes the
        parking entry when this was the last attached call and every
        attached call settled delivered.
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
            if not delivered:
                # Record the failure at the moment it happens (the peer set
                # may still be outstanding): the entry must survive for the
                # failed caller's rescue window — its retry rides the cache
                # (E2) — and the sweep releases it once the window expires.
                self._failed_anchors.setdefault(
                    record.fingerprint, self._clock()
                )
            if not outstanding:
                # Last settlement: consume only when no call ever failed on
                # this fingerprint; otherwise the failed anchor's window
                # governs the release.
                self._attached.pop(record.fingerprint, None)
                if delivered and record.fingerprint not in self._failed_anchors:
                    self._anchors.pop(record.fingerprint, None)
                    self._parking.consume(record.fingerprint)
        if self._metrics is not None:
            if gc:
                self._metrics.incr("ack_gc")
            elif delivered:
                self._metrics.incr("ack_delivered")
            else:
                self._metrics.incr("ack_failed")
        return record

    # -- sweeps --------------------------------------------------------------------

    def _ack_overdue(self, record: CallRecord, now: float) -> bool:
        """Sweep predicate: a solidified record whose delivery started and
        whose ack never arrived within the rescue window (GC — the entry is
        not blocked on anything anymore)."""
        return (
            record.state == SOLIDIFIED
            and record.delivery_started
            and record.solidified_at is not None
            and now - record.solidified_at > self._rescue_window
        )

    def sweep(self) -> None:
        """Expire rescue-window entries and ACK-timeout records.

        * a solidified record whose delivery started but whose ack never
          came within the window settles as delivered (GC — the entry is
          not blocked on anything anymore);
        * an entry with no live calls attached is dropped once its window
          (anchored at solidify/registration) expires — a later retry
          re-executes upstream, which is the honest billed outcome
          (only in-window retries ride the cache);
        * v1-mode entries (never registered here) are untouched.
        """
        now = self._clock()
        for record in list(self._records.values()):
            if self._ack_overdue(record, now):
                self.settle(record.call_id, True, gc=True)
        for fingerprint, call_ids in list(self._attached.items()):
            if call_ids:
                continue
            anchor = self._anchors.get(fingerprint)
            if anchor is None or now - anchor <= self._rescue_window:
                continue
            self._attached.pop(fingerprint, None)
            self._anchors.pop(fingerprint, None)
            self._failed_anchors.pop(fingerprint, None)
            self._parking.consume(fingerprint)
            if self._metrics is not None:
                self._metrics.incr("rescue_ttl_expired")
        for fingerprint, failed_at in list(self._failed_anchors.items()):
            # A failed settlement's retention window: once it expires the
            # entry is released (the failed caller's retry past the window
            # re-executes upstream — the honest billed outcome).
            if now - failed_at <= self._rescue_window:
                continue
            if self._attached.get(fingerprint):
                # A live call still rides the entry (collecting or
                # delivering).  The expired failure window stops retaining
                # the entry FOR the failed caller, but must not evict it
                # out from under the active peer: the release happens
                # through that peer's own lifecycle (its settlement's
                # consume decision or this loop once it is empty).
                continue
            self._failed_anchors.pop(fingerprint, None)
            self._anchors.pop(fingerprint, None)
            self._parking.consume(fingerprint)
            if self._metrics is not None:
                self._metrics.incr("rescue_ttl_expired")

    def clear(self) -> None:
        """Teardown: drop all bookkeeping (the parking registry itself is
        environment-scoped and cleared by the environment lifecycle).
        """
        self._records.clear()
        self._attached.clear()
        self._anchors.clear()

    def __len__(self) -> int:
        return len(self._records)
