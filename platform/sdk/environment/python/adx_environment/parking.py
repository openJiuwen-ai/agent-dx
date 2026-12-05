"""Parking registry for the inference-wait pause feature (design §5.2(c)).

Fingerprint-addressed store of in-flight inference requests and their
solidified responses.  Entries are created BEFORE the upstream call is
placed (``in_progress``, holding the S&F accumulation buffer) so a pause
always finds them in the table; the response solidifies when the upstream
reaches a terminal state and is later delivered to waiters or replayed to
byte-identical retries without re-calling the upstream (design §5.2(e)).

Key invariants (design §5.2(c), D5/D6/D7/D12):

* Fingerprint identity: ``sha256(method + path-with-query + body)`` —
  "identical bytes means the same logical call" holds for both in_progress
  and solidified hits, and byte-identical concurrent requests share one
  entry and one response.
* Only inference requests get entries (D6); non-inference traffic is visible
  to the trigger through the in-flight tracker, not through this table.
* Consumption happens only on fully successful delivery; an interrupted
  delivery keeps the entry so the next retry hits it again.
* Memory governance (D12): a total-bytes ceiling gates new triggers and a
  per-response ceiling marks oversized entries as non-candidates; oversized
  streaming responses fall back to pass-through (handled by the S&F layer).
* Dead waiters (delivery failed on the caller's side, e.g. the harness
  client gave up) are removed from the waiter set on delivery failure while
  the entry itself is retained.

Concurrency: every mutation happens on the TunnelClient event-loop thread
(control-plane calls run on separate worker threads per design §5.2(b));
plain dicts are sufficient and no locking is required.  Callers on other
threads must hop onto the loop (e.g. ``asyncio.run_coroutine_threadsafe``).
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from typing import Dict, Iterator, Optional, Tuple

__all__ = [
    "DEFAULT_SINGLE_RESPONSE_LIMIT",
    "DEFAULT_TOTAL_BYTES_LIMIT",
    "IN_PROGRESS",
    "SOLIDIFIED",
    "ParkingEntry",
    "ParkingRegistry",
    "SolidifiedResponse",
    "fingerprint",
]

IN_PROGRESS = "in_progress"
SOLIDIFIED = "solidified"

#: D12 defaults; both are InferenceWaitPolicy-overridable.
DEFAULT_TOTAL_BYTES_LIMIT = 256 * 1024 * 1024
DEFAULT_SINGLE_RESPONSE_LIMIT = 32 * 1024 * 1024


def fingerprint(method: str, path: str, body: Optional[bytes]) -> bytes:
    """Fingerprint a tunnel request: method + full path (query included) + body.

    Byte-identical requests share one entry by construction (design D7).
    The separators make the encoding unambiguous.
    """
    digest = hashlib.sha256()
    digest.update(method.upper().encode())
    digest.update(b"\x00")
    digest.update(path.encode())
    digest.update(b"\x00")
    digest.update(body or b"")
    return digest.digest()


@dataclass(frozen=True)
class SolidifiedResponse:
    """A terminal upstream response, ready for replay or waiter delivery.

    ``body`` holds the complete payload; for streaming (SSE) responses it is
    the exact original byte sequence so replay re-emits identical frames
    (design §5.2(f)).
    """

    status: int
    headers: Tuple[Tuple[str, str], ...]
    body: bytes

    @property
    def byte_size(self) -> int:
        return len(self.body)


class ParkingEntry:
    """One parked logical call addressed by its request fingerprint."""

    __slots__ = (
        "env_id",
        "fingerprint",
        "over_size",
        "response",
        "state",
        "_buffer",
        "_next_waiter_id",
        "_waiters",
    )

    def __init__(self, request_fingerprint: bytes, env_id: str):
        self.fingerprint = request_fingerprint
        self.env_id = env_id
        self.state = IN_PROGRESS
        # Accumulated upstream bytes for a streaming (S&F) response; the
        # buffer *is* the future SolidifiedResponse body (design D5: the
        # normal buffer and the parking buffer are the same memory).
        self._buffer: Optional[bytearray] = None
        self.response: Optional[SolidifiedResponse] = None
        self._waiters: Dict[int, object] = {}
        self._next_waiter_id = 1
        # Oversized (D12): never a trigger candidate; the delivery layer
        # still replays it when a matching retry arrives.
        self.over_size = False

    # -- waiter accounting -------------------------------------------------

    def add_waiter(self, waiter: object) -> int:
        """Register a party waiting for this response (coalesced retry).

        Returns an opaque waiter id used for dead-waiter removal.
        """
        waiter_id = self._next_waiter_id
        self._next_waiter_id += 1
        self._waiters[waiter_id] = waiter
        return waiter_id

    def remove_waiter(self, waiter_id: int) -> None:
        """Drop a dead waiter (its delivery failed); the entry is retained."""
        self._waiters.pop(waiter_id, None)

    @property
    def waiters(self) -> Tuple[object, ...]:
        return tuple(self._waiters.values())

    # -- S&F buffering / solidification ------------------------------------

    def open_buffer(self) -> bytearray:
        """Start the S&F accumulation buffer for a streaming response."""
        if self._buffer is None:
            self._buffer = bytearray()
        return self._buffer

    def extend_buffer(self, chunk: bytes) -> None:
        if self._buffer is not None:
            self._buffer.extend(chunk)

    @property
    def buffer(self) -> Optional[bytearray]:
        return self._buffer

    def solidify(
        self,
        status: int,
        headers: Tuple[Tuple[str, str], ...],
        body: bytes,
    ) -> None:
        """Record the terminal upstream response (success, error or timeout).

        Error responses are solidified the same way: delivery hands the
        error back to the harness rather than losing it (design D8).
        """
        self.response = SolidifiedResponse(status, headers, body)
        self._buffer = None
        self.state = SOLIDIFIED

    # -- memory accounting ---------------------------------------------------

    @property
    def byte_size(self) -> int:
        """Bytes held by this entry (S&F buffer or solidified body)."""
        if self.response is not None:
            return self.response.byte_size
        if self._buffer is not None:
            return len(self._buffer)
        return 0


class ParkingRegistry:
    """All parked entries for every environment owned by this SDK process."""

    def __init__(
        self,
        total_bytes_limit: int = DEFAULT_TOTAL_BYTES_LIMIT,
        single_response_limit: int = DEFAULT_SINGLE_RESPONSE_LIMIT,
    ):
        self._entries: Dict[bytes, ParkingEntry] = {}
        self.total_bytes_limit = total_bytes_limit
        self.single_response_limit = single_response_limit

    # -- lookup / creation ---------------------------------------------------

    def lookup(self, request_fingerprint: bytes) -> Optional[ParkingEntry]:
        return self._entries.get(request_fingerprint)

    def create(self, request_fingerprint: bytes, env_id: str) -> ParkingEntry:
        """Create the in_progress entry BEFORE the upstream call is placed.

        A pause between request send and upstream completion therefore
        always finds the request parked here (design §5.2(c) creation
        timing).  Byte-identical concurrent requests share the entry.
        """
        entry = self._entries.get(request_fingerprint)
        if entry is not None:
            return entry
        entry = ParkingEntry(request_fingerprint, env_id)
        self._entries[request_fingerprint] = entry
        return entry

    # -- memory governance (D12) ---------------------------------------------

    @property
    def total_bytes(self) -> int:
        """Bytes currently held by all entries.

        Computed lazily over the (small) entry set instead of incrementally
        tracked: a paired mark/update protocol would be easy to mis-call from
        the per-chunk S&F loop, while the sum over at most a few hundred
        entries is negligible at the event-driven frequencies where it is
        read (trigger evaluation, delivery, env cleanup).
        """
        return sum(entry.byte_size for entry in self._entries.values())

    @property
    def entry_count(self) -> int:
        return len(self._entries)

    def within_total_limit(self) -> bool:
        """Whether new triggers may still be admitted (D12 fail-safe).

        Returning False means "give up triggering this round rather than
        risking OOM" — existing entries keep their normal lifecycle.
        """
        return self.total_bytes <= self.total_bytes_limit

    @staticmethod
    def mark_over_size(entry: ParkingEntry) -> None:
        """Flag a single response exceeding the per-response ceiling (D12).

        The entry is no longer a trigger candidate and a streaming response
        falls back to pass-through (handled by the S&F layer); delivery to
        waiters/retries still works normally.
        """
        entry.over_size = True

    def is_trigger_candidate(self, entry: ParkingEntry) -> bool:
        return not entry.over_size and self.within_total_limit()

    # -- lifecycle -----------------------------------------------------------

    def solidify(
        self,
        request_fingerprint: bytes,
        status: int,
        headers: Tuple[Tuple[str, str], ...],
        body: bytes,
    ) -> Optional[ParkingEntry]:
        """Solidify the parked response; marks the entry oversized past D12."""
        entry = self._entries.get(request_fingerprint)
        if entry is None:
            return None
        entry.solidify(status, headers, body)
        if entry.byte_size > self.single_response_limit:
            self.mark_over_size(entry)
        return entry

    def consume(self, request_fingerprint: bytes) -> None:
        """Fully successful delivery: remove the entry."""
        self._entries.pop(request_fingerprint, None)

    def drop_env(self, env_id: str) -> int:
        """Terminal environment state: drop all of its entries (§5.2(c))."""
        removed = [
            fp for fp, entry in self._entries.items() if entry.env_id == env_id
        ]
        for fp in removed:
            self.consume(fp)
        return len(removed)

    def clear(self) -> None:
        """SDK shutdown: drop everything."""
        self._entries.clear()

    def __iter__(self) -> Iterator[ParkingEntry]:
        return iter(self._entries.values())

    def __len__(self) -> int:
        return len(self._entries)
