"""Parking registry for the inference-wait pause feature.

Per-call store of in-flight inference requests and their collected
responses.  Entries are created BEFORE the upstream call is placed
(``in_progress``, holding the S&F accumulation buffer) so a pause always
finds them in the table; the response solidifies when the upstream reaches a
terminal state and is then delivered to the call that placed it — live,
continued after a resume, or resumed through a ``pending_calls``
announcement.

Key invariants:

* One entry per call: the key is ``call_key(call_id)``, derived from the
  tunnel call id alone.  Request content is never part of the key, so no two
  calls — not even byte-identical ones — share an entry, a buffer or a
  response.  A harness retry arrives under a new call id and re-executes the
  upstream (master semantics).
* Only inference requests get entries; non-inference traffic is visible
  to the trigger through the in-flight tracker, not through this table.
* Consumption happens on fully successful delivery, or by the call
  registry's watchdog once nothing more will happen for the call; until then
  an interrupted delivery keeps the entry so the call's own continuation can
  resume it.
* Memory governance: a total-bytes ceiling gates new triggers and a
  per-response ceiling marks oversized entries as non-candidates; oversized
  streaming responses fall back to pass-through (handled by the S&F layer).

Concurrency: every mutation happens on the TunnelClient event-loop thread
(control-plane calls run on separate worker threads);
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
    "call_key",
]

IN_PROGRESS = "in_progress"
SOLIDIFIED = "solidified"

#: D12 defaults; both are InferenceWaitPolicy-overridable.
DEFAULT_TOTAL_BYTES_LIMIT = 256 * 1024 * 1024
DEFAULT_SINGLE_RESPONSE_LIMIT = 32 * 1024 * 1024


def call_key(call_id: str) -> bytes:
    """Parking key of one tunnel call: a digest of the call id alone.

    Request content is deliberately excluded.  Keying by content made
    byte-identical calls share one entry — and one accumulation buffer —
    so concurrent identical requests wrote into the same bytes.  The
    ``call\\0`` prefix keeps this domain separate from any other digest
    used as a registry key.
    """
    return hashlib.sha256(b"call\x00" + call_id.encode("utf-8")).digest()


@dataclass(frozen=True)
class SolidifiedResponse:
    """A terminal upstream response, ready for delivery to its own call.

    ``body`` holds the complete payload; for streaming (SSE) responses it is
    the exact original byte sequence, so a delivery that starts after the
    stream ended (a post-resume continuation) re-emits identical frames.
    """

    status: int
    headers: Tuple[Tuple[str, str], ...]
    body: bytes

    @property
    def byte_size(self) -> int:
        return len(self.body)


class ParkingEntry:
    """One parked inference call, addressed by its key (``call_key``)."""

    __slots__ = (
        "env_id",
        "fingerprint",
        "over_size",
        "response",
        "state",
        "_buffer",
    )

    def __init__(self, request_fingerprint: bytes, env_id: str):
        self.fingerprint = request_fingerprint
        self.env_id = env_id
        self.state = IN_PROGRESS
        # Accumulated upstream bytes for a streaming (S&F) response; the
        # buffer *is* the future SolidifiedResponse body (the normal
        # buffer and the parking buffer are the same memory).
        self._buffer: Optional[bytearray] = None
        self.response: Optional[SolidifiedResponse] = None
        # Oversized: never a trigger candidate; its streaming response
        # falls back to pass-through.
        self.over_size = False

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
        error back to the harness rather than losing it.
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
        always finds the request parked here (creation timing).  The key
        identifies one call (``call_key``); an existing entry under the same
        key is returned unchanged, and different calls never collide.
        """
        entry = self._entries.get(request_fingerprint)
        if entry is not None:
            return entry
        entry = ParkingEntry(request_fingerprint, env_id)
        self._entries[request_fingerprint] = entry
        return entry

    # -- memory governance ------------------------------------------------------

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
        """Whether new triggers may still be admitted (fail-safe).

        Returning False means "give up triggering this round rather than
        risking OOM" — existing entries keep their normal lifecycle.
        """
        return self.total_bytes <= self.total_bytes_limit

    @staticmethod
    def mark_over_size(entry: ParkingEntry) -> None:
        """Flag a single response exceeding the per-response ceiling.

        The entry is no longer a trigger candidate and a streaming response
        falls back to pass-through (handled by the S&F layer).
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
        """Terminal environment state: drop all of its entries."""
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
