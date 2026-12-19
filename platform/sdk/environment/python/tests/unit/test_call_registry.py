"""Unit tests for the call registry (settlement and rescue-window rules).

Pure-logic tests with an injected clock; the parking registry is real but
small.  The settlement semantics under test: an entry is consumed only
when every attached call settled delivered — a failed settlement keeps
the entry through the rescue window so the failed caller's retry rides
the cache instead of re-billing the upstream (review R2-4).
"""

import unittest

from adx_environment.call_registry import CallRegistry
from adx_environment.parking import ParkingRegistry, fingerprint


class _Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class CallRegistrySettlementTests(unittest.TestCase):
    def setUp(self):
        self.clock = _Clock()
        self.parking = ParkingRegistry()
        self.registry = CallRegistry(self.parking, clock=self.clock)
        self.fp = fingerprint("POST", "/v1/chat/completions", b'{"m":1}')
        self.parking.create(self.fp, "env-1")
        self.parking.solidify(self.fp, 200, (), b"resp")

    def _register(self, *call_ids):
        entry = self.parking.lookup(self.fp)
        for call_id in call_ids:
            self.registry.register(call_id, self.fp, entry)

    def test_failed_settlement_keeps_entry_when_peer_settles_delivered(self):
        # R2-4: A fails (harness connection died mid-body), B delivers.
        # The last outstanding call settling delivered must NOT consume
        # the entry: A may retry inside the rescue window and should be
        # served from the cache (no second upstream billing).
        self._register("a", "b")
        self.registry.settle("a", False)
        self.registry.settle("b", True)
        self.assertEqual(len(self.parking), 1, "entry consumed despite A's failed settlement")
        self.registry.sweep()  # inside the window: still retained
        self.assertEqual(len(self.parking), 1)

    def test_failed_window_expiry_spares_entry_with_live_peer(self):
        # R2-4 follow-up: A settles failed, B is still COLLECTING when A's
        # rescue window expires.  The sweep must not evict the entry out
        # from under the live peer — a matching request would miss the
        # in-progress entry and start a second upstream inference, and the
        # collector's later solidify would write into the removed entry.
        self._register("a", "b")
        self.registry.settle("a", False)   # t=1000
        self.clock.advance(301.0)          # A's window expired; B collecting
        self.registry.sweep()
        self.assertEqual(
            len(self.parking), 1,
            "expired failure window evicted an entry with a live attached call",
        )
        self.assertIsNotNone(self.parking.lookup(self.fp), "entry removed under B")
        # The peer finishes (delivered): the expired failed anchor now
        # governs — the next sweep releases.
        self.registry.settle("b", True)
        self.registry.sweep()
        self.assertEqual(
            len(self.parking), 0,
            "entry never released after the live peer settled",
        )

    def test_failed_settlement_releases_entry_after_rescue_window(self):
        # The failed caller's retention is bounded by the rescue window:
        # once it expires, the sweep releases the entry (a later retry
        # re-executes upstream — the honest billed outcome).
        self._register("a", "b")
        self.registry.settle("a", False)
        self.registry.settle("b", True)
        self.clock.advance(301.0)
        self.registry.sweep()
        self.assertEqual(len(self.parking), 0, "entry not released after the window")

    def test_all_delivered_consumes_immediately(self):
        # Contract unchanged: every attached call settled delivered →
        # the cache is freed right away.
        self._register("a", "b")
        self.registry.settle("a", True)
        self.registry.settle("b", True)
        self.assertEqual(len(self.parking), 0, "entry not consumed after all-delivered")

    def test_single_failed_settlement_retains_then_releases(self):
        # Lone caller fails: the entry stays for its rescue window too.
        self._register("a")
        self.registry.settle("a", False)
        self.assertEqual(len(self.parking), 1, "entry consumed on the caller's failure")
        self.clock.advance(301.0)
        self.registry.sweep()
        self.assertEqual(len(self.parking), 0, "entry not released after the window")

    def test_settle_is_idempotent_for_replayed_acks(self):
        # execd replays call_ack frames after reconnects; a duplicate
        # settlement must be a no-op (including the consume decision).
        self._register("a")
        self.registry.settle("a", True)
        consumed = len(self.parking) == 0
        record = self.registry.settle("a", True)
        self.assertIsNone(record)
        self.assertEqual(consumed, len(self.parking) == 0)


if __name__ == "__main__":
    unittest.main()
