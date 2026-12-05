"""Unit tests for the parking registry (M3, design §5.2(c)/D5-D7/D12)."""

import unittest

from adx_environment.parking import (
    IN_PROGRESS,
    SOLIDIFIED,
    ParkingRegistry,
    fingerprint,
)


class FingerprintTests(unittest.TestCase):
    def test_method_normalization(self):
        self.assertEqual(
            fingerprint("post", "/p?x=1", b"b"),
            fingerprint("POST", "/p?x=1", b"b"),
        )

    def test_query_and_body_participate(self):
        base = fingerprint("POST", "/p", b"b")
        self.assertNotEqual(base, fingerprint("POST", "/p?x=1", b"b"))
        self.assertNotEqual(base, fingerprint("POST", "/p", b"b2"))

    def test_empty_and_none_body_equivalent(self):
        self.assertEqual(fingerprint("POST", "/p", b""), fingerprint("POST", "/p", None))


class ParkingRegistryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.registry = ParkingRegistry(
            total_bytes_limit=1000, single_response_limit=100
        )
        self.fp = fingerprint("POST", "/v1/chat/completions", b'{"m":1}')

    def test_create_before_upstream_call(self):
        entry = self.registry.create(self.fp, "env-1")
        self.assertEqual(entry.state, IN_PROGRESS)
        self.assertIsNone(entry.response)

    def test_byte_identical_requests_share_entry(self):
        first = self.registry.create(self.fp, "env-1")
        second = self.registry.create(self.fp, "env-2")
        self.assertIs(first, second)

    def test_solidify_transitions_state(self):
        entry = self.registry.create(self.fp, "env-1")
        self.registry.solidify(self.fp, 200, (("content-type", "application/json"),), b"ok")
        self.assertEqual(entry.state, SOLIDIFIED)
        self.assertEqual(entry.response.body, b"ok")

    def test_solidify_marks_oversize(self):
        entry = self.registry.create(self.fp, "env-1")
        self.registry.solidify(self.fp, 200, (), b"x" * 200)
        self.assertTrue(entry.over_size)
        self.assertFalse(self.registry.is_trigger_candidate(entry))

    def test_total_limit_blocks_new_triggers(self):
        self.registry.create(self.fp, "env-1")
        self.registry.solidify(self.fp, 200, (), b"x" * 600)
        self.assertTrue(self.registry.within_total_limit())
        other = fingerprint("POST", "/other", b"{}")
        self.registry.create(other, "env-1")
        self.registry.solidify(other, 200, (), b"y" * 500)
        self.assertFalse(self.registry.within_total_limit())

    def test_consume_removes_entry_and_bytes(self):
        self.registry.create(self.fp, "env-1")
        self.registry.solidify(self.fp, 200, (), b"data")
        self.assertEqual(self.registry.total_bytes, 4)
        self.registry.consume(self.fp)
        self.assertEqual(self.registry.entry_count, 0)
        self.assertEqual(self.registry.total_bytes, 0)
        self.assertIsNone(self.registry.lookup(self.fp))

    def test_dead_waiter_removed_entry_kept(self):
        entry = self.registry.create(self.fp, "env-1")
        waiter_a = entry.add_waiter("w-a")
        entry.add_waiter("w-b")
        self.assertEqual(len(entry.waiters), 2)
        entry.remove_waiter(waiter_a)
        self.assertEqual(entry.waiters, ("w-b",))  # entry survives

    def test_solidify_retains_waiters_for_delivery_layer(self):
        # Parking is passive storage: solidify records the terminal response
        # but never wakes waiters — that is the wiring layer's job (it owns
        # the event loop that resolves the asyncio.Future waiters; proven
        # end-to-end by tests/test_iwp_wiring.py).  Registry contract: a
        # waiter registered before solidification survives it, so delivery
        # can still resolve it from the solidified response.
        entry = self.registry.create(self.fp, "env-1")
        waiter = object()
        entry.add_waiter(waiter)
        self.registry.solidify(self.fp, 200, (), b"ok")
        self.assertEqual(entry.waiters, (waiter,))  # wake is wiring's call
        self.assertIsNotNone(entry.response)

    def test_solidify_unknown_fingerprint_returns_none(self):
        self.assertIsNone(self.registry.solidify(b"\x01", 200, (), b"x"))

    def test_drop_env_clears_only_that_env(self):
        self.registry.create(self.fp, "env-1")
        other = fingerprint("POST", "/other", b"{}")
        self.registry.create(other, "env-2")
        removed = self.registry.drop_env("env-1")
        self.assertEqual(removed, 1)
        self.assertIsNotNone(self.registry.lookup(other))

    def test_clear_empties_everything(self):
        self.registry.create(self.fp, "env-1")
        self.registry.clear()
        self.assertEqual(self.registry.entry_count, 0)
        self.assertEqual(self.registry.total_bytes, 0)


if __name__ == "__main__":
    unittest.main()
