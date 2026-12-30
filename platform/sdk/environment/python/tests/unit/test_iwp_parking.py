"""Unit tests for the parking registry."""

import unittest

from adx_environment.parking import (
    IN_PROGRESS,
    SOLIDIFIED,
    ParkingRegistry,
    call_key,
)


class CallKeyTests(unittest.TestCase):
    def test_key_is_derived_from_the_call_id_alone(self):
        # One entry per call: the key cannot depend on request content,
        # because no request content is involved in deriving it.
        self.assertIsInstance(call_key("call-1"), bytes)
        self.assertEqual(len(call_key("call-1")), 32)
        self.assertEqual(call_key("call-1"), call_key("call-1"))

    def test_distinct_calls_never_collide(self):
        keys = {call_key(f"call-{n}") for n in range(1000)}
        self.assertEqual(len(keys), 1000)

    def test_call_ids_are_encoded_without_lossy_normalization(self):
        # Case and unicode both survive: ids are opaque strings.
        self.assertNotEqual(call_key("A"), call_key("a"))
        self.assertNotEqual(call_key("é"), call_key("é".upper()))


class ParkingRegistryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.registry = ParkingRegistry(
            total_bytes_limit=1000, single_response_limit=100
        )
        self.key = call_key("call-1")

    def test_create_before_upstream_call(self):
        entry = self.registry.create(self.key, "env-1")
        self.assertEqual(entry.state, IN_PROGRESS)
        self.assertIsNone(entry.response)

    def test_same_key_is_idempotent(self):
        first = self.registry.create(self.key, "env-1")
        second = self.registry.create(self.key, "env-1")
        self.assertIs(first, second)
        self.assertEqual(self.registry.entry_count, 1)

    def test_distinct_calls_get_distinct_entries(self):
        # Byte-identical requests arrive under distinct call ids: they must
        # never share an entry (a shared entry also shares the accumulation
        # buffer, and two collectors then interleave their bytes).
        first = self.registry.create(call_key("call-1"), "env-1")
        second = self.registry.create(call_key("call-2"), "env-1")
        self.assertIsNot(first, second)
        self.assertIsNot(first.open_buffer(), second.open_buffer())
        first.open_buffer().extend(b"first")
        second.open_buffer().extend(b"second")
        self.assertEqual(bytes(first.buffer), b"first")
        self.assertEqual(bytes(second.buffer), b"second")

    def test_solidify_transitions_state(self):
        entry = self.registry.create(self.key, "env-1")
        self.registry.solidify(self.key, 200, (("content-type", "application/json"),), b"ok")
        self.assertEqual(entry.state, SOLIDIFIED)
        self.assertEqual(entry.response.body, b"ok")

    def test_solidify_marks_oversize(self):
        entry = self.registry.create(self.key, "env-1")
        self.registry.solidify(self.key, 200, (), b"x" * 200)
        self.assertTrue(entry.over_size)
        self.assertFalse(self.registry.is_trigger_candidate(entry))

    def test_total_limit_blocks_new_triggers(self):
        self.registry.create(self.key, "env-1")
        self.registry.solidify(self.key, 200, (), b"x" * 600)
        self.assertTrue(self.registry.within_total_limit())
        other = call_key("call-2")
        self.registry.create(other, "env-1")
        self.registry.solidify(other, 200, (), b"y" * 500)
        self.assertFalse(self.registry.within_total_limit())

    def test_consume_removes_entry_and_bytes(self):
        self.registry.create(self.key, "env-1")
        self.registry.solidify(self.key, 200, (), b"data")
        self.assertEqual(self.registry.total_bytes, 4)
        self.registry.consume(self.key)
        self.assertEqual(self.registry.entry_count, 0)
        self.assertEqual(self.registry.total_bytes, 0)
        self.assertIsNone(self.registry.lookup(self.key))

    def test_solidify_unknown_key_returns_none(self):
        self.assertIsNone(self.registry.solidify(b"\x01", 200, (), b"x"))

    def test_drop_env_clears_only_that_env(self):
        self.registry.create(self.key, "env-1")
        other = call_key("call-2")
        self.registry.create(other, "env-2")
        removed = self.registry.drop_env("env-1")
        self.assertEqual(removed, 1)
        self.assertIsNotNone(self.registry.lookup(other))

    def test_clear_empties_everything(self):
        self.registry.create(self.key, "env-1")
        self.registry.clear()
        self.assertEqual(self.registry.entry_count, 0)
        self.assertEqual(self.registry.total_bytes, 0)


if __name__ == "__main__":
    unittest.main()
