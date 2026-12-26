"""Negative evidence for the OwnerFs multi-role probes."""

from pathlib import Path
import sys
import unittest
from unittest.mock import patch

with patch.object(sys, "path", [str(Path(__file__).resolve().parents[1]), *sys.path]):
    from suites.ownerfs import test_generation as generation
    from suites.ownerfs import test_lifecycle as lifecycle
    from suites.ownerfs import test_watch as watch


class OwnerLifecycleTests(unittest.TestCase):
    def test_recovery_requires_the_right_home_name_and_generation(self):
        location = {"root_id": "root-7879", "root_epoch": 12, "home_node_id": "node-a", "status": "serving"}
        self.assertEqual(lifecycle.check_root(location, "xy", "node-a", 12), 12)
        for change in ({"home_node_id": "node-b"}, {"root_id": "root-78"}, {"root_epoch": 13},
                       {"root_epoch": 0}, {"status": "unavailable"}):
            with self.subTest(change=change), self.assertRaises(AssertionError):
                lifecycle.check_root(dict(location, **change), "xy", "node-a", 12)

    def test_wrong_owner_or_outlet_cannot_satisfy_a_recreated_generation(self):
        body = {"owner": "xy", "node_id": "node-a", "epoch": 12, "access_path": "/out/xy",
                "uid": 1001, "gid": 1001, "mode": "0700", "state": "ready"}
        expected = ("xy", "node-a", "/out/xy", 1001, 1001, 12)
        generation.check_generation(body, *expected)
        for change in ({"owner": "ab"}, {"node_id": "node-b"}, {"epoch": 11}, {"access_path": "/old/xy"},
                       {"uid": 0}, {"mode": "0777"}, {"state": "unknown"}):
            with self.subTest(change=change), self.assertRaises(AssertionError):
                generation.check_generation(dict(body, **change), *expected)

    def test_path_resolution_requires_the_live_owner_and_home(self):
        ready = {"owner": "xy", "node_id": "node-a", "state": "ready"}
        generation.check_location(ready, "xy", "node-a")
        for change in ({"owner": "ab"}, {"node_id": "node-b"}, {"state": "unavailable"}):
            with self.subTest(change=change), self.assertRaises(AssertionError):
                generation.check_location(dict(ready, **change), "xy", "node-a")

    def test_an_unrelated_conflict_cannot_satisfy_late_delete(self):
        refusal = {"error": "workspace_conflict", "message": "workspace epoch differs from the delete request"}
        generation.check_stale_delete(refusal)
        for change in ({"message": "unrelated conflict"}, {"error": "owner_conflict"}):
            with self.subTest(change=change), self.assertRaises(AssertionError):
                generation.check_stale_delete(dict(refusal, **change))

    def test_command_poll_pause_must_span_a_real_compaction(self):
        before = {"revision": 10}
        watch.check_lag(before, {"revision": 16, "watch_floor": 12})
        for floor in (0, 9, 10, 17):
            with self.subTest(floor=floor), self.assertRaises(AssertionError):
                watch.check_lag(before, {"revision": 16, "watch_floor": floor})

    def test_copy_requires_real_home_rpc_and_exact_backend_bytes(self):
        lifecycle.check_copy(1024, 1024, 2)
        for actual, calls in ((0, 1), (1023, 1), (1024, 0), (1025, 2)):
            with self.subTest(actual=actual, calls=calls), self.assertRaises(AssertionError):
                lifecycle.check_copy(1024, actual, calls)

    def test_directory_requires_all_entries_and_multiple_pages(self):
        lifecycle.check_scan(["one", "two"], ["two", "one"], 2)
        for actual, pages in ((["one", "two"], 1), (["one", "one"], 2),
                              (["one", "two", "one"], 3), (["one", "other"], 3)):
            with self.subTest(actual=actual, pages=pages), self.assertRaises(AssertionError):
                lifecycle.check_scan(["one", "two"], actual, pages)
