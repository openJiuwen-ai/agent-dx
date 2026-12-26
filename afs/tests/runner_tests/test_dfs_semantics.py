"""Negative checks for the DFS visibility probes, without mounting a filesystem."""

import hashlib
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock, patch

with patch.object(sys, "path", [str(Path(__file__).resolve().parents[1]), *sys.path]):
    from suites.dfs import test_semantics as semantics


class VisibilityTests(unittest.TestCase):
    def test_equal_length_wrong_bytes_are_rejected_on_either_read(self):
        payload = b"prefix--A--suffix"
        damaged = b"prefix--B--suffix"
        for first, second in ((payload, damaged), (damaged, payload)):
            result = {"first": len(first), "second": len(second),
                      "first_sha256": hashlib.sha256(first).hexdigest(),
                      "second_sha256": hashlib.sha256(second).hexdigest()}
            with self.subTest(result=result), self.assertRaises(AssertionError):
                semantics.check_held_reader(result, payload)
        result["first_sha256"] = result["second_sha256"]
        semantics.check_held_reader(result, payload)

    def test_sync_calls_have_independent_writers_held_until_peer_read(self):
        cluster = Mock()
        cluster.workspace.return_value = "/workspace"
        cluster.await_helper_signal.side_effect = [{"operation": op, "bytes": 4096} for op in ("fsync", "fdatasync")]
        with patch.object(semantics, "sync_callbacks", side_effect=[0, 1, 1, 2]):
            semantics.fsync_error_free_path(cluster)
        operations = [(name, args[0]) for name, args, _ in cluster.method_calls
                      if name in ("spawn_python", "read", "helper_signal", "wait_helper")]
        self.assertEqual(operations, [
            ("spawn_python", "A"), ("read", "B"), ("helper_signal", "sem-fsync"), ("wait_helper", "sem-fsync"),
            ("spawn_python", "A"), ("read", "B"), ("helper_signal", "sem-fdatasync"), ("wait_helper", "sem-fdatasync"),
        ])
        self.assertEqual([call.args[4] for call in cluster.spawn_python.call_args_list], ["fsync", "fdatasync"])
        self.assertNotEqual(cluster.read.call_args_list[0].args[2], cluster.read.call_args_list[1].args[2])

    def test_missing_sync_callback_fails_even_if_other_writes_are_visible(self):
        cluster = Mock()
        cluster.workspace.return_value = "/workspace"
        cluster.await_helper_signal.return_value = {"operation": "fsync", "bytes": 4096}
        with patch.object(semantics, "sync_callbacks", return_value=12), \
                self.assertRaisesRegex(AssertionError, "fsync"):
            semantics.fsync_error_free_path(cluster)
        cluster.helper_signal.assert_called_once()
        cluster.wait_helper.assert_called_once()
