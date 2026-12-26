"""Negative controls for the DFS Meta recovery case; no product results are simulated."""

import io
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch
from pathlib import Path

with patch.object(sys, "path", [str(Path(__file__).resolve().parents[1]), *sys.path]):
    from tools import meta_history as history
    from tools import meta_history_wal as wal
    from tools import version_switch


class MetaHistoryTests(unittest.TestCase):
    def test_selector_is_opt_in(self):
        self.assertEqual(version_switch.selected_cases(None), (("ownerfs", "upgrade_rollback"),
                                                               ("dfs", "upgrade_rollback")))
        self.assertEqual(version_switch.selected_cases(history.CASE), (("dfs", "meta_history_recovery"),))
        self.assertEqual(version_switch.selected_cases(version_switch.DFS_IN_PLACE_CASE),
                         (("dfs", "in_place_rollback"),))

    def test_missing_checkpoint_recovery_cannot_pass_even_if_all_recorded_phases_pass(self):
        cluster = Mock(roles=(), meta_store_toml='meta_store = "local-file"\n')
        cluster.cleanup.return_value = {"status": "PASS", "errors": []}

        def omit_checkpoint_recovery(_cluster, _inputs, _version, phases):
            phases.update({name: {"status": "passed"} for name in history.PHASES[:-1]})

        with tempfile.TemporaryDirectory() as directory, \
                patch.object(version_switch, "artifact_pair", return_value=({}, {})), \
                patch.object(version_switch, "validate"), \
                patch.object(version_switch, "Cluster", return_value=cluster), \
                patch.object(history, "exercise", side_effect=omit_checkpoint_recovery):
            root = Path(directory)
            cases, errors = version_switch.exercise({}, root, root, root / "output",
                                                     selection=version_switch.selected_cases(history.CASE))
        self.assertEqual(errors, [])
        self.assertEqual(cases[0]["status"], "failed")
        self.assertIn("incomplete Meta history phases", cases[0]["error"])
        cluster.cleanup.assert_called_once()

    def test_only_committed_file_decisions_are_evidence(self):
        # postcard prefix: envelope v3, StoreIdentity, sequence, base, term, previous_hash.
        header = bytes([3]) + bytes(48) + bytes([8, 7, 1]) + bytes(32)
        for variant, op, expected in ((0, 25, "full"), (2, 25, "append"), (0, 10, None)):
            payload = header + bytes([variant, 5, 1]) + b"a" + bytes([1]) + b"b" + bytes([op])
            self.assertEqual(wal.commit_prefix(io.BytesIO(payload)), (8, expected))
        for bad in (b"", header[:-1], header + bytes([7]), header + bytes([0, 6])):
            with self.assertRaises(ValueError):
                wal.commit_prefix(io.BytesIO(bad))

    def test_layout_must_come_from_its_own_mutation_window(self):
        windows = [("append", 5, 8), ("full", 8, 10), ("append", 11, 14)]
        history.verify_layouts(windows, [[6, "append"], [9, "full"], [12, "append"]])
        for bad in ([], [[6, "append"], [9, "full"]], [[6, "append"], [8, "full"], [12, "append"]],
                    [[6, "append"], [9, "append"], [12, "append"]]):
            with self.assertRaises(AssertionError):
                history.verify_layouts(windows, bad)

    def test_require_two_separate_retirement_intervals_and_checkpoint_progress(self):
        points = [{"checkpoint_sequence": 10, "watch_events_evicted_total": 3, "request_evictions_total": 0},
                  {"checkpoint_sequence": 20, "watch_events_evicted_total": 4, "request_evictions_total": 2},
                  {"checkpoint_sequence": 30, "watch_events_evicted_total": 6, "request_evictions_total": 5}]
        self.assertTrue(history.turnover_complete(points))
        self.assertFalse(history.turnover_complete(points[:2]))
        for field in points[-1]:
            with self.subTest(field=field):
                last = dict(points[-1])
                last[field] = points[1][field]
                self.assertFalse(history.turnover_complete([*points[:-1], last]))
