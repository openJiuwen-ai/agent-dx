"""The project and neighbor probe must reject missing work, bad bytes and worker errors."""

import importlib.util
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

TOOL = Path(__file__).resolve().parents[1] / "tools" / "ownerfs_project.py"
SPEC = importlib.util.spec_from_file_location("ownerfs_project", TOOL)
project = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(project)


class ProjectTests(unittest.TestCase):
    def test_fresh_directory_only_and_invalid_duration_never_touch_data(self):
        with tempfile.TemporaryDirectory() as tmp:
            existing = Path(tmp) / "existing"
            existing.mkdir()
            keep = existing / "editor.py"
            keep.write_bytes(b"customer")
            with self.assertRaises(FileExistsError):
                project.run(existing, 1)
            for value in (True, 0, 601, 1.2):
                with self.subTest(seconds=value), self.assertRaises(ValueError):
                    project.run(Path(tmp) / "new", value)
            self.assertEqual(keep.read_bytes(), b"customer")
            self.assertFalse((Path(tmp) / "new").exists())

    def test_project_scan_rejects_corruption_and_unexpected_names(self):
        with tempfile.TemporaryDirectory() as tmp:
            tree = Path(tmp) / "vendor"
            archive, expected = project.package()
            project.unpack(tree, archive)
            project.scan(tree, expected)
            item = tree / next(iter(expected))
            body = item.read_bytes()
            item.write_bytes(body[:-1] + bytes([body[-1] ^ 1]))
            with self.assertRaisesRegex(ValueError, "content"):
                project.scan(tree, expected)
            item.write_bytes(body)
            extra = tree / "extra"
            extra.touch()
            with self.assertRaisesRegex(ValueError, "entries"):
                project.scan(tree, expected)
            extra.unlink()
            extra.mkdir()
            with self.assertRaisesRegex(ValueError, "entries"):
                project.scan(tree, expected)
            extra.rmdir()
            item.unlink()
            with self.assertRaisesRegex(ValueError, "entries"):
                project.scan(tree, expected)

    def test_background_failure_reaches_caller_and_only_owned_tree_is_removed(self):
        with tempfile.TemporaryDirectory() as tmp:
            keep = Path(tmp) / "keep"
            keep.write_bytes(b"other")
            fresh = Path(tmp) / "owned"
            with patch.object(project, "background", side_effect=OSError("neighbor failed")), \
                    self.assertRaisesRegex(OSError, "neighbor failed"):
                project.run(fresh, 1)
            self.assertEqual(keep.read_bytes(), b"other")
            self.assertFalse(fresh.exists())
            self.assertFalse(any(t.name.startswith("afs-neighbor") for t in threading.enumerate()))

    def test_no_verified_overlapping_write_is_an_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            fresh = Path(tmp) / "owned"
            empty = {"start_ns": 100, "end_ns": 110}
            with patch.object(project, "background", return_value=([95, 115], {})), \
                    patch.object(project, "foreground", return_value=empty), \
                    self.assertRaisesRegex(ValueError, "no verified neighbor progress"):
                project.run(fresh, 1)
            self.assertFalse(fresh.exists())

    def test_damaged_reopen_cannot_produce_measurement(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(Path, "read_bytes", return_value=b"wrong"):
            with self.assertRaisesRegex(ValueError, "readback"):
                project.save(Path(tmp) / "current", b"expected")

    def test_measurements_include_verified_background_overlap_and_recovery(self):
        with tempfile.TemporaryDirectory() as tmp:
            fresh = Path(tmp) / "run"
            with patch.object(project, "BACKGROUND_BYTES", 65536):
                report = project.run(fresh, 1)
            self.assertFalse(fresh.exists())
            self.assertEqual(set(report["metrics"]), set(project.METRICS))
            for value in report["metrics"].values():
                self.assertGreater(value, 0)
            self.assertEqual(report["project"]["files"], 32)
            self.assertGreater(report["background"]["overlap_count"], 0)
            self.assertEqual(report["foreground"]["before"]["count"], 24)
            self.assertEqual(report["foreground"]["after"]["count"], 24)
            self.assertGreaterEqual(report["foreground"]["loaded"]["elapsed_ns"], 10**9)
            for value in report["foreground"].values():
                self.assertGreaterEqual(value["p99_ns"], value["p95_ns"])
                self.assertGreaterEqual(value["max_no_progress_ns"], value["p99_ns"])
