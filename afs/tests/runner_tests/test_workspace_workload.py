"""The standalone measurement must not publish results when the tested data drifted."""

from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

with patch.object(sys, "path", [str(Path(__file__).resolve().parents[1]), *sys.path]):
    from tools.workspace_workload import run, stats


class WorkspaceWorkloadTests(unittest.TestCase):
    def test_missing_empty_and_damaged_samples_fail(self):
        with self.assertRaises(ValueError):
            stats([])
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "work"
            result = run("publish", path, "first")
            self.assertEqual(result["operations"]["fsync"]["count"], 128)
            sample = run("verify", path, "first")
            self.assertEqual(sample["first"]["sha256"], sample["repeat"]["sha256"])
            with self.assertRaisesRegex(ValueError, "wrong data"):
                run("verify", path, "different generation")
            target = path / "item-0042"
            original = target.read_bytes()
            target.write_bytes(original[:-1] + bytes([original[-1] ^ 1]))
            with self.assertRaisesRegex(ValueError, "item-0042"):
                run("remove", path, "first")
            self.assertEqual(len(list(path.iterdir())), 128)
            target.unlink()
            with self.assertRaisesRegex(ValueError, "file set"):
                run("verify", path, "first")
            target.write_bytes(original)
            run("remove", path, "first")
            self.assertFalse(path.exists())

    def test_latency_quantiles_and_count(self):
        self.assertEqual(stats(range(100, 0, -1)), {"count": 100, "p50_ns": 50, "p95_ns": 95, "p99_ns": 99})
