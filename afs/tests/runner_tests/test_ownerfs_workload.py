"""Small-file benchmark contracts, independent of product throughput."""

import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.path.append(str(Path(__file__).resolve().parents[1]))
from tools import ownerfs_workload as workload


class WorkspaceWorkloadTests(unittest.TestCase):
    def test_samples_and_digest_are_independent_of_worker_order(self):
        expected = hashlib.sha256()
        for index in range(35):
            name = f"shard-{index % 16:02d}/item-{index:08d}"
            expected.update(hashlib.sha256(f"v1/{name}".encode()).digest() * 128)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "tree"
            for workers in (1, 4, 16, 32):
                for action, keys in (("publish", {"create_write", "fsync", "close", "rename"}),
                                     ("verify", {"stat", "open", "read_close"}), ("remove", {"unlink"})):
                    result = workload.run(action, root, "v1", 35, workers)
                    self.assertEqual(result["action"], action)
                    self.assertEqual(result["files"], 35)
                    self.assertEqual(result["workers"], workers)
                    self.assertEqual(result["generation"], "v1")
                    self.assertEqual(result["sha256"], expected.hexdigest())
                    self.assertGreater(result["total_ns"], 0)
                    self.assertEqual(set(result["operations"]), keys)
                    if action == "verify":
                        self.assertGreater(result["list_ns"], 0)
                    for metric in result["operations"].values():
                        self.assertEqual(metric["count"], 35)
                        self.assertLessEqual(metric["p50_ns"], metric["p95_ns"])
                        self.assertLessEqual(metric["p95_ns"], metric["p99_ns"])
                self.assertFalse(root.exists())

    def test_refuses_wrong_generation_extra_files_and_equal_size_corruption_before_unlink(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "tree"
            workload.run("publish", root, "v1", 32, 4)
            with self.assertRaises(FileExistsError):
                workload.run("publish", root, "v2", 32, 4)
            with self.assertRaises(ValueError):
                workload.run("remove", root, "wrong", 32, 4)
            foreign = root / "shard-00" / "foreign"
            foreign.touch()
            with self.assertRaises(ValueError):
                workload.run("remove", root, "v1", 32, 4)
            foreign.unlink()
            original = root / "shard-15" / "item-00000031"
            body = bytearray(original.read_bytes())
            body[1200] ^= 1
            original.write_bytes(body)
            for action in ("verify", "remove"):
                with self.assertRaisesRegex(ValueError, "item-00000031"):
                    workload.run(action, root, "v1", 32, 4)
            self.assertEqual(len(list(root.glob("*/item-*"))), 32)

    def test_remove_does_not_follow_a_replaced_directory_or_file(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "tree"
            workload.run("publish", root, "v1", 4, 4)
            directory = root / "shard-03"
            for target in (root, directory, directory / "item-00000003"):
                saved = Path(temporary) / "saved"
                target.rename(saved)
                target.symlink_to(saved)
                with self.assertRaises(ValueError):
                    workload.run("remove", root, "v1", 4, 4)
                self.assertTrue(target.is_symlink())
                target.unlink()
                saved.rename(target)
            workload.run("verify", root, "v1", 4, 4)

    def test_invalid_inputs_create_no_files(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "tree"
            for files, workers in ((0, 1), (-1, 1), (4, 0), (4, 2), (4, 16), (True, 1), (4, True)):
                with self.subTest(files=files, workers=workers), self.assertRaises(ValueError):
                    workload.run("publish", root, "v1", files, workers)
            with self.assertRaises(ValueError):
                workload.run("publish", root, "", 4, 4)
            self.assertFalse(root.exists())

    def test_controller_python_command_emits_one_json_line_and_no_false_success(self):
        code = "import os,sys,json,hashlib,errno,stat\n" + Path(workload.__file__).read_text()
        with tempfile.TemporaryDirectory() as temporary:
            argv = [sys.executable, "-B", "-O", "-c", code, "publish", str(Path(temporary) / "tree"), "v1", "4", "4"]
            passed = subprocess.run(argv, capture_output=True, check=True, text=True)
            self.assertEqual(len(passed.stdout.splitlines()), 1)
            self.assertEqual(json.loads(passed.stdout)["action"], "publish")
            failed = subprocess.run(argv, capture_output=True, check=False, text=True)
            self.assertNotEqual(failed.returncode, 0)
            self.assertEqual(failed.stdout, "")
            self.assertIn("FileExistsError", failed.stderr)
