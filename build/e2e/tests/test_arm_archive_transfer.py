"""Exercise the actual archive handoff, including incomplete/corrupt downloads."""
import hashlib
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]


class ArmArchiveTransferTests(unittest.TestCase):
    def test_roundtrip_and_reject_damaged_chunks(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            archives = {name: os.urandom(9 * 1024 * 1024 + 13)
                        for name in ("adx-release.tar.gz", "adx-execd.tar.gz")}
            for name, data in archives.items():
                (root / name).write_bytes(data)
                (root / (name + ".sha256")).write_text(hashlib.sha256(data).hexdigest() + "  " + name + "\n")
            script = ROOT / ".buildkite/arm-archive-transfer.sh"

            def run(action):
                return subprocess.run([shutil.which("bash"), str(script), action, str(root)],
                                      capture_output=True, text=True)
            packed = run("pack")
            self.assertEqual(packed.returncode, 0, packed.stderr)
            self.assertEqual(len(list((root / "transfer").glob("*.part-*"))), 4)
            for name in archives:
                (root / name).unlink()
            restored = run("restore")
            self.assertEqual(restored.returncode, 0, restored.stderr)
            for name, data in archives.items():
                self.assertEqual((root / name).read_bytes(), data)
            chunk = next((root / "transfer").glob("adx-release.tar.gz.part-*"))
            original = chunk.read_bytes()
            chunk.write_bytes(b"corrupt")
            self.assertNotEqual(run("restore").returncode, 0)
            chunk.write_bytes(original)
            chunk.unlink()
            self.assertNotEqual(run("restore").returncode, 0)
