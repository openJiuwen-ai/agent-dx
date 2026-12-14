"""Exercise the unprivileged bootstrap image builder with real EROFS tools."""
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / "bootstrap.py"


@unittest.skipUnless(all(shutil.which(name) for name in ("cc", "mkfs.erofs", "fsck.erofs", "dump.erofs", "readelf")),
                     "native compiler and EROFS tools required")
class BootstrapTest(unittest.TestCase):
    def test_reproducible_minimal_image(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            executable = root / "execd"
            subprocess.run([shutil.which("cc"), "-static", "-o", executable, "-xc", "-"],
                           input=b"int main(void) { return 0; }", check=True)
            images = []
            for index in range(3):
                output = root / str(index)
                args = [sys.executable, SCRIPT, "--binary", executable, "--output-dir", output]
                if index == 2:
                    args.extend(["--envd-binary", executable])
                subprocess.run(args, check=True)
                image = output / "adx-runtime-bootstrap.img"
                digest = hashlib.sha256(image.read_bytes()).hexdigest()
                self.assertEqual(json.loads(image.with_suffix(".json").read_text())["sha256"], digest)
                images.append(digest)
                extracted = output / "tree"
                subprocess.run([shutil.which("fsck.erofs"), "--no-preserve-owner", "--preserve-perms",
                                f"--extract={extracted}", image], check=True)
                names = {"usr", "usr/local", "usr/local/bin", "usr/local/bin/adx-execd"}
                if index == 2:
                    names.add("usr/local/bin/envd")
                self.assertEqual({str(p.relative_to(extracted)) for p in extracted.rglob("*")}, names)
                for path in [extracted, *extracted.rglob("*")]:
                    self.assertEqual(path.stat().st_mode & 0o7777, 0o555)
                    guest_path = "/" + str(path.relative_to(extracted)).strip(".")
                    info = subprocess.check_output([shutil.which("dump.erofs"), "--path=" + guest_path, image],
                                                   text=True)
                    self.assertRegex(info, r"Uid: 0\s+Gid: 0\s+Access: 0555")
                for path in [extracted, extracted / "usr", extracted / "usr/local", extracted / "usr/local/bin"]:
                    path.chmod(0o755)
            self.assertEqual(images[0], images[1])
            self.assertNotEqual(images[0], images[2])
