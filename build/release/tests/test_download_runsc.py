"""The qualified gVisor release must travel with every adjacent helper."""
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import patch

RELEASE = Path(__file__).resolve().parents[1]
MANIFEST_SPEC = importlib.util.spec_from_file_location("package_manifest", RELEASE / "package_manifest.py")
manifest = importlib.util.module_from_spec(MANIFEST_SPEC)
MANIFEST_SPEC.loader.exec_module(manifest)
with patch.dict(sys.modules, {"package_manifest": manifest}):
    SPEC = importlib.util.spec_from_file_location("download_runsc", RELEASE / "download_runsc.py")
    runsc = importlib.util.module_from_spec(SPEC)
    SPEC.loader.exec_module(runsc)

FILES = (
    "runsc", "containerd-shim-runsc-v1", "gvisor-bin/checkpointgofer",
    "gvisor-bin/gvisor-sentry-prewarmer", "gvisor-bin/gvisor_sentry",
    "gvisor-bin/runsc-fd-parking", "gvisor-bin/runsc-metric-server",
)


class DownloadTests(unittest.TestCase):
    def download(self, root, *, missing=None, wrong_machine=None, extra=None, bad_checksum=False):
        archive = root / "fixture.tar.bz2"
        elf = b"\x7fELF\x02\x01" + bytes(12) + (62).to_bytes(2, "little")
        with tarfile.open(archive, "w:bz2") as bundle:
            for name in (*FILES, *((extra,) if extra else ())):
                if name == missing:
                    continue
                data = elf if name != wrong_machine else elf[:18] + (183).to_bytes(2, "little")
                item = tarfile.TarInfo(name)
                item.size = len(data)
                bundle.addfile(item, io.BytesIO(data))
        digest = hashlib.sha512(archive.read_bytes()).hexdigest()
        target = "x86_64-unknown-linux-gnu"
        pins = json.loads(runsc.PIN.read_text())
        artifact = pins["gvisor"]["artifacts"][target]
        sha256 = hashlib.sha256(archive.read_bytes()).hexdigest()
        artifact.update(url=artifact["url"].replace(artifact["sha256"], sha256), sha256=sha256,
                        sha512="0" * 128 if bad_checksum else digest, bytes=archive.stat().st_size)
        pin = root / "artifacts.json"
        pin.write_text(json.dumps(pins))
        destination = root / "runtime/runsc"
        destination.parent.mkdir()

        def curl(args, **_kwargs):
            Path(args[args.index("--output") + 1]).write_bytes(archive.read_bytes())

        with patch.object(runsc.subprocess, "run", side_effect=curl):
            runsc.download(target, destination, pin)
        return destination

    def test_release_installs_only_matching_history_and_helpers(self):
        for target, versions in (
            ("x86_64-unknown-linux-gnu", ["akernel.3", "akernel.4"]),
            ("aarch64-unknown-linux-gnu", ["akernel.4"]),
        ):
            output = Path("stage/runsc")
            with self.subTest(target=target), patch.object(runsc, "install_bundle") as install:
                runsc.download_release(target, output)
                paths = [call.args[0] for call in install.call_args_list]
                self.assertEqual(paths, [output] + [output.parent / "history" / v / "runsc" for v in versions])
                for call in install.call_args_list:
                    path, artifact, machine = call.args
                    arch, expected = runsc.TARGETS[target]
                    self.assertEqual(machine, expected)
                    self.assertTrue(artifact["url"].endswith(f"/gvisor-{arch}.tar.bz2"))
                    if path != output:
                        self.assertIn(path.parent.name, artifact["url"])

    def test_mismatched_release_url_is_rejected_before_download(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            pins = json.loads(runsc.PIN.read_text())
            pins["gvisor"]["release"] = "release-20260101.0-akernel.999"
            pin = root / "artifacts.json"
            pin.write_text(json.dumps(pins))
            with patch.object(runsc.subprocess, "run") as curl, self.assertRaisesRegex(ValueError, "OBS"):
                runsc.download("aarch64-unknown-linux-gnu", root / "runsc", pin)
            curl.assert_not_called()

    def test_complete_release_is_installed_with_executable_helpers(self):
        with tempfile.TemporaryDirectory() as directory:
            output = self.download(Path(directory))
            for name in FILES:
                path = output.parent / name
                self.assertTrue(path.is_file(), name)
                self.assertEqual(path.stat().st_mode & 0o777, 0o755)

    def test_missing_helper_is_rejected_before_publication(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with self.assertRaisesRegex(ValueError, "file set"):
                self.download(root, missing="gvisor-bin/runsc-fd-parking")
            self.assertEqual(list((root / "runtime").iterdir()), [])

    def test_helper_architecture_is_verified(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with self.assertRaisesRegex(ValueError, "architecture"):
                self.download(root, wrong_machine="gvisor-bin/gvisor_sentry")
            self.assertEqual(list((root / "runtime").iterdir()), [])

    def test_archive_traversal_is_rejected_before_publication(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with self.assertRaisesRegex(ValueError, "archive entry"):
                self.download(root, extra="../escape")
            self.assertFalse((root / "escape").exists())
            self.assertEqual(list((root / "runtime").iterdir()), [])

    def test_archive_checksum_is_verified_before_unpacking(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with self.assertRaisesRegex(ValueError, "SHA512"):
                self.download(root, bad_checksum=True)
            self.assertEqual(list((root / "runtime").iterdir()), [])


if __name__ == "__main__":
    unittest.main()
