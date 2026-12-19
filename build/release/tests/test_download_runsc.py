"""The qualified gVisor release must travel with every adjacent helper."""
import hashlib
import importlib.util
import io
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
        pins = {"fixture": (
            "https://example.invalid/gvisor.tar.bz2", hashlib.sha256(archive.read_bytes()).hexdigest(),
            "0" * 128 if bad_checksum else digest, 62,
        )}
        destination = root / "runtime/runsc"
        destination.parent.mkdir()

        def curl(args, **_kwargs):
            Path(args[args.index("--output") + 1]).write_bytes(archive.read_bytes())

        with patch.object(runsc, "ARTIFACTS", pins), patch.object(runsc.subprocess, "run", side_effect=curl):
            runsc.download("fixture", destination)
        return destination

    def test_downloads_are_pinned_by_target(self):
        with tempfile.TemporaryDirectory() as directory:
            for target, url in (
                ("x86_64-unknown-linux-gnu",
                 "https://gitcode.com/zhouyuhw/gvisor/releases/download/"
                 "release-20261216.0-demand-restore.2/gvisor-amd64.tar.bz2"),
                ("aarch64-unknown-linux-gnu",
                 "https://gitcode.com/zhouyuhw/gvisor/releases/download/"
                 "release-20261216.0-demand-restore.2/gvisor-arm64.tar.bz2"),
            ):
                with self.subTest(target=target), patch.object(runsc.subprocess, "run", side_effect=OSError) as curl:
                    with self.assertRaises(OSError):
                        runsc.download(target, Path(directory) / "runsc")
                    self.assertEqual(curl.call_args.args[0][-1], url)

    def test_history_is_installed_per_target(self):
        output = Path("backend/runsc")
        with patch.object(runsc, "install_bundle") as install:
            runsc.download("x86_64-unknown-linux-gnu", output)
            self.assertEqual([call.args[0] for call in install.call_args_list], [
                output, Path("backend/history/akernel.3/runsc"), Path("backend/history/akernel.4/runsc"),
            ])
            install.reset_mock()
            runsc.download("aarch64-unknown-linux-gnu", output)
            self.assertEqual([call.args[0] for call in install.call_args_list], [
                output, Path("backend/history/akernel.4/runsc"),
            ])

    def test_history_bundles_match_target_architecture(self):
        for target, versions in runsc.RUNSC_HISTORY.items():
            machine = 62 if target == "x86_64-unknown-linux-gnu" else 183
            marker = "gvisor-amd64" if target == "x86_64-unknown-linux-gnu" else "gvisor-arm64"
            for version in versions:
                with self.subTest(target=target, version=version):
                    url, _, _, entry_machine = runsc.HISTORY[target][version]
                    self.assertEqual(entry_machine, machine)
                    self.assertIn(marker, url)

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
