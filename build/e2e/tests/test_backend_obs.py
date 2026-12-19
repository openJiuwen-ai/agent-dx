import io
import json
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

HERE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(HERE))
import download_backend as backend

sys.path.pop(0)

TARGET = "x86_64-unknown-linux-gnu"
ARM = "aarch64-unknown-linux-gnu"


class BackendObsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.payload = self.root / "payload"
        self.payload.mkdir()
        self.output = self.root / "installed"
        self.archive = self.root / "backend.tar.gz"
        self.pin = self.root / "artifacts.json"
        pinned = json.loads((backend.ROOT / "third_party/sandboxd/source.json").read_text())
        self.revision = pinned["revision"]
        self.prepare()
        self.fetch = patch.object(
            backend,
            "fetch_archive",
            side_effect=lambda url, path: shutil.copyfile(self.archive, path),
        )
        self.download = self.fetch.start()
        self.addCleanup(self.fetch.stop)

    def prepare(self, target=TARGET, machine=62, revision=None):
        for name in backend.BACKEND_BINARIES:
            self.payload.joinpath(name).write_bytes(
                b"\x7fELF\x02\x01"
                + bytes(12)
                + machine.to_bytes(2, "little")
                + name.encode()
            )
        self.manifest = {
            "sandboxd_revision": self.revision if revision is None else revision,
            "target": target,
            "files": {
                name: backend.sha(self.payload / name)
                for name in backend.BACKEND_BINARIES
            },
        }
        self.pack()

    def pack(self, extra=None, omit=None):
        (self.payload / "manifest.json").write_text(json.dumps(self.manifest))
        with tarfile.open(self.archive, "w:gz") as archive:
            for path in self.payload.iterdir():
                if path.name != omit:
                    archive.add(path, arcname="./" + path.name)
            if extra:
                member, data = extra
                archive.addfile(member, io.BytesIO(data) if data else None)
        self.pin.write_text(
            json.dumps(
                {
                    "schema_version": 1,
                    "sandboxd_revision": self.revision,
                    "artifacts": {
                        TARGET: {
                            "url": "https://example.obs.cn-southwest-2.myhuaweicloud.com/backend.tar.gz",
                            "bytes": self.archive.stat().st_size,
                            "sha256": backend.sha(self.archive),
                        }
                    },
                }
            )
        )

    def install(self):
        backend.install(self.output, TARGET, self.pin)

    def test_platform_release_uses_pinned_artifacts_for_both_architectures(self):
        release_pin = json.loads(backend.RELEASE.read_text())
        self.assertEqual(release_pin["revision"], "b8beedcc0eca852a1f288f1857372aa8b23e91fe")
        self.assertEqual(set(release_pin["artifacts"]), {TARGET, ARM})
        self.assertNotEqual(release_pin["revision"], self.revision)
        path = self.root / "release.json"
        for target, machine in [(TARGET, 62), (ARM, 183)]:
            with self.subTest(target=target):
                self.prepare(target, machine, release_pin["revision"])
                artifact = release_pin["artifacts"][target]
                artifact.update(bytes=self.archive.stat().st_size, sha256=backend.sha(self.archive))
                path.write_text(json.dumps(release_pin))
                output = self.root / f"installed-{machine}"
                with patch.object(backend, "RELEASE", path):
                    backend.install(output, target, platform_release=True)
                self.assertEqual(self.download.call_args.args[0], artifact["url"])
                self.assertTrue((output / "sandboxd").is_file())
        with self.assertRaisesRegex(ValueError, "revision or architecture mismatch"):
            backend.install(self.root / "other", TARGET, self.pin)

    def test_platform_release_rejects_wrong_architecture_name(self):
        release_pin = json.loads(backend.RELEASE.read_text())
        for target, other in [(TARGET, ARM), (ARM, TARGET)]:
            with self.subTest(target=target):
                data = {
                    **release_pin,
                    "artifacts": {**release_pin["artifacts"], target: release_pin["artifacts"][other]},
                }
                path = self.root / f"release-{target}.json"
                path.write_text(json.dumps(data))
                with patch.object(backend, "RELEASE", path), patch.object(backend, "fetch_archive") as fetch:
                    with self.assertRaisesRegex(ValueError, "artifact pin"):
                        backend.install(self.output, target, platform_release=True)
                    fetch.assert_not_called()
        self.assertFalse(self.output.exists())

    def test_platform_release_rejects_unknown_target(self):
        with patch.object(backend, "fetch_archive") as fetch:
            with self.assertRaisesRegex(ValueError, "target"):
                backend.install(self.output, "riscv64-unknown-linux-gnu", platform_release=True)
            fetch.assert_not_called()

    def test_obs_path_still_uses_ci_pin_for_both_architectures(self):
        amd64_url = "https://example.obs.cn-southwest-2.myhuaweicloud.com/backend-amd64.tar.gz"
        arm64_url = "https://example.obs.cn-southwest-2.myhuaweicloud.com/backend-arm64.tar.gz"
        for target, machine, expected_url in [
            (TARGET, 62, amd64_url),
            (ARM, 183, arm64_url),
        ]:
            with self.subTest(target=target):
                self.prepare(target, machine)
                pins = {
                    TARGET: {
                        "url": amd64_url,
                        "bytes": self.archive.stat().st_size,
                        "sha256": backend.sha(self.archive),
                    },
                    ARM: {
                        "url": arm64_url,
                        "bytes": self.archive.stat().st_size,
                        "sha256": backend.sha(self.archive),
                    },
                }
                self.pin.write_text(json.dumps({
                    "schema_version": 1,
                    "sandboxd_revision": self.revision,
                    "artifacts": pins,
                }))
                output = self.root / f"obs-{machine}"
                backend.install(output, target, self.pin)
                self.assertEqual(self.download.call_args.args[0], expected_url)
                self.assertTrue((output / "sandboxd").is_file())

    def test_release_pin_cannot_redirect_the_obs_downloader(self):
        data = json.loads(self.pin.read_text())
        release = json.loads(backend.RELEASE.read_text())
        data["artifacts"][TARGET]["url"] = release["artifacts"][TARGET]["url"]
        self.pin.write_text(json.dumps(data))
        with self.assertRaisesRegex(ValueError, "artifact pin"):
            self.install()
        release["artifacts"][TARGET]["url"] = "https://example.invalid/backend.tar.gz"
        self.pin.write_text(json.dumps(release))
        with patch.object(backend, "RELEASE", self.pin), self.assertRaisesRegex(ValueError, "artifact pin"):
            backend.install(self.output, TARGET, platform_release=True)
        self.assertFalse(self.output.exists())

    def test_verified_bundle_is_installed_with_executable_modes(self):
        self.install()
        self.assertEqual(
            {p.name for p in self.output.iterdir()},
            set(backend.BACKEND_BINARIES) | {"manifest.json"},
        )
        for name in backend.BACKEND_BINARIES:
            self.assertEqual(
                backend.sha(self.output / name), self.manifest["files"][name]
            )
            self.assertEqual((self.output / name).stat().st_mode & 0o777, 0o755)

    def test_corrupt_archive_never_publishes_output(self):
        self.archive.write_bytes(self.archive.read_bytes() + b"corrupt")
        with self.assertRaisesRegex(ValueError, "archive integrity"):
            self.install()
        self.assertFalse(self.output.exists())

    def test_corrupt_binary_is_rejected_even_with_valid_archive_hash(self):
        (self.payload / "sandboxd").write_bytes(b"corrupt")
        self.pack()
        with self.assertRaisesRegex(ValueError, "integrity"):
            self.install()
        self.assertFalse(self.output.exists())

    def test_wrong_revision_and_manifest_architecture_are_rejected(self):
        for field, value in [
            ("sandboxd_revision", "0" * 40),
            ("target", "aarch64-unknown-linux-gnu"),
        ]:
            with self.subTest(field=field):
                original = self.manifest[field]
                self.manifest[field] = value
                self.pack()
                with self.assertRaisesRegex(ValueError, "revision or architecture"):
                    self.install()
                self.assertFalse(self.output.exists())
                self.manifest[field] = original

    def test_actual_binary_architecture_is_checked(self):
        path = self.payload / "sandboxd"
        path.write_bytes(b"\x7fELF\x02\x01" + bytes(12) + (183).to_bytes(2, "little"))
        self.manifest["files"]["sandboxd"] = backend.sha(path)
        self.pack()
        with self.assertRaisesRegex(ValueError, "ELF architecture"):
            self.install()
        self.assertFalse(self.output.exists())

    def test_incomplete_duplicate_and_unsafe_entries_are_rejected(self):
        for name in ["../escaped", "/escaped", "nested/file", "./sandboxd"]:
            with self.subTest(name=name):
                info = tarfile.TarInfo(name)
                info.size = 4
                self.pack(extra=(info, b"evil"))
                with self.assertRaises(ValueError):
                    self.install()
                self.assertFalse(self.output.exists())
                self.assertFalse((self.root / "escaped").exists())
        link = tarfile.TarInfo("link")
        link.type = tarfile.SYMTYPE
        link.linkname = "../escaped"
        self.pack(extra=(link, b""))
        with self.assertRaises(ValueError):
            self.install()
        self.pack(omit="sbox")
        with self.assertRaisesRegex(ValueError, "file set"):
            self.install()
        self.assertFalse(self.output.exists())

    def test_failed_download_does_not_publish_a_partial_backend(self):
        with patch.object(
            backend,
            "fetch_archive",
            side_effect=subprocess.CalledProcessError(28, "curl"),
        ), self.assertRaises(subprocess.CalledProcessError):
            self.install()
        self.assertFalse(self.output.exists())
        self.assertFalse(list(self.root.glob(".backend-*")))

    def test_malformed_pin_is_rejected_before_download(self):
        original = json.loads(self.pin.read_text())
        for field, value in [
            ("url", "http://example.invalid/backend.tar.gz"),
            ("bytes", True),
            ("sha256", "bad"),
        ]:
            with self.subTest(field=field):
                pin = json.loads(json.dumps(original))
                pin["artifacts"][TARGET][field] = value
                self.pin.write_text(json.dumps(pin))
                with patch.object(backend, "fetch_archive") as fetch:
                    with self.assertRaisesRegex(ValueError, "artifact pin"):
                        self.install()
                    fetch.assert_not_called()

    def test_existing_output_is_preserved(self):
        self.output.mkdir()
        (self.output / "marker").write_text("keep")
        with self.assertRaisesRegex(ValueError, "already exists"):
            self.install()
        self.assertEqual((self.output / "marker").read_text(), "keep")

    def test_unavailable_target_and_bad_pin_are_rejected_before_download(self):
        with self.assertRaisesRegex(ValueError, "target"):
            backend.install(self.output, "aarch64-unknown-linux-gnu", self.pin)
        pin = json.loads(self.pin.read_text())
        pin["sandboxd_revision"] = "0" * 40
        self.pin.write_text(json.dumps(pin))
        with self.assertRaisesRegex(ValueError, "pin revision"):
            self.install()
        self.assertFalse(self.output.exists())


if __name__ == "__main__":
    unittest.main()
