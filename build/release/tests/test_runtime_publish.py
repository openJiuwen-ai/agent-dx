"""Exercise release planning and publication without live OBS credentials."""

import hashlib
import io
import json
from pathlib import Path
import shutil
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import Mock, patch

RELEASE = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(RELEASE), str(RELEASE.parent / "e2e"), *sys.path]):
    import runtime_publish as runtime


class RuntimePublishTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.revision = "a" * 40
        self.release = "release-20261012.0-akernel.99"
        self.current = json.loads(runtime.download_backend.PIN.read_text())
        self.source = json.loads(runtime.download_backend.PIN.with_name("source.json").read_text())
        self.client = Mock()
        self.client.getObjectMetadata.return_value.status = 404
        self.client.putFile.return_value.status = 200

    def archive(self, arch, machine, *, backend):
        elf = b"\x7fELF\x02\x01" + bytes(12) + machine.to_bytes(2, "little")
        if backend:
            name = f"backend-{self.revision[:12]}-linux-{arch}.tar.gz"
            files = dict.fromkeys(runtime.download_backend.BACKEND_BINARIES, elf)
            files["manifest.json"] = json.dumps({
                "sandboxd_revision": self.revision, "target": runtime.TARGETS[arch],
                "source_files": self.source["files"],
                "files": dict.fromkeys(files, hashlib.sha256(elf).hexdigest()),
            }).encode()
        else:
            name = f"gvisor-{arch}.tar.bz2"
            files = dict.fromkeys(runtime.download_runsc.GVISOR_BINARIES, elf)
        path = self.root / name
        with tarfile.open(path, "w:gz" if backend else "w:bz2") as bundle:
            for filename, data in files.items():
                entry = tarfile.TarInfo(filename)
                entry.size = len(data)
                bundle.addfile(entry, io.BytesIO(data))
        return path

    def test_backend_pin_and_dry_run(self):
        archives = [self.archive(arch, machine, backend=True) for arch, machine in (("amd64", 62), ("arm64", 183))]
        with patch.object(runtime.obs_upload, "configured_obs_client") as connect:
            pins = runtime.publish(self.root, self.revision, None, upload=False)
            connect.assert_not_called()
        self.assertFalse((self.root / "artifacts.json").exists())
        backend = json.loads((self.root / "preview/artifacts.json").read_text())
        self.assertEqual(backend, pins)
        self.assertEqual(backend["gvisor"], self.current["gvisor"])
        source = json.loads((self.root / "preview/source.json").read_text())
        self.assertEqual(source, {**self.source, "revision": self.revision})
        self.assertEqual(backend["sandboxd_revision"], self.revision)
        for path, (arch, target) in zip(archives, runtime.TARGETS.items()):
            pin = backend["artifacts"][target]
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            self.assertEqual(pin["sha256"], digest)
            self.assertEqual(pin["bytes"], path.stat().st_size)
            self.assertTrue(pin["url"].endswith(f"/adx/release/sandboxd-{self.revision}/linux/{arch}/{digest}/{path.name}"))

    def test_wrong_second_architecture_stops_all_uploads(self):
        for arch in runtime.TARGETS:
            self.archive(arch, 62, backend=True)
        with patch.object(runtime.obs_upload, "configured_obs_client") as connect:
            with self.assertRaisesRegex(ValueError, "architecture"):
                runtime.publish(self.root, self.revision, None, upload=True)
            connect.assert_not_called()

    def fetch(self, url, output):
        if url.endswith(".sha512"):
            path = self.root / output.name.removesuffix(".sha512")
            output.write_text(f"{hashlib.sha512(path.read_bytes()).hexdigest()}  {path.name}\n")
        elif ".obs." in url:
            shutil.copyfile(self.root / url.split("/")[-1], output)
        else:
            self.assertIn(f"/akernel-dev/gvisor/releases/download/{self.release}/", url)
            arch = "amd64" if "amd64" in url else "arm64"
            self.archive(arch, 62 if arch == "amd64" else 183, backend=False)

    def test_gvisor_mirrors_exact_bytes_and_reuses_existing_objects(self):
        self.client.getObjectMetadata.return_value.status = 200
        with patch.object(runtime, "fetch_archive", side_effect=self.fetch), \
                patch.object(runtime.obs_upload, "configured_obs_client", return_value=self.client):
            pins = runtime.publish(self.root, None, self.release, upload=True)
        self.assertEqual(json.loads((self.root / "artifacts.json").read_text()), pins)
        self.assertFalse((self.root / "source.json").exists())
        self.assertEqual(pins["gvisor"]["release"], self.release)
        self.assertEqual(pins["artifacts"], self.current["artifacts"])
        self.assertEqual(pins["sandboxd_revision"], self.current["sandboxd_revision"])
        self.client.putFile.assert_not_called()
        self.client.close.assert_called_once()
        for arch, target in runtime.TARGETS.items():
            pin = pins["gvisor"]["artifacts"][target]
            path = self.root / f"gvisor-{arch}.tar.bz2"
            self.assertEqual(pin["sha512"], hashlib.sha512(path.read_bytes()).hexdigest())
            self.assertIn(f"/adx/release/gvisor/{self.release}/linux/{arch}/", pin["url"])

    def test_upstream_checksum_mismatch_is_fatal(self):
        def corrupt(url, output):
            self.fetch(url, output)
            if url.endswith(".sha512"):
                output.write_text("0" * 128 + "  gvisor-amd64.tar.bz2\n")

        with patch.object(runtime, "fetch_archive", side_effect=corrupt):
            with self.assertRaisesRegex(ValueError, "SHA512"):
                runtime.publish(self.root, None, self.release, upload=False)

    def test_upload_requires_matching_public_readback(self):
        for arch, machine in (("amd64", 62), ("arm64", 183)):
            self.archive(arch, machine, backend=True)
        with patch.object(runtime, "fetch_archive", side_effect=lambda url, path: path.write_bytes(b"corrupt")), \
                patch.object(runtime.obs_upload, "configured_obs_client", return_value=self.client):
            with self.assertRaisesRegex(RuntimeError, "readback"):
                runtime.publish(self.root, self.revision, None, upload=True)
        self.assertFalse((self.root / "artifacts.json").exists())
        self.client.putFile.assert_called_once()
        self.client.close.assert_called_once()
