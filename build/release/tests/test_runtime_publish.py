"""Exercise release planning and publication without live OBS credentials."""

import hashlib
import io
import json
import os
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
        self.gvisor = "b" * 40
        self.current = json.loads(runtime.download_backend.PIN.read_text())
        self.source = json.loads(runtime.download_backend.PIN.with_name("source.json").read_text())
        self.backend_repo = self.source["repository"]
        self.gvisor_repo = self.current["gvisor"]["repository"]
        env = patch.dict(os.environ, ADX_SANDBOXD_REPOSITORY="", ADX_GVISOR_REPOSITORY="")
        env.start()
        self.addCleanup(env.stop)
        self.client = Mock()
        self.client.getObjectMetadata.return_value.status = 404
        self.client.putFile.return_value.status = 200

    def archive(self, arch, machine, *, backend):
        elf = b"\x7fELF\x02\x01" + bytes(12) + machine.to_bytes(2, "little")
        if backend:
            name = f"backend-{self.revision[:12]}-linux-{arch}.tar.gz"
            files = dict.fromkeys(runtime.download_backend.BACKEND_BINARIES, elf)
            files["manifest.json"] = json.dumps({
                "sandboxd_repository": self.backend_repo,
                "sandboxd_revision": self.revision, "target": runtime.TARGETS[arch],
                "source_files": self.source["files"],
                "files": dict.fromkeys(files, hashlib.sha256(elf).hexdigest()),
            }).encode()
        else:
            name = f"{self.gvisor}/gvisor-{arch}.tar.bz2"
            (self.root / self.gvisor).mkdir(exist_ok=True)
            files = dict.fromkeys(runtime.download_runsc.GVISOR_BINARIES, elf)
        path = self.root / name
        with tarfile.open(path, "w:gz" if backend else "w:bz2") as bundle:
            for filename, data in files.items():
                entry = tarfile.TarInfo(filename)
                entry.size = len(data)
                bundle.addfile(entry, io.BytesIO(data))
        if not backend:
            path.with_suffix(".bz2.source").write_text(f"{self.gvisor_repo}@{self.gvisor}\n")
            checksum = hashlib.sha512(path.read_bytes()).hexdigest()
            path.with_suffix(".bz2.sha512").write_text(f"{checksum}  {path.name}\n")
        return path

    def test_fork_repositories_are_recorded_with_independent_commits(self):
        self.backend_repo = "https://github.com/owner-a/sandboxd.git"
        self.gvisor_repo = "https://github.com/owner-b/gvisor-fork.git"
        os.environ["ADX_SANDBOXD_REPOSITORY"] = self.backend_repo
        os.environ["ADX_GVISOR_REPOSITORY"] = self.gvisor_repo
        for arch, machine in (("amd64", 62), ("arm64", 183)):
            self.archive(arch, machine, backend=True)
            self.archive(arch, machine, backend=False)
        pins = runtime.publish(self.root, self.revision, self.gvisor, upload=False)
        self.assertEqual(pins["sandboxd_repository"], self.backend_repo)
        self.assertEqual(pins["sandboxd_revision"], self.revision)
        self.assertEqual(pins["gvisor"]["repository"], self.gvisor_repo)
        self.assertEqual(pins["gvisor"]["revision"], self.gvisor)
        source = json.loads((self.root / "preview/source.json").read_text())
        self.assertEqual(source, {**self.source, "repository": self.backend_repo, "revision": self.revision})

    def test_inconsistent_sources_stop_before_upload(self):
        for arch, machine in (("amd64", 62), ("arm64", 183)):
            self.archive(arch, machine, backend=True)
            path = self.archive(arch, machine, backend=False)
        with patch.object(runtime.obs_upload, "configured_obs_client") as connect:
            os.environ["ADX_SANDBOXD_REPOSITORY"] = "https://github.com/another/sandboxd.git"
            with self.assertRaisesRegex(ValueError, "sandboxd repository"):
                runtime.publish(self.root, self.revision, None, upload=True)
            os.environ["ADX_SANDBOXD_REPOSITORY"] = ""
            path.with_suffix(".bz2.source").write_text(f"{self.gvisor_repo}@{self.revision}\n")
            with self.assertRaisesRegex(ValueError, "gVisor source"):
                runtime.publish(self.root, self.revision, self.gvisor, upload=True)
            connect.assert_not_called()

    def test_invalid_repository_is_not_echoed(self):
        for url in ("https://token@github.com/org/project", "file:///tmp/source",
                    "https://github.com/org/project?secret", "https://github.com.example/org/project"):
            os.environ["ADX_GVISOR_REPOSITORY"] = url
            with self.assertRaisesRegex(ValueError, "ADX_GVISOR_REPOSITORY") as error:
                runtime.publish(self.root, None, self.gvisor, upload=True)
            self.assertNotIn(url, str(error.exception))

    def test_backend_pin_and_dry_run(self):
        os.environ["ADX_GVISOR_REPOSITORY"] = "https://github.com/unused/gvisor.git"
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
        self.assertEqual(backend["sandboxd_repository"], self.source["repository"])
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
        self.assertIn(".obs.", url)
        shutil.copyfile(self.root / self.gvisor / url.split("/")[-1], output)

    def test_gvisor_uses_built_archives_and_reuses_existing_objects(self):
        for arch, machine in (("amd64", 62), ("arm64", 183)):
            self.archive(arch, machine, backend=False)
        self.client.getObjectMetadata.return_value.status = 200
        with patch.object(runtime, "fetch_archive", side_effect=self.fetch), \
                patch.object(runtime.obs_upload, "configured_obs_client", return_value=self.client):
            pins = runtime.publish(self.root, None, self.gvisor, upload=True)
        self.assertEqual(json.loads((self.root / "artifacts.json").read_text()), pins)
        self.assertFalse((self.root / "source.json").exists())
        self.assertEqual(pins["gvisor"]["revision"], self.gvisor)
        self.assertEqual(pins["gvisor"]["repository"], self.gvisor_repo)
        self.assertEqual(pins["artifacts"], self.current["artifacts"])
        self.assertEqual(pins["sandboxd_revision"], self.current["sandboxd_revision"])
        self.client.putFile.assert_not_called()
        self.client.close.assert_called_once()
        for arch, target in runtime.TARGETS.items():
            pin = pins["gvisor"]["artifacts"][target]
            path = self.root / self.gvisor / f"gvisor-{arch}.tar.bz2"
            self.assertEqual(pin["sha512"], hashlib.sha512(path.read_bytes()).hexdigest())
            self.assertIn(f"/adx/release/gvisor/{self.gvisor}/linux/{arch}/", pin["url"])

            self.assertEqual(runtime.download_runsc.artifact_for(target, self.root / "artifacts.json"), pin)

    def test_build_checksum_mismatch_is_fatal(self):
        path = self.archive("amd64", 62, backend=False)
        path.write_bytes(b"corrupt")
        with self.assertRaisesRegex(ValueError, "SHA512"):
            runtime.publish(self.root, None, self.gvisor, upload=False)

    def test_gvisor_rejects_branch_name(self):
        with self.assertRaisesRegex(ValueError, "gVisor"):
            runtime.publish(self.root, None, "develop", upload=False)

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
