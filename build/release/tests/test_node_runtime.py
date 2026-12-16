"""The amd64 Node image needs one complete, verified runtime pair."""

import hashlib
import io
import json
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import prepare_node_runtime as node
from package_manifest import GVISOR_BINARIES, SANDBOXD_BINARIES

sys.path.pop(0)


def archive(mode, files):
    data = io.BytesIO()
    with tarfile.open(fileobj=data, mode=mode) as bundle:
        for name, content in files.items():
            entry = tarfile.TarInfo(name)
            entry.size = len(content)
            bundle.addfile(entry, io.BytesIO(content))
    return data.getvalue()


class NodeRuntimeTests(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.output = Path(root.name) / "runtime"
        elf = b"\x7fELF\x02\x01" + bytes(12) + (62).to_bytes(2, "little")
        files = dict.fromkeys(SANDBOXD_BINARIES, elf)
        files["manifest.json"] = json.dumps({
            "sandboxd_revision": node.SANDBOXD_REVISION,
            "target": node.TARGET,
            "files": {name: hashlib.sha256(elf).hexdigest() for name in files},
        }).encode()
        backend = archive("w:gz", files)
        gvisor = archive("w:bz2", dict.fromkeys(GVISOR_BINARIES, elf))
        self.assets = {node.BACKEND_URL: backend, node.GVISOR_URL: gvisor}
        self.calls = []

        def fetch(args, **kwargs):
            self.calls.append(args[-1])
            Path(args[args.index("--output") + 1]).write_bytes(self.assets[args[-1]])

        self.enterContext(patch("subprocess.run", side_effect=fetch))
        self.enterContext(patch.multiple(
            node,
            BACKEND_BYTES=len(backend),
            BACKEND_SHA256=hashlib.sha256(backend).hexdigest(),
            GVISOR_SHA256=hashlib.sha256(gvisor).hexdigest(),
            GVISOR_SHA512=hashlib.sha512(gvisor).hexdigest(),
        ))

    def test_pair_includes_nested_helpers_and_release_identity(self):
        node.prepare(self.output)
        self.assertEqual(self.calls, [node.BACKEND_URL, node.GVISOR_URL])
        for name in (*SANDBOXD_BINARIES, *GVISOR_BINARIES):
            self.assertTrue((self.output / name).is_file(), name)
        info = json.loads((self.output / "runsc-release.json").read_text())
        self.assertEqual(info["release_tag"], "release-20261216.0-adx-pr24.70a2aed.test4")
        self.assertEqual(info["architecture"], "amd64")
        self.assertEqual(info["files"], sorted(GVISOR_BINARIES))
        self.assertEqual(info["sandboxd_revision"], node.SANDBOXD_REVISION)
        self.assertEqual(info["archive"]["url"], self.calls[-1])
        self.assertEqual(info["archive"]["bytes"], len(self.assets[node.GVISOR_URL]))
        self.assertEqual(info["archive"]["sha256"], node.GVISOR_SHA256)

    def test_download_and_runtime_metadata_point_to_the_reviewed_release(self):
        node.prepare(self.output)
        info = json.loads((self.output / "runsc-release.json").read_text())
        self.assertEqual(
            self.calls[0],
            "https://gitcode.com/zhouyuhw/agent-dx/releases/download/adx-node-sb134-b8beedcc-amd64.1/"
            "backend-b8beedcc0eca-linux-amd64.tar.gz",
        )
        self.assertEqual(info["source_commit"], "f07eb495442ee04cfb9f72cec0880cc95f63c22d")
        self.assertEqual(info["upstream_commit"], "70a2aed22821d97f1b6e2b80c66878bfec4b1691")
        self.assertEqual(
            self.calls[-1],
            f"https://gitcode.com/{info['repository']}/releases/download/{info['release_tag']}/gvisor-amd64.tar.bz2",
        )

    def test_failed_download_never_publishes_half_a_pair(self):
        for url, data in self.assets.items():
            for damaged in (data[:-1], data[:-1] + bytes([data[-1] ^ 1])):
                with self.subTest(url=url, size=len(damaged)), patch.dict(self.assets, {url: damaged}):
                    with self.assertRaisesRegex(ValueError, "integrity|SHA256"):
                        node.prepare(self.output)
                    self.assertEqual(list(self.output.parent.iterdir()), [])

    def test_wrong_sandboxd_revision_stops_before_downloading_gvisor(self):
        with patch.object(node, "SANDBOXD_REVISION", "0" * 40):
            with self.assertRaisesRegex(ValueError, "revision"):
                node.prepare(self.output)
        self.assertEqual(self.calls, [node.BACKEND_URL])
        self.assertFalse(self.output.exists())

    def test_existing_output_is_not_overwritten(self):
        self.output.mkdir()
        with self.assertRaises(ValueError):
            node.prepare(self.output)
        self.assertFalse(self.calls)
