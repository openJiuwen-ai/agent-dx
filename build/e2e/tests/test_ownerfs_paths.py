"""Test the working directory and mount evidence, not the existence of a pathname."""

import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from e2e.afs.scripts.ownerfs import reinstall_probe

DRIVER = Path(__file__).resolve().parents[1] / "afs/scripts/ownerfs/bind-two-node-localfile.py"
spec = importlib.util.spec_from_file_location("ownerfs_bind", DRIVER)
bind = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bind)


class OwnerPaths(unittest.TestCase):
    def test_catalog_identifies_native_and_generation_directories(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            rid = "root-" + bind.WORKSPACE.encode().hex()
            record = base / ".ownerfs-roots" / (rid + ".json")
            record.parent.mkdir()
            info = {"root_id": rid, "name_hex": bind.WORKSPACE.encode().hex(), "epoch": 7}
            for name in (bind.WORKSPACE, rid + "-e7"):
                (base / name).mkdir()
                record.write_text(json.dumps(dict(info, data_dir=name)))
                self.assertEqual(bind.physical_home(base, 7), base / name)
                with self.assertRaises(ValueError):
                    bind.physical_home(base, 6)
            for name in ("../workspace", rid + "-e6", "other"):
                record.write_text(json.dumps(dict(info, data_dir=name)))
                with self.assertRaises(ValueError):
                    bind.physical_home(base, 7)

    def test_matching_export_cannot_hide_a_wrong_negotiated_version(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            target = base / "workspace"
            target.mkdir()
            mount = {"source": "a:/users", "target": str(base), "fstype": "nfs4", "options": "rw,vers=4.2"}
            args = {"role": "B", "owner": "workspace", "storage": {"home_nfs_source": "a:/users"},
                    "nfs_version": "4.1"}
            response = json.dumps({"filesystems": [mount]})
            with patch.object(reinstall_probe, "executable", return_value="findmnt"), \
                    patch.object(reinstall_probe.subprocess, "check_output", return_value=response):
                with self.assertRaisesRegex(ValueError, "expected NFS 4.1"):
                    reinstall_probe.outlet_identity(target, args)
                args["nfs_version"] = "4.2"
                self.assertEqual(reinstall_probe.outlet_identity(target, args), mount)

    def test_nfs_version_is_checked_against_effective_options(self):
        verify = reinstall_probe.verify_nfs_version
        verify("rw,vers=4.1,hard", "4.1")
        verify("rw,vers=3,hard", "3")
        verify("rw,vers=4,minorversion=1,hard", "4.1")
        for options in ("rw", "rw,vers=3", "vers=4.10", "vers=4.2", "vers=4.1,vers=3", "vers=4.1,minorversion=2"):
            with self.subTest(options=options), self.assertRaises(ValueError):
                verify(options, "4.1")
