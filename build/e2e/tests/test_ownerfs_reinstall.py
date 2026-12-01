import hashlib
from io import BytesIO, StringIO
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError

from e2e.afs.scripts.ownerfs import reinstall, reinstall_probe
from e2e.afs.scripts.ownerfs.reinstall import Reinstall
from e2e.afs.scripts.ownerfs.reinstall_probe import check_file, publish_file, remove_test_files, run as run_probe


def config_file(base):
    actions = ("down", "uninstall", "install", "up")
    versions = {
        phase: {"commit": value * 40, "package": "/" + phase, "manifest_sha256": value * 64,
                "target": "x86_64-unknown-linux-gnu"}
        for phase, value in (("old", "1"), ("new", "2"))
    }
    config = {"roles": {"A": ["a"], "B": ["b"]}, "lifecycle": {name: [name] for name in actions},
              "storage": {"home_root": "/home-data", "home_nfs_source": "node-a:/home-data"}, **versions}
    path = base / "config.json"
    path.write_text(json.dumps(config))
    return path


def probe_result(role):
    return {"node_id": "node-" + role.lower(), "file": {"name": "test-file"}, "storage": {}, "directory": {},
            "workspace": {"access_path": "/outlet"}}


class TestReinstalledWorkspace(unittest.TestCase):
    def test_cleanup_verifies_both_files_before_removing_either(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            records = [publish_file(root, name, name.encode()) for name in ("before-reinstall", "after-reinstall")]
            (root / "after-reinstall").write_bytes(b"damage")
            with self.assertRaises(ValueError):
                remove_test_files(root, records)
            self.assertTrue((root / "before-reinstall").exists())
            (root / "after-reinstall").write_bytes(b"after-reinstall")
            untouched = root / "unrelated"
            untouched.touch()
            remove_test_files(root, records)
            self.assertEqual(list(root.iterdir()), [untouched])

    def test_same_name_empty_directory_cannot_pass_content_check(self):
        with tempfile.TemporaryDirectory() as directory:
            old = Path(directory) / "old" / "alice"
            wrong = Path(directory) / "wrong" / "alice"
            old.mkdir(parents=True)
            wrong.mkdir(parents=True)
            expected = publish_file(old, "original", b"version one")
            self.assertEqual(check_file(old, expected), expected)
            with self.assertRaises(FileNotFoundError) as failure:
                check_file(wrong, expected)
            self.assertEqual(Path(failure.exception.filename), wrong / "original")

    def test_same_length_corruption_and_mode_change_fail_separately(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            expected = publish_file(root, "original", b"AB")
            self.assertEqual(expected["sha256"], hashlib.sha256(b"AB").hexdigest())
            path = root / "original"
            path.write_bytes(b"AC")
            with self.assertRaisesRegex(ValueError, "sha256"):
                check_file(root, expected)
            path.write_bytes(b"AB")
            os.chmod(path, 0o600)
            with self.assertRaisesRegex(ValueError, "mode"):
                check_file(root, expected)

    def test_readable_workspace_with_wrong_home_is_rejected_before_file_check(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            owner = "afstest-" + "0" * 20
            home_root = base / "native"
            target = home_root / owner
            target.mkdir(parents=True)
            outlet = base / owner
            outlet.symlink_to(target, target_is_directory=True)
            file = publish_file(outlet, "before-reinstall", b"original")
            args = {"api": "http://example.invalid", "owner": owner, "expected_home": "node-a", "file": file,
                    "role": "A", "storage": {"home_root": str(home_root)}}
            wrong = {"owner": owner, "node_id": "node-b", "access_path": str(outlet)}
            with patch.object(reinstall_probe, "api", return_value=(200, wrong)), \
                    patch.object(reinstall_probe, "check_file") as read:
                with self.assertRaisesRegex(ValueError, "Home.*node-b.*node-a"):
                    run_probe("read", args)
                read.assert_not_called()
            with patch.object(reinstall_probe, "api", return_value=(200, dict(wrong, node_id="node-a"))):
                self.assertEqual(run_probe("read", args)["file"], file)

    def test_controller_checks_every_workspace_operation_against_old_node_a(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            controller = Reinstall(config_file(base), base / "evidence")

            def probe(phase, role, action, **values):
                return probe_result(role)

            with patch.object(controller, "probe", side_effect=probe) as probes, patch.object(controller, "command"):
                controller.run()
            relevant = {"create", "read", "negative", "publish", "remove"}
            checked = [call for call in probes.call_args_list if call.args[2] in relevant]
            self.assertEqual(len(checked), 9)
            self.assertTrue(all(call.kwargs.get("expected_home") == "node-a" for call in checked))
            for call in probes.call_args_list[:2]:
                self.assertEqual(call.kwargs["candidate"], controller.config["new"])
            self.assertEqual(controller.report["status"], "PASS")

    def test_wrong_candidate_stops_before_writing_or_deleting_data(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            actions = ("down", "uninstall", "install", "up")
            run = Reinstall(config_file(base), base / "evidence")
            seen = []

            def probe(phase, role, action, **values):
                seen.append((phase, role, action))
                if phase == "new" and action == "identity":
                    raise ValueError("wrong candidate")
                return probe_result(role)

            with patch.object(run, "probe", side_effect=probe), patch.object(run, "command") as ops:
                with self.assertRaisesRegex(ValueError, "wrong candidate"):
                    run.run()
            self.assertEqual([call.args[0] for call in ops.call_args_list], list(actions))
            self.assertEqual(seen[-1], ("new", "A", "identity"))
            self.assertEqual(json.loads((base / "evidence/result.json").read_text())["status"], "FAILED")

    def test_manifest_pin_rejects_same_commit_rebuild_dirty_and_wrong_target(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "manifest.json"
            manifest = {"commit": "1" * 40, "target": "x86_64-unknown-linux-gnu", "dirty": False, "with_afs": True}
            version = {"package": directory, "commit": manifest["commit"], "target": manifest["target"]}
            raw = json.dumps(manifest).encode()
            path.write_bytes(raw)
            version["manifest_sha256"] = hashlib.sha256(raw).hexdigest()
            self.assertEqual(reinstall_probe.package_manifest(version), manifest)
            path.write_bytes(raw + b"\n")
            with self.assertRaisesRegex(ValueError, "SHA-256"):
                reinstall_probe.package_manifest(version)
            for changed, message in (({"dirty": True}, "clean source"), ({"target": "other"}, "target")):
                raw = json.dumps({**manifest, **changed}).encode()
                path.write_bytes(raw)
                with self.assertRaisesRegex(ValueError, message):
                    reinstall_probe.package_manifest(dict(version, manifest_sha256=hashlib.sha256(raw).hexdigest()))

    def test_outlet_rejects_replaced_home_and_wrong_nfs_source(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            native = base / "native"
            owner = "afstest-" + "1" * 20
            target = native / owner
            target.mkdir(parents=True)
            root = base / owner
            root.symlink_to(target)
            args = {"owner": owner, "role": "A", "storage": {"home_root": str(native),
                                                             "home_nfs_source": "node-a:/home-data"}}
            args["expected_directory"] = reinstall_probe.outlet_identity(root, args)
            target.rename(target.with_name("saved"))
            target.mkdir()
            with self.assertRaisesRegex(ValueError, "original workspace directory changed"):
                reinstall_probe.outlet_identity(root, args)

            mount = {"source": "node-c:/home-data", "target": str(native), "fstype": "nfs4", "options": "vers=4.1"}
            with patch.object(reinstall_probe, "executable", return_value="findmnt"), \
                    patch.object(reinstall_probe.subprocess, "check_output",
                                 return_value=json.dumps({"filesystems": [mount]})) as find_mount:
                with self.assertRaisesRegex(ValueError, "expected Home NFS export"):
                    reinstall_probe.outlet_identity(root, dict(args, role="B"))
                mount["source"] = "node-a:/home-data"
                find_mount.return_value = json.dumps({"filesystems": [mount]})
                self.assertEqual(reinstall_probe.outlet_identity(root, dict(args, role="B")), mount)

    def test_cleanup_rejects_a_dangling_outlet_after_meta_404(self):
        with tempfile.TemporaryDirectory() as directory:
            owner = "afstest-" + "1" * 20
            path = Path(directory) / owner
            path.symlink_to(path.with_name("missing"))
            url = "http://example.invalid"
            error = HTTPError(url, 404, "missing", {}, BytesIO(b'{"error":"not_found"}'))
            with patch.object(reinstall_probe, "api", side_effect=error), \
                    patch.object(reinstall_probe.time, "monotonic", side_effect=(0, 31)):
                with self.assertRaisesRegex(ValueError, "paths still present"):
                    reinstall_probe.confirm_absent(url, {"role": "B", "owner": owner, "access_path": str(path)})

    def test_lifecycle_timeout_is_unknown_and_stops_the_sequence(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            controller = Reinstall(config_file(base), base / "evidence")
            timeout = subprocess.TimeoutExpired("down", 900)

            def probe(_phase, role, _action, **_values):
                return probe_result(role)

            with patch.object(controller, "probe", side_effect=probe), \
                    patch.object(reinstall.subprocess, "run", side_effect=timeout) as cmd:
                with self.assertRaises(subprocess.TimeoutExpired):
                    controller.run()
            cmd.assert_called_once()
            self.assertEqual(controller.report["status"], "UNKNOWN")
            self.assertEqual(controller.report["steps"][0]["status"], "UNKNOWN")

    def test_negative_probe_preserves_first_error_when_unmount_also_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            stderr = StringIO()
            with patch.object(reinstall_probe.os, "readlink", side_effect=("probe", "init")), \
                    patch.object(reinstall_probe, "executable", return_value="tool"), \
                    patch.object(reinstall_probe.subprocess, "check_output", return_value="private"), \
                    patch.object(reinstall_probe.subprocess, "run", side_effect=(None, OSError("umount failed"))), \
                    patch.object(reinstall_probe.sys, "stderr", stderr):
                with self.assertRaisesRegex(ValueError, "injected empty directory"):
                    reinstall_probe.empty_directory_probe(root, {"name": "test"})
            self.assertIn("umount failed", stderr.getvalue())
