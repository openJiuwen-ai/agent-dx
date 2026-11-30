import hashlib
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from reinstall import Reinstall
from reinstall_probe import check_file, publish_file, remove_test_files, run as run_probe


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
            target = base / "workspace"
            target.mkdir()
            owner = "afstest-" + "0" * 20
            outlet = base / owner
            outlet.symlink_to(target, target_is_directory=True)
            file = publish_file(outlet, "before-reinstall", b"original")
            args = {"api": "http://example.invalid", "owner": owner, "expected_home": "node-a", "file": file}
            wrong = {"owner": owner, "node_id": "node-b", "access_path": str(outlet)}
            with patch("reinstall_probe.api", return_value=(200, wrong)), patch("reinstall_probe.check_file") as read:
                with self.assertRaisesRegex(ValueError, "Home.*node-b.*node-a"):
                    run_probe("read", args)
                read.assert_not_called()
            with patch("reinstall_probe.api", return_value=(200, dict(wrong, node_id="node-a"))):
                self.assertEqual(run_probe("read", args)["file"], file)

    def test_controller_checks_every_workspace_operation_against_old_node_a(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            actions = ("down", "uninstall", "install", "up")
            config = {"roles": {"A": ["a"], "B": ["b"]}, "lifecycle": {name: [name] for name in actions},
                      "old": {"commit": "1" * 40, "package": "/old"},
                      "new": {"commit": "2" * 40, "package": "/new"}}
            path = base / "config.json"
            path.write_text(json.dumps(config))
            controller = Reinstall(path, base / "evidence")

            def probe(phase, role, action, **values):
                return {"node_id": "node-" + role.lower(), "file": {"name": "test-file"}}

            with patch.object(controller, "probe", side_effect=probe) as probes, patch.object(controller, "command"):
                controller.run()
            relevant = {"create", "read", "negative", "publish", "remove"}
            checked = [call for call in probes.call_args_list if call.args[2] in relevant]
            self.assertEqual(len(checked), 9)
            self.assertTrue(all(call.kwargs.get("expected_home") == "node-a" for call in checked))
            self.assertEqual(controller.report["status"], "PASS")

    def test_wrong_candidate_stops_before_writing_or_deleting_data(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            actions = ("down", "uninstall", "install", "up")
            config = {"roles": {"A": ["a"], "B": ["b"]},
                      "lifecycle": {name: [name] for name in actions},
                      "old": {"commit": "1" * 40, "package": "/old"},
                      "new": {"commit": "2" * 40, "package": "/new"}}
            path = base / "config.json"
            path.write_text(json.dumps(config))
            run = Reinstall(path, base / "evidence")
            seen = []

            def probe(phase, role, action, **values):
                seen.append((phase, role, action))
                if phase == "new" and action == "identity":
                    raise ValueError("wrong candidate")
                return {"node_id": role, "file": {"name": "before-reinstall"}}

            with patch.object(run, "probe", side_effect=probe), patch.object(run, "command") as ops:
                with self.assertRaisesRegex(ValueError, "wrong candidate"):
                    run.run()
            self.assertEqual([call.args[0] for call in ops.call_args_list], list(actions))
            self.assertEqual(seen[-1], ("new", "A", "identity"))
            self.assertEqual(json.loads((base / "evidence/result.json").read_text())["status"], "FAILED")
