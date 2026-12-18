import base64
import hashlib
from contextlib import redirect_stdout
from io import BytesIO, StringIO
import json
import os
import ssl
import subprocess
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from wsgiref.simple_server import make_server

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
            "workspace": {"access_path": "/outlet"}, "services": {}}


class TestReinstalledWorkspace(unittest.TestCase):
    def test_reinstall_switches_api_after_up_including_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            path = config_file(base)
            config = json.loads(path.read_text())
            tls = {"cafile": "/ca", "certfile": "/cert", "keyfile": "/key"}
            config["new"].update(api="https://localhost:18889", api_tls=tls)
            path.write_text(json.dumps(config))
            controller = Reinstall(path, base / "evidence")
            seen = {}

            def command(name, argv, *, worker=False):
                if worker:
                    args = json.loads(base64.urlsafe_b64decode(argv[-1]))
                    seen[name] = (args["api"], args.get("api_tls"))
                    return probe_result(args["role"])
                return None

            with patch.object(controller, "command", side_effect=command):
                controller.run()
            self.assertEqual(seen["old-A-create"], ("http://127.0.0.1:18889", None))
            for name in ("new-B-identity", "adopted-A-read", "restored-B-read", "cleanup-A-remove", "cleanup-B-absent"):
                self.assertEqual(seen[name], ("https://localhost:18889", tls), name)

    def test_reinstall_rejects_incomplete_tls_before_lifecycle(self):
        with tempfile.TemporaryDirectory() as directory:
            path = config_file(Path(directory))
            config = json.loads(path.read_text())
            config["new"].update(api="https://localhost:18889", api_tls={"cafile": "/ca"})
            path.write_text(json.dumps(config))
            with self.assertRaisesRegex(ValueError, "new.*api_tls"):
                reinstall.read_config(path)

    @staticmethod
    def probe_mtls_health(handler):
        fixtures = Path(__file__).resolve().parents[3] / "crates/transport/tests/fixtures"
        tls = {"cafile": str(fixtures / "ca.crt"), "certfile": str(fixtures / "server.crt"),
               "keyfile": str(fixtures / "server.key")}
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(tls["certfile"], tls["keyfile"])
        context.load_verify_locations(tls["cafile"])
        context.verify_mode = ssl.CERT_REQUIRED

        with make_server("127.0.0.1", 0, handler) as server:
            server.socket = context.wrap_socket(server.socket, server_side=True)
            server.timeout = 5
            thread = threading.Thread(target=server.handle_request)
            thread.start()
            try:
                url = f"https://127.0.0.1:{server.server_port}/healthz"
                return reinstall_probe.api(url, tls=tls)
            finally:
                thread.join()

    def test_probe_presents_client_certificate(self):
        def health(_environ, start_response):
            start_response("200 OK", [("Content-Type", "application/json")])
            return [b'{"status":"ok"}']

        self.assertEqual(self.probe_mtls_health(health), (200, {"status": "ok"}))

    def test_probe_rejects_mtls_redirect_before_contacting_http_target(self):
        requests = []

        def plaintext(environ, start_response):
            requests.append(environ["PATH_INFO"])
            start_response("200 OK", [("Content-Type", "application/json")])
            return [b'{"status":"ok"}']

        with make_server("127.0.0.1", 0, plaintext) as target:
            location = f"http://127.0.0.1:{target.server_port}/healthz"

            def redirect(_environ, start_response):
                start_response("302 Found", [("Location", location)])
                return [b""]

            thread = threading.Thread(target=target.serve_forever, args=(0.05,))
            thread.start()
            try:
                with self.assertRaises(HTTPError) as error:
                    self.probe_mtls_health(redirect)
                self.assertEqual(error.exception.code, 302)
                error.exception.close()
            finally:
                target.shutdown()
                thread.join()
        self.assertEqual(requests, [])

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

    def test_controller_retries_only_fresh_peer_placement_with_a_new_owner(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            controller = Reinstall(config_file(base), base / "evidence")
            first_owner = controller.owner
            seen = []

            def probe(phase, role, action, **values):
                seen.append((phase, role, action, controller.owner))
                if (phase, action) == ("old", "create"):
                    return {"peer_placement": {"owner": controller.owner, "node_id": "node-b", "epoch": 7}}
                if action == "peer-location":
                    return {"access_path": "/b/outlet", "native_path": "/b/native"}
                return probe_result(role)

            with patch.object(controller, "probe", side_effect=probe), patch.object(controller, "command"):
                controller.run()
            self.assertEqual(seen[2:6], [
                ("old", "A", "create", first_owner),
                ("old", "B", "peer-location", first_owner),
                ("old", "A", "discard", first_owner),
                ("old", "B", "absent", first_owner),
            ])
            self.assertNotEqual(controller.owner, first_owner)
            self.assertEqual(seen[6], ("placement-2", "A", "create", controller.owner))
            self.assertEqual({call[3] for call in seen[6:]}, {controller.owner})
            self.assertEqual(controller.report["owner"], controller.owner)

    def test_fresh_peer_placement_is_discarded_only_when_safe(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            owner = "afstest-" + "3" * 20
            native = base / "peer"
            native.mkdir()
            outlet = base / owner
            outlet.symlink_to(native, target_is_directory=True)
            args = {"api": "http://example.invalid", "owner": owner, "expected_home": "node-a",
                    "peer_home": "node-b", "role": "A", "storage": {"home_root": str(base / "home")}}
            discard_args = dict(args, expected_home="node-b", expected_epoch=7)
            record = {"owner": owner, "node_id": "node-b", "epoch": 7, "access_path": str(outlet)}
            created = dict(record, created=True)
            url = f"http://example.invalid/v1/workspaces/{owner}"
            receipt = {"owner": owner}

            def api_call(request_url, method="GET", data=None, *, tls=None):
                if method == "POST":
                    self.assertEqual(data, {"owner": owner})
                    return 201, created
                if method == "DELETE":
                    self.assertEqual(request_url, f"{url}?epoch=7")
                    if receipt == {"owner": owner}:
                        outlet.unlink()
                    return 200, receipt
                if not outlet.is_symlink():
                    raise HTTPError(url, 404, "missing", {}, BytesIO(b'{"error":"not_found"}'))
                return 200, record

            with patch.object(reinstall_probe, "api", side_effect=api_call) as api:
                leftover = native / "unrelated"
                leftover.touch()
                with self.assertRaisesRegex(ValueError, "unexpected entries"):
                    run_probe("discard", discard_args)
                self.assertEqual(api.call_count, 1)
                self.assertTrue(leftover.exists())
                leftover.unlink()
                created["epoch"] = 6
                with self.assertRaisesRegex(ValueError, "differs between creation and lookup"):
                    run_probe("create", args)
                self.assertEqual(api.call_count, 3)
                created["epoch"] = 7
                self.assertEqual(run_probe("create", args), {"peer_placement": record})
                record["epoch"] = 8
                with self.assertRaisesRegex(ValueError, "epoch changed"):
                    run_probe("discard", discard_args)
                record["epoch"] = 7
                receipt["owner"] = "unrelated"
                with self.assertRaisesRegex(ValueError, "removal was not confirmed"):
                    run_probe("discard", discard_args)
                self.assertTrue(outlet.is_symlink())
                receipt["owner"] = owner
                result = run_probe("discard", discard_args)
            self.assertEqual(result["discarded_placement"], record)
            self.assertEqual(result["deletion"], {"owner": owner})
            self.assertEqual(result["absence"]["removed"], owner)
            self.assertFalse(outlet.is_symlink())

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

    def test_peer_discard_checks_both_outlets_and_home_before_retrying(self):
        def exercise(residual):
            with tempfile.TemporaryDirectory() as directory:
                base = Path(directory)
                controller = Reinstall(config_file(base), base / "evidence")
                discarded = controller.owner
                native = base / "native" / discarded
                native.mkdir(parents=True)
                if residual == "A native path":
                    (base / "a-native" / discarded).mkdir(parents=True)
                outlets = {role: base / role / discarded for role in ("A", "B")}
                for outlet in outlets.values():
                    outlet.parent.mkdir()
                    outlet.symlink_to(native, target_is_directory=True)
                seen = []
                active = True

                def probe(phase, role, action, **values):
                    seen.append((phase, role, action, controller.owner))
                    if controller.owner != discarded:
                        return probe_result(role)
                    api_root = f"http://{role.lower()}.invalid"
                    record = {"owner": discarded, "node_id": "node-b", "epoch": 7,
                              "access_path": str(outlets[role])}

                    def api_call(url, method="GET", data=None, *, tls=None):
                        nonlocal active
                        if method == "POST":
                            return 201, dict(record, created=True)
                        if method == "DELETE":
                            self.assertEqual(url, f"{api_root}/v1/workspaces/{discarded}?epoch=7")
                            for node, outlet in outlets.items():
                                if residual != f"{node} outlet":
                                    outlet.unlink()
                            if residual != "B native path":
                                native.rmdir()
                            active = False
                            return 200, {"owner": discarded}
                        if active:
                            return 200, record
                        raise HTTPError(url, 404, "missing", {}, BytesIO(b'{"error":"not_found"}'))

                    args = dict(values, role=role, api=api_root, owner=discarded,
                                storage={"home_root": str(base / "a-native")})
                    with patch.object(reinstall_probe, "api", side_effect=api_call), \
                            patch.object(reinstall_probe.time, "monotonic", side_effect=range(0, 310, 31)):
                        return run_probe(action, args)

                with patch.object(controller, "probe", side_effect=probe):
                    if residual is None:
                        controller.seed("node-a", "node-b")
                        self.assertNotEqual(controller.owner, discarded)
                        self.assertEqual(seen[-1][:3], ("placement-2", "A", "create"))
                    else:
                        with self.assertRaisesRegex(ValueError, "paths still present"):
                            controller.seed("node-a", "node-b")
                        self.assertEqual(controller.owner, discarded)

        for residual in (None, "A outlet", "A native path", "B outlet", "B native path"):
            with self.subTest(residual=residual):
                exercise(residual)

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
            system_readlink = reinstall_probe.os.readlink
            namespaces = {"/proc/self/ns/mnt": "probe", "/proc/1/ns/mnt": "init"}

            def readlink(path):
                if path in namespaces:
                    return namespaces[path]
                return system_readlink(path)

            with patch.object(reinstall_probe.os, "readlink", side_effect=readlink), \
                    patch.object(reinstall_probe, "executable", return_value="tool"), \
                    patch.object(reinstall_probe.subprocess, "check_output", return_value="private"), \
                    patch.object(reinstall_probe.subprocess, "run", side_effect=(None, OSError("umount failed"))), \
                    self.assertLogs(reinstall_probe.LOGGER, level="ERROR") as logs:
                with self.assertRaisesRegex(ValueError, "injected empty directory"):
                    reinstall_probe.empty_directory_probe(root, {"name": "test"})
            self.assertIn("umount failed", "\n".join(logs.output))

    def test_distinct_linux_targets_are_rejected_at_admission(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            path = config_file(base)
            config = json.loads(path.read_text())
            config["new"]["target"] = "aarch64-unknown-linux-gnu"
            path.write_text(json.dumps(config))
            with self.assertRaisesRegex(ValueError, "same Linux target"):
                Reinstall(path, base / "evidence")
            self.assertFalse((base / "evidence").exists())

    def test_self_consistent_candidate_with_wrong_elf_machine_never_reaches_down(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            path = config_file(base)
            config = json.loads(path.read_text())
            package = base / "candidate"
            (package / "bin").mkdir(parents=True)
            wrong_elf = b"\x7fELF\x02\x01\x01" + bytes(11) + (183).to_bytes(2, "little")
            (package / "bin/afs-node").write_bytes(wrong_elf)
            candidate = config["new"]
            manifest = {"commit": candidate["commit"], "target": candidate["target"], "dirty": False,
                        "with_afs": True, "files": {"bin/afs-node": hashlib.sha256(wrong_elf).hexdigest()}}
            raw = json.dumps(manifest).encode()
            (package / "manifest.json").write_bytes(raw)
            candidate.update(package=str(package), manifest_sha256=hashlib.sha256(raw).hexdigest())
            path.write_text(json.dumps(config))
            controller = Reinstall(path, base / "evidence")
            baseline = {"services": {"afs-node": {"elf": {"class": 2, "byte_order": "little", "machine": 62}}}}

            def probe(_phase, role, action, **values):
                return run_probe(action, dict(values, role=role, api="http://example.invalid", owner=controller.owner))

            with patch.object(controller, "probe", side_effect=probe), patch.object(controller, "command") as command, \
                    patch.object(reinstall_probe, "package_identity", return_value=baseline):
                with self.assertRaisesRegex(ValueError, "ELF architecture differs"):
                    controller.run()
            command.assert_not_called()
            self.assertEqual(controller.report["status"], "FAILED")

    def test_uninstall_requires_unit_file_removal_even_when_systemd_reports_not_found(self):
        with tempfile.TemporaryDirectory() as directory:
            unit_path = Path(directory) / "agentos-afs-node.service"
            unit_path.symlink_to(unit_path.with_name("missing"))
            args = {"role": "B", "services": {"afs-node": {"unit_path": str(unit_path)}}}
            stopped = subprocess.CompletedProcess([], 1)
            absent = subprocess.CompletedProcess([], 1, "not-found\n", "")
            with patch.object(reinstall_probe, "executable", return_value="tool"), \
                    patch.object(reinstall_probe.subprocess, "run", side_effect=(stopped, absent, stopped, absent)):
                with self.assertRaisesRegex(ValueError, "unit was not removed"):
                    reinstall_probe.confirm_stopped("uninstalled", args)
                unit_path.unlink()
                record = reinstall_probe.confirm_stopped("uninstalled", args)
                self.assertEqual(record["removed_units"], [str(unit_path)])

    def test_home_nfs_export_probe_matches_only_the_configured_export(self):
        storage = {"home_nfs_source": "node-a:/home-data"}
        with patch.object(reinstall_probe, "executable", return_value="exportfs"), \
                patch.object(reinstall_probe.subprocess, "check_output") as exports:
            exports.return_value = "/home-data-copy *(rw)\n/home-data *(rw)\n"
            self.assertTrue(reinstall_probe.home_export_active(storage))
            exports.return_value = "/home-data-copy *(rw)\n"
            self.assertFalse(reinstall_probe.home_export_active(storage))

    def test_result_is_one_unprefixed_json_line(self):
        output = StringIO()
        with redirect_stdout(output):
            reinstall_probe.write_result({"node_id": "node-a"})
        self.assertEqual(output.getvalue(), '{"node_id": "node-a"}\n')
