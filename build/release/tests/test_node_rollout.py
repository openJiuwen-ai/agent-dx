"""Black-box rollout contracts with one shared Kubernetes/HTTP fixture."""
import contextlib
import copy
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import tempfile
import subprocess
import sys
import unittest
from unittest.mock import patch
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit


SCRIPT = Path(__file__).resolve().parents[1] / "node_rollout.py"
IMAGE = "registry/runtime@sha256:" + "a" * 64
OLD = "registry/runtime@sha256:" + "b" * 64


def load_rollout():
    spec = importlib.util.spec_from_file_location("node_rollout", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


rollout = load_rollout()


class Cluster:
    """Only the process and network boundaries are mocked, not the workflow."""

    def __init__(self):
        self.sts = {
            "metadata": {"name": "adx-node", "uid": "controller"},
            "spec": {"updateStrategy": {"type": "OnDelete"}, "template": {
                "spec": {"containers": [{"name": "runtime", "image": IMAGE}]}}},
            "status": {"updateRevision": "revision-new"},
        }
        self.pods = {name: self.pod(name) for name in ("adx-node-10", "adx-node-2")}
        self.calls = []
        self.instances = {name: [] for name in self.pods}
        self.migrations = []
        self.busy = 0
        self.busy_timeout = 0
        self.boot_polls = 0
        self.capacity = False
        self.lost_migrate = False
        self.lost_replacement_quiesce = False
        self.lost_verify = False
        self.completed_ops = {}
        self.delete_error = None
        self.replacement_error = None
        self.source_error = None
        self.drift = False
        self.pages = []
        self.task = None
        self.plan_path = None
        self.lost = set()
        self.delete_effects = []
        self.sessions = {}
        self.permits = 0
        self.rollback_polls = 0
        self.isolated_not_ready = False
        self.readiness_after_verify = {}
        self.registration_polls = 0
        self.configmaps = {}
        self.artifact_statuses = []
        self.status_overrides = {}
        self.inspect_timeouts = []

    def reply(self, action, result):
        if action in self.lost:
            self.lost.remove(action)
            raise OSError("lost " + action + " reply")
        return copy.deepcopy(result)

    @staticmethod
    def pod(name, new=False):
        image = IMAGE if new else OLD
        return {
            "metadata": {"name": name, "uid": name + ("-new" if new else "-old"),
                         "resourceVersion": "12" if new else "7",
                         "ownerReferences": [{"kind": "StatefulSet", "name": "adx-node",
                                              "uid": "controller", "controller": True}],
                         "labels": {"controller-revision-hash": "revision-new" if new else "old"}},
            "spec": {"nodeName": "different-host" if new else "original-host",
                     "containers": [{"name": "runtime", "image": image}]},
            "status": {"phase": "Running", "conditions": [{"type": "Ready", "status": "True"}],
                       "containerStatuses": [{"name": "runtime",
                       "ready": True, "state": {"running": {}}, "imageID": image}]},
        }

    def kubectl(self, args, **kwargs):
        self.calls.append(("kubectl", list(args)))
        if args[:2] == ["config", "current-context"]:
            return "frozen-context"
        if args[:2] == ["config", "view"]:
            return {"contexts": [{"context": {"namespace": "frozen-namespace"}}]}
        if args[:2] == ["get", "statefulset"]:
            return copy.deepcopy(self.sts)
        if args[:2] == ["get", "pods"]:
            return {"items": copy.deepcopy(list(self.pods.values()))}
        if args[:2] == ["get", "configmap"]:
            return copy.deepcopy(self.configmaps[args[2]])
        if args[0] == "exec":
            assert args[2:] == ["-c", "runtime", "--", "/opt/adx/bin/adxctl",
                                "--config", "/work/deployment.yaml", "status"]
            artifacts = {"state": "ready", "fallback_active": False, "external_declared": True,
                         "components": {"adxlet": {"actual_sha256": "a" * 64},
                                        "relay": {"actual_sha256": "c" * 64}}}
            if self.artifact_statuses:
                artifacts.update(self.artifact_statuses.pop(0))
            result = {"pod_uid": self.pods[args[1]]["metadata"]["uid"], "artifacts": artifacts,
                      "supervisor_instance": "supervisor-" + args[1]}
            result.update(self.status_overrides)
            return result
        if args[:2] == ["get", "pod"]:
            if args[2] not in self.pods:
                raise rollout.RemoteError(404, "NotFound", "Pod absent")
            pod = copy.deepcopy(self.pods[args[2]])
            if pod["metadata"]["uid"].endswith("-new") and self.boot_polls > 0:
                self.boot_polls -= 1
                pod["status"] = {"phase": "Pending", "containerStatuses": [{
                    "name": "runtime", "ready": False,
                    "state": {"waiting": {"reason": "ContainerCreating"}}, "imageID": ""}]}
            elif pod["metadata"]["uid"].endswith("-new") and self.isolated_not_ready:
                entry = self.task["nodes"][args[2]]
                if entry["phase"] != "verified":
                    pod["status"]["containerStatuses"][0]["ready"] = False
                else:
                    remaining = self.readiness_after_verify.setdefault(args[2], 2)
                    if remaining:
                        self.readiness_after_verify[args[2]] -= 1
                        pod["status"]["containerStatuses"][0]["ready"] = False
            return pod
        raise AssertionError((args, kwargs))

    def delete_pod(self, plan, name, pod_uid, resource_version):
        self.calls.append(("delete_pod", name, pod_uid, resource_version))
        intent = json.loads(self.plan_path.read_text())["journal"]["nodes"][name]["pending_delete"]
        assert pod_uid == intent["pod_uid"]
        assert resource_version == intent["pod_resource_version"]
        entry = self.task["nodes"][name]
        assert intent["permit_id"] == entry["permit_id"]
        assert entry["delete_resource_version"] == resource_version
        assert intent["attempted"]
        if self.delete_error:
            raise RuntimeError(self.delete_error)
        effect = self.delete_effects.pop(0) if self.delete_effects else "replace"
        if effect in ("timeout", "5xx"):
            if effect == "5xx":
                raise rollout.RemoteError(503, "Unavailable", "DELETE unavailable")
            raise OSError("lost DELETE reply")
        metadata = self.pods[name]["metadata"]
        if effect.startswith("conflict-"):
            if effect == "conflict-absent":
                del self.pods[name]
            elif effect == "conflict-new":
                self.pods[name] = self.pod(name, new=True)
            elif effect == "conflict-terminating":
                metadata["deletionTimestamp"] = "2026-11-27T00:00:00Z"
            raise rollout.RemoteError(409, "Conflict", "DELETE raced with Pod change")
        if effect == "404":
            del self.pods[name]
            raise rollout.RemoteError(404, "NotFound", "Pod absent during DELETE")
        if effect == "conflict":
            metadata["resourceVersion"] = str(int(metadata["resourceVersion"]) + 1)
            raise rollout.RemoteError(409, "Conflict", "RV changed")
        if effect == "absent":
            del self.pods[name]
        elif effect == "terminating":
            metadata["deletionTimestamp"] = "2026-11-27T00:00:00Z"
        else:
            assert metadata["uid"] == pod_uid
            assert metadata["resourceVersion"] == resource_version
            self.pods[name] = self.pod(name, new=True)
        if effect in ("absent", "terminating", "lost-replace"):
            raise OSError("lost DELETE reply")
        if self.replacement_error == "old-image":
            self.pods[name]["status"]["containerStatuses"][0]["imageID"] = OLD
        if self.replacement_error == "missing-status":
            self.pods[name]["status"].pop("containerStatuses")
        if self.replacement_error == "wrong-owner":
            self.pods[name]["metadata"]["ownerReferences"][0]["uid"] = "intruder"
        return {}

    def http(self, origin, method, path, body=None, *, timeout=660):
        self.calls.append((method, path, copy.deepcopy(body), origin))
        if path.endswith("/capabilities"):
            return {"version": 2, "node_protocol_version": 3, "migrate_deferral": True}
        if path.endswith("/inspect"):
            self.inspect_timeouts.append(timeout)
            name = path.split("/")[-2]
            pod = self.pods[name]
            new = pod["metadata"]["uid"].endswith("-new")
            # Mirror real Coordinator evidence(): unbound replacement reports strict_empty=False
            # and transitions isolated -> Quiescing -> verified as actions succeed.
            node_entry = self.task["nodes"][name] if self.task else None
            bound = node_entry is not None and node_entry["pod_uid"] == pod["metadata"]["uid"]
            if new:
                if bound and node_entry["phase"] == "verified":
                    phase = "verified"
                elif bound and node_entry["phase"] == "quiescing":
                    phase = "Quiescing"
                else:
                    phase = "isolated"
            else:
                phase = "normal"
            view = {"protocol_version": 3, "unknown": False, "strict_empty": bound,
                    "observed_pod_uid": pod["metadata"]["uid"],
                    "node_session_id": self.sessions.get(
                        name, name + ("-session-new" if new else "-session-old")),
                    "phase": phase,
                    "task_id": self.task["task_id"] if self.task else "", "epoch": 1,
                    "guarded_resume": True}
            if new and self.registration_polls:
                self.registration_polls -= 1
                view.update(node_session_id=name + "-session-old", observed_pod_uid=name + "-old")
                return view
            error = self.replacement_error if new else self.source_error
            if error == "missing-uid":
                view.pop("observed_pod_uid")
            if error == "wrong-uid":
                view["observed_pod_uid"] = "wrong"
            if error == "unknown":
                view["unknown"] = True
            return view
        if path.startswith("/instance-manager/"):
            query = parse_qs(urlsplit(path).query)
            self.pages.append(int(query["page"][0]))
            rows = self.instances[query["node_id"][0]]
            start = (int(query["page"][0]) - 1) * 1000
            return {"revision": 1, "epoch": 1, "count": len(rows),
                    "instanceInfos": copy.deepcopy(rows[start:start + 1000])}
        if method == "GET":
            if self.task is None:
                raise rollout.RemoteError(404, "NotFound", "task absent")
            return copy.deepcopy(self.task)
        assert body["operation_id"]
        if path.endswith("/tasks"):
            if self.task is None:
                self.task = {"task_id": body["task_id"], "epoch": body["epoch"],
                             "nodes": {node["node_id"]: dict(
                                 node, phase="pending", delete_resource_version=None, permit_id=None,
                                 original_session_id=node["node_session_id"])
                                 for node in body["nodes"]},
                             "operations": {}, "phase": "Active"}
            return self.reply("begin", self.task)
        assert body["task_id"] == self.task["task_id"]
        action = path.split("/")[-1]
        name = body.get("node_id")
        if self.task["phase"] == "Aborted" and action == "abort":
            return copy.deepcopy(self.task)
        if self.task["phase"] == "Aborting" and action not in ("abort", "revoke-delete"):
            assert action == "migrate" and body.get("rollback") is True
        if action == "prepare-node":
            if self.drift:
                self.sts["status"]["updateRevision"] = "external-drift"
            self.task["nodes"][name]["phase"] = "evacuating"
        elif action == "migrate":
            self.migrations.append(copy.deepcopy(body))
            op_id = body["operation_id"]
            if self.task["phase"] == "Aborting":
                assert op_id in self.task["operations"], "abort cannot start a migration"
                if self.rollback_polls:
                    self.rollback_polls -= 1
                    return {"outcome": "pending", "completed": False}
            if self.capacity:
                raise rollout.RemoteError(429, "ResourceExhausted", "no target")
            if op_id in self.completed_ops:
                return copy.deepcopy(self.completed_ops[op_id])
            operation = self.task["operations"].setdefault(op_id, {
                "environment_id": body["environment_id"], "source_node_id": name,
                "target_node_id": "peer", "phase": "Transferring"})
            if "migrate-pending" in self.lost:
                self.lost.remove("migrate-pending")
                raise OSError("lost pending migrate reply")
            if not any(row["instanceID"] == body["environment_id"] for row in self.instances[name]):
                raise rollout.RemoteError(409, "Aborted", "source ownership mismatch")
            if self.busy_timeout and body["environment_id"] == "running":
                self.busy_timeout -= 1
                self.instances[name].append(row("paused-late", "paused"))
                raise rollout.RemoteError(504, "DeadlineExceeded", "source remained busy")
            if self.busy and body["environment_id"] == "running":
                self.busy -= 1
                operation["phase"] = "Deferred"
                return {"outcome": "deferred", "completed": False}
            self.instances[name] = [row for row in self.instances[name]
                                    if row["instanceID"] != body["environment_id"]]
            receipt = {"outcome": "completed", "completed": True}
            self.completed_ops[op_id] = receipt
            operation["phase"] = "Completed"
            if self.lost_migrate:
                self.lost_migrate = False
                raise OSError("lost migrate reply")
            return copy.deepcopy(receipt)
        elif action == "quiesce":
            entry = self.task["nodes"][name]
            new = body["pod_uid"].endswith("-new")
            if body.get("delete_intent"):
                if "before-delete-intent" in self.lost:
                    self.lost.remove("before-delete-intent")
                    raise OSError("delete intent not delivered")
                assert body["permit_id"] == entry["permit_id"]
                stored = entry["delete_resource_version"]
                assert stored is None or stored == body["pod_resource_version"]
                entry["delete_resource_version"] = body["pod_resource_version"]
                return self.reply("delete-intent", {
                    "strict_empty": True, "unknown": False, "permit_id": entry["permit_id"]})
            if entry["pod_uid"] == body["pod_uid"] and entry["delete_resource_version"] is not None:
                raise rollout.RemoteError(409, "Conflict", "delete intent exists")
            if new:
                if entry["pod_uid"] != body["pod_uid"]:
                    assert entry["phase"] == "quiescing"
                    assert entry["delete_resource_version"] and entry["permit_id"]
                assert body["node_session_id"].endswith("-session-new")
                self.task["nodes"][name]["pod_uid"] = body["pod_uid"]
                self.task["nodes"][name]["node_session_id"] = body["node_session_id"]
                entry["delete_resource_version"] = None
                self.task["nodes"][name]["phase"] = "quiescing"
                if self.lost_replacement_quiesce:
                    self.lost_replacement_quiesce = False
                    raise OSError("lost replacement quiesce reply")
            if new:
                permit = "permit-new"
            else:
                self.permits += 1
                permit = "permit-old-" + str(self.permits)
            entry.update(phase="quiescing", permit_id=permit)
            return {"strict_empty": True, "unknown": False, "permit_id": permit}
        elif action == "revoke-delete":
            entry = self.task["nodes"][name]
            assert body["pod_uid"] == entry["pod_uid"]
            assert body["node_session_id"] == self.sessions.get(name, entry["node_session_id"])
            expected = body["expected_delete_resource_version"]
            assert expected and body["pod_resource_version"] != expected
            if entry["delete_resource_version"] is not None:
                assert entry["delete_resource_version"] == expected
                entry.update(delete_resource_version=None, permit_id=None)
            return self.reply("revoke-delete", self.task)
        elif action == "abort":
            stage = body["stage"]
            if stage == "freeze":
                self.task["phase"] = "Aborting"
                for operation in self.task["operations"].values():
                    if operation["phase"] in ("Prepared", "Deferring"):
                        operation["phase"] = ("Cancelled" if operation["phase"] == "Prepared"
                                              else "Deferred")
            elif stage == "restore-original":
                entry = self.task["nodes"][name]
                assert self.task["phase"] == "Aborting"
                original_session = (body["pod_uid"] == name + "-old"
                                    and body["node_session_id"] == entry["original_session_id"])
                if entry["delete_resource_version"] is not None or not original_session:
                    raise rollout.RemoteError(409, "Conflict", "original restore blocked")
                for op in self.task["operations"].values():
                    involves_node = name in (op["source_node_id"], op["target_node_id"])
                    if involves_node and op["phase"] not in ("Completed", "Cancelled", "Deferred"):
                        raise rollout.RemoteError(409, "Conflict", "original restore blocked")
                entry["phase"] = "RestoredOriginal"
            elif stage == "finalize":
                assert body["template_restored"] is True
                assert all(op["phase"] in ("Completed", "Cancelled", "Deferred")
                           for op in self.task["operations"].values())
                assert all(node["phase"] in ("verified", "pending", "RestoredOriginal")
                           for node in self.task["nodes"].values())
                self.task["phase"] = "Aborted"
            else:
                raise AssertionError(stage)
            return self.reply(stage, self.task)
        elif action == "verify-node":
            assert body["permit_id"] == "permit-new"
            self.task["nodes"][name]["phase"] = "verified"
            if self.lost_verify:
                self.lost_verify = False
                raise OSError("lost verify reply")
        elif action == "complete":
            assert all(node["phase"] == "verified" for node in self.task["nodes"].values())
            self.task["phase"] = "Completed"
        else:
            raise AssertionError(action)
        return copy.deepcopy(self.task)


def row(name, status):
    return {"instanceID": name, "status": status, "generation": 3, "revision": 4}


class AdxletCluster(Cluster):
    def __init__(self):
        super().__init__()
        self.maintenance = {}
        self.views = {}
        self.applies = []
        self.admin_paused = False
        self.candidate_failed = False
        self.rolled_back = False
        self.unknown = False
        self.already_target = False
        self.overrides = {}
        self.node_overrides = {}

    def kubectl(self, args, **kwargs):
        if args[0] != "exec":
            return super().kubectl(args, **kwargs)
        self.calls.append(("kubectl", list(args)))
        name = args[1]
        self.assert_command(args)
        operation = args.index("upgrade-adxlet") + 1
        if name not in self.views:
            self.views[name] = {
                "status": "idle", "task_id": None, "attempt": None,
                "supervisor_instance": "supervisor-" + name,
                "pod_uid": self.pods[name]["metadata"]["uid"],
                "deployment_mode": "standalone", "relay_running": True,
                "old_reaped": False, "old_session_id": None, "spawn_count": 0,
                "candidate_alive": True, "candidate_exit_code": None,
                "running_sha256": "a" * 64 if self.already_target else "b" * 64,
                "adxlet": {"node_id": name, "session_id": "old-" + name,
                           "observed_pod_uid": self.pods[name]["metadata"]["uid"],
                           "authority_initialized": True, "authority_reconciling": False,
                           "lifecycle_ready": True, "recovery_complete": True,
                           "relay_takeover_complete": True, "exiting": False,
                           "proxy_mode": "standalone", "upgrade_phase": "unmanaged",
                           "bootstrap_isolated": False, "last_recovery_error": ""}}
        view = self.views[name]
        if args[operation] == "query":
            result = copy.deepcopy(view)
            if "--task-id" in args:
                requested = args[args.index("--task-id") + 1]
                if self.unknown or requested != view["task_id"]:
                    result["status"] = "unknown"
            return result
        assert args[operation] == "apply"
        identity = (args[args.index("--task-id") + 1], args[args.index("--attempt") + 1])
        self.applies.append(identity)
        if view["status"] == "idle":
            view.update(status="failed" if self.candidate_failed else "succeeded",
                        task_id=identity[0], attempt=identity[1], spawn_count=1,
                        old_reaped=True, old_session_id=view["adxlet"]["session_id"],
                        candidate_alive=not self.candidate_failed,
                        candidate_exit_code=17 if self.candidate_failed else None,
                        running_sha256="a" * 64, target_sha256="a" * 64)
            view["adxlet"]["session_id"] = "new-" + name
            if self.rolled_back:
                view.update(status="rolled_back", candidate_alive=False, candidate_reaped=True,
                            candidate_session_id="new-" + name, old_sha256="b" * 64,
                            rollback_alive=True, rollback_spawn_count=1, running_sha256="b" * 64,
                            target_error={"code": "UpgradeFailed", "message": "candidate crashed"})
                view["adxlet"]["session_id"] = "rollback-" + name
            view.update(self.overrides)
            view["adxlet"].update(self.node_overrides)
        return self.reply("apply", view)

    @staticmethod
    def assert_command(args):
        assert args[2:9] == ["-c", "runtime", "--", "/opt/adx/bin/adxctl",
                             "--config", "/work/deployment.yaml", "upgrade-adxlet"]

    def http(self, origin, method, path, body=None):
        if not path.startswith("/v1/node-process-maintenance"):
            return super().http(origin, method, path, body)
        self.calls.append((method, path, copy.deepcopy(body)))
        if method == "GET":
            owner = path.rsplit("/", 1)[1]
            if owner not in self.maintenance:
                raise rollout.RemoteError(404, "NotFound", "unknown owner")
            record = self.maintenance[owner]
            view = self.views[record["node_id"]]
            record["current_session_id"] = view["adxlet"]["session_id"]
            return copy.deepcopy(self.maintenance[owner])
        owner = body["owner"]
        name = body["node_id"]
        if path.endswith("/prepare"):
            assert owner not in self.maintenance
            self.maintenance[owner] = {
                "owner": owner, "node_id": name, "pod_uid": body["pod_uid"],
                "state": "active", "old_session_id": body["expected_session_id"],
                "current_session_id": body["expected_session_id"],
                "current_session_routable": True, "current_reconciling": False,
                "admin_scheduling_paused": self.admin_paused,
                "accepting_allocations": False, "released": False,
                "released_session_id": None}
            return self.reply("prepare", self.maintenance[owner])
        assert path.endswith("/release")
        view = self.views[name]
        assert body["expected_session_id"] == view["adxlet"]["session_id"]
        receipt = self.maintenance[owner]
        receipt.update(state="released", released=True,
                       current_session_id=body["expected_session_id"],
                       released_session_id=body["expected_session_id"],
                       accepting_allocations=not self.admin_paused)
        return self.reply("release", receipt)


class AdxletRolloutTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "process.json"
        self.cluster = AdxletCluster()
        self.output = io.StringIO()
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(patch.object(rollout, "kubectl", self.cluster.kubectl))
        stack.enter_context(patch.object(rollout, "http", self.cluster.http))
        stack.enter_context(patch.object(rollout.time, "sleep"))
        stack.enter_context(contextlib.redirect_stdout(self.output))
        stack.enter_context(contextlib.redirect_stderr(self.output))

    def create(self, *args):
        with patch.object(rollout, "default_plan_path", return_value=self.path):
            return rollout.main(["apply-adxlet", "--coordinator", "http://coordinator",
                                 *([] if "--binary-url" in args else ["--binary", "/work/adxlet"]),
                                 "--sha256", "a" * 64, *args])

    def resume(self, *args):
        return rollout.main(["apply-adxlet", "--plan", str(self.path), *args])

    def maintenance_posts(self, action):
        endpoint = ("POST", f"/v1/node-process-maintenance/{action}")
        return [call for call in self.cluster.calls if call[:2] == endpoint]

    def releases(self):
        return self.maintenance_posts("release")

    def test_url_source_normalizes_sha_and_freezes_replay_arguments(self):
        url = "https://artifacts.example/adxlet?version=4"
        self.assertEqual(self.create("--binary-url", url, "--sha256", "A" * 64, "--confirm"), 0)
        plan = json.loads(self.path.read_text())
        self.assertEqual((plan["binary_source"], plan["binary_ref"]), ("url", url))
        self.assertEqual(plan["target_sha256"], "a" * 64)
        self.assertEqual(self.resume("--proceed"), 0)
        commands = (call[1] for call in self.cluster.calls if call[0] == "kubectl")
        applies = [command for command in commands if "apply" in command]
        self.assertEqual(len(applies), 2)
        for args in applies:
            self.assertNotIn("--binary", args)
            self.assertEqual(args[args.index("--binary-url") + 1], url)
            self.assertEqual(args[args.index("--sha256") + 1], "a" * 64)

    def test_url_adxlet_apply_and_query_budgets_cover_fetch(self):
        self.assertEqual(self.create("--binary-url", "https://example/adxlet", "--dry-run"), 0)
        plan = json.loads(self.output.getvalue())
        self.output.seek(0)
        self.output.truncate()
        self.cluster.overrides["status"] = "in_progress"
        with patch.object(rollout.time, "monotonic", side_effect=[0, 310, 421]):
            self.assertEqual(self.create("--binary-url", "https://example/adxlet"), 1)
        queries = [call for call in self.cluster.calls if call[0] == "kubectl" and "query" in call[1]]
        self.assertGreaterEqual(len(queries), 2)
        self.assertIn("deadline", self.output.getvalue())
        # Exercise the real subprocess boundary independently of the cluster fixture.
        spec = importlib.util.spec_from_file_location("unmocked_rollout", SCRIPT)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        with patch.object(module.subprocess, "run", return_value=SimpleNamespace(
                returncode=0, stdout="{}", stderr="")) as run:
            module.adxctl(plan, "adx-node-2", "apply")
        self.assertGreaterEqual(run.call_args.kwargs["timeout"], 240)

    def test_boot_fallback_stops_adxlet_batch_without_release(self):
        self.cluster.overrides["boot_fallback_active"] = True
        self.assertEqual(self.create(), 1)
        self.assertEqual(len(self.cluster.applies), 1)
        self.assertEqual(self.releases(), [])
        self.assertIn("active cold-start fallback", self.output.getvalue())

    def test_adxlet_timeout_records_only_redacted_transport_error(self):
        original = self.cluster.kubectl

        def timeout_apply(args, **kwargs):
            if "apply" in args:
                raise rollout.subprocess.TimeoutExpired(["kubectl", *args], kwargs["timeout"])
            return original(args, **kwargs)

        with patch.object(rollout, "kubectl", timeout_apply):
            self.assertEqual(self.create("--binary-url", "https://example/binary?token=private-value"), 1)
        journal = json.loads(self.path.read_text())["journal"]
        self.assertEqual(journal["last_error"], "adxctl command timed out on adx-node-2")
        self.assertNotIn("private-value", self.output.getvalue())
        self.assertEqual(self.releases(), [])

    def test_adxlet_discovery_rejects_fallback_and_status_sha_is_case_insensitive(self):
        original = self.cluster.kubectl

        def fallback(args, **kwargs):
            result = original(args, **kwargs)
            if args[0] == "exec":
                result["boot_fallback_active"] = True
            return result

        with patch.object(rollout, "kubectl", fallback):
            self.assertEqual(self.create(), 1)
        self.assertEqual(self.cluster.applies, [])
        self.assertEqual(self.releases(), [])
        self.assertIn("active cold-start fallback", self.output.getvalue())
        self.cluster.overrides.update(running_sha256="A" * 64, target_sha256="A" * 64)
        self.assertEqual(self.create("--sha256", "A" * 64), 0)
        self.assertEqual(json.loads(self.path.read_text())["binary"], "/work/adxlet")

    def test_rollback_releases_healthy_original_but_stops_batch_and_preserves_pause(self):
        for paused in (False, True):
            with self.subTest(paused=paused):
                self.cluster.__init__()
                self.path.unlink(missing_ok=True)
                self.cluster.rolled_back = True
                self.cluster.admin_paused = paused
                self.assertEqual(self.create("--batch-size", "2"), 1)
                self.assertEqual(len(self.releases()), 1)
                self.assertEqual(self.releases()[0][2]["expected_session_id"], "rollback-adx-node-2")
                self.assertEqual(len(self.cluster.applies), 1)
                receipt = next(iter(self.cluster.maintenance.values()))
                self.assertEqual(receipt["state"], "released")
                self.assertIs(receipt["admin_scheduling_paused"], paused)
                self.assertIs(receipt["accepting_allocations"], not paused)
                self.assertIn("candidate crashed", self.output.getvalue())
                self.assertIn("b" * 64, self.output.getvalue())
                self.assertIn("adx-node-2", self.output.getvalue())
                self.assertEqual(self.resume(), 1)
                self.assertEqual(len(self.releases()), 1)
                self.assertEqual(len(self.cluster.applies), 1)
                plan = json.loads(self.path.read_text())
                self.assertEqual(plan["journal"]["current_batch"], 0)
                self.assertEqual(set(plan["journal"]["nodes"]["adx-node-2"]),
                                 rollout.ADXLET_JOURNAL_FIELDS)

    def test_rollback_release_lost_reply_resumes_receipt_without_prepare_or_apply(self):
        self.cluster.rolled_back = True
        self.cluster.admin_paused = True
        self.cluster.lost.add("release")
        self.assertEqual(self.create(), 1)
        before = len(self.cluster.calls)
        self.assertEqual(self.resume(), 1)
        self.assertFalse(any(call[0] == "POST" for call in self.cluster.calls[before:]))
        self.assertEqual(len(self.cluster.applies), 1)
        self.assertEqual(len(self.releases()), 1)
        self.assertIn("rolled back", self.output.getvalue())

    def test_invalid_rollback_evidence_never_releases(self):
        cases = [("rollback_alive", False), ("rollback_spawn_count", 0),
                 ("rollback_spawn_count", 2), ("running_sha256", "c" * 64),
                 ("old_sha256", "a" * 64), ("old_sha256", None),
                 ("candidate_session_id", "rollback-adx-node-2")]
        ready_flags = ("authority_initialized", "lifecycle_ready", "recovery_complete", "relay_takeover_complete")
        blocked_flags = ("authority_reconciling", "exiting", "bootstrap_isolated")
        cases += [("node:" + key, False) for key in ready_flags]
        cases += [("node:" + key, True) for key in blocked_flags]
        cases += [("node:session_id", "old-adx-node-2"), ("node:last_recovery_error", "failed")]
        for key, value in cases:
            with self.subTest(key=key):
                self.cluster.__init__()
                self.path.unlink(missing_ok=True)
                self.cluster.rolled_back = True
                if key.startswith("node:"):
                    self.cluster.node_overrides[key[5:]] = value
                else:
                    self.cluster.overrides[key] = value
                self.assertEqual(self.create(), 1)
                self.assertEqual(self.releases(), [])
                self.assertTrue(all(item["state"] == "active"
                                    for item in self.cluster.maintenance.values()))
                self.assertEqual(len(self.cluster.applies), 1)

    def test_rollback_waits_for_coordinator_readiness_without_release(self):
        for key, value in (("current_session_routable", False), ("current_reconciling", True),
                           ("current_session_id", "other-session")):
            with self.subTest(key=key):
                self.check_rollback_waits_for_readiness(key, value)

    def check_rollback_waits_for_readiness(self, key, value):
        self.cluster.__init__()
        self.path.unlink(missing_ok=True)
        self.cluster.rolled_back = True
        original_http = self.cluster.http

        def unready(origin, method, path, body=None):
            result = original_http(origin, method, path, body)
            if path.startswith(rollout.MAINTENANCE):
                result[key] = value
            return result

        with patch.object(rollout, "http", side_effect=unready), \
                patch.object(rollout.time, "monotonic", side_effect=range(0, 2000, 100)):
            self.assertEqual(self.create(), 1)
        self.assertEqual(self.releases(), [])
        self.assertEqual(len(self.cluster.applies), 1)
        self.assertEqual(next(iter(self.cluster.maintenance.values()))["state"], "active")

    def test_rollback_rejects_corrupt_release_receipt_and_changed_pause(self):
        for key, value in (("released_session_id", "other-session"), ("released", False),
                           ("admin_scheduling_paused", True), ("accepting_allocations", False)):
            with self.subTest(key=key):
                self.check_corrupt_release_receipt(key, value)

    def check_corrupt_release_receipt(self, key, value):
        self.cluster.__init__()
        self.path.unlink(missing_ok=True)
        self.cluster.rolled_back = True
        original_http = self.cluster.http

        def corrupt(origin, method, path, body=None):
            result = original_http(origin, method, path, body)
            if method == "POST" and path.endswith("/release"):
                result[key] = value
            return result

        with patch.object(rollout, "http", side_effect=corrupt):
            self.assertEqual(self.create(), 1)
        self.assertEqual(len(self.cluster.applies), 1)
        self.assertEqual(len(self.releases()), 1)
        self.assertIn("receipt" if key in ("released", "released_session_id") else "pause",
                      self.output.getvalue())

    def test_prepare_lost_reply_after_previous_rollback_resumes_and_budget_covers_rollback(self):
        # 1) After a prior healthy rollback (un-scoped query reports status=rolled_back),
        # a new rollout whose prepare loses reply before apply must resume cleanly.
        for view in self.cluster.views.values():
            view["status"] = "rolled_back"
            view["task_id"] = "prior-rolled-back-task"
            view["rollback_alive"] = True
        self.cluster.lost.add("prepare")
        self.assertEqual(self.create(), 1)
        self.assertEqual(self.cluster.applies, [])
        self.assertEqual(self.resume(), 0)
        self.assertEqual(len(self.cluster.applies), 2)
        # 2) A slow rollback completing at 220s (>180s, <300s full-stage budget) must still release cleanly.
        self.cluster.__init__()
        self.path.unlink(missing_ok=True)
        self.cluster.rolled_back = True
        original_kubectl = self.cluster.kubectl
        polls = {"count": 0}

        def slow_rollback(args, **kwargs):
            result = original_kubectl(args, **kwargs)
            task_query = args[:1] == ["exec"] and "query" in args and "--task-id" in args
            if task_query and result.get("status") == "rolled_back":
                polls["count"] += 1
                if polls["count"] == 1:
                    pending = copy.deepcopy(result)
                    pending["status"] = "in_progress"
                    return pending
            return result

        # t=0 deadline setup -> t=220 after first in_progress poll -> second poll sees rolled_back & releases.
        with patch.object(rollout, "kubectl", side_effect=slow_rollback), \
                patch.object(rollout.time, "monotonic", side_effect=[0, 220, 221, 222, 223]):
            self.assertEqual(self.create(), 1)
        self.assertEqual(len(self.releases()), 1)
        self.assertEqual(next(iter(self.cluster.maintenance.values()))["state"], "released")

    def test_double_failure_never_releases(self):
        self.cluster.candidate_failed = True
        self.cluster.overrides.update(rollback_spawn_count=1, rollback_alive=False,
                                      target_error={"message": "candidate crashed"},
                                      error={"message": "candidate crashed; rollback crashed"})
        self.assertEqual(self.create(), 1)
        self.assertEqual(self.resume(), 1)
        self.assertEqual(self.releases(), [])
        self.assertEqual(len(self.cluster.applies), 1)
        self.assertEqual(next(iter(self.cluster.maintenance.values()))["state"], "active")

    def test_batches_confirmation_and_small_journal(self):
        self.assertEqual(self.create("--confirm", "--batch-size", "2"), 0)
        plan = json.loads(self.path.read_text())
        self.assertEqual(plan["journal"]["phase"], "awaiting_confirmation")
        self.assertEqual(len(self.cluster.applies), 1)
        self.assertEqual(self.resume("--proceed"), 0)
        plan = json.loads(self.path.read_text())
        self.assertEqual(plan["journal"]["phase"], "completed")
        self.assertEqual(len(self.cluster.applies), 2)
        for entry in plan["journal"]["nodes"].values():
            self.assertEqual(set(entry), {"owner", "task_id", "attempt", "pod_uid",
                                          "supervisor_instance", "target_sha256", "node_binary", "state"})

    def test_apply_lost_reply_resumes_same_attempt(self):
        self.cluster.lost.add("apply")
        self.assertEqual(self.create(), 1)
        self.assertEqual(self.resume(), 0)
        self.assertEqual(len(self.cluster.applies), 2)
        self.assertTrue(all(view["spawn_count"] == 1 for view in self.cluster.views.values()))

    def test_release_lost_reply_uses_receipt_without_new_prepare(self):
        self.cluster.lost.add("release")
        self.assertEqual(self.create(), 1)
        self.assertEqual(self.resume(), 0)
        self.assertEqual(len(self.maintenance_posts("prepare")), 2)

    def test_missing_maintenance_cannot_turn_own_upgrade_into_target_skip(self):
        self.cluster.lost.add("apply")
        self.assertEqual(self.create(), 1)
        self.cluster.maintenance.clear()
        self.assertEqual(self.resume(), 1)
        self.assertEqual(len(self.cluster.applies), 1)

    def test_failed_candidate_keeps_maintenance_and_stops_batch(self):
        self.cluster.candidate_failed = True
        self.assertEqual(self.create(), 1)
        self.assertEqual(self.resume(), 1)
        self.assertEqual(len(self.cluster.applies), 1)
        self.assertTrue(all(item["state"] == "active" for item in self.cluster.maintenance.values()))

    def test_admin_pause_is_preserved(self):
        self.cluster.admin_paused = True
        self.assertEqual(self.create(), 0)
        self.assertTrue(all(item["admin_scheduling_paused"] and not item["accepting_allocations"]
                            for item in self.cluster.maintenance.values()))

    def test_prepare_lost_reply_before_apply_resumes_same_attempt(self):
        self.cluster.lost.add("prepare")
        self.assertEqual(self.create(), 1)
        self.assertEqual(self.cluster.applies, [])
        self.assertEqual(len(self.cluster.maintenance), 1)
        self.assertEqual(self.resume(), 0)
        self.assertEqual(len(self.cluster.applies), 2)
        self.assertTrue(all(item["state"] == "released" for item in self.cluster.maintenance.values()))

    def test_unknown_or_replaced_pod_stops(self):
        self.cluster.lost.add("apply")
        self.assertEqual(self.create(), 1)
        self.cluster.unknown = True
        self.assertEqual(self.resume(), 1)
        self.assertEqual(len(self.cluster.applies), 1)
        self.cluster.unknown = False
        name = next(iter(self.cluster.views))
        self.cluster.pods[name]["metadata"]["uid"] = "recreated"
        self.assertEqual(self.resume(), 1)

    def test_already_target_skips_apply_and_maintenance(self):
        self.cluster.already_target = True
        self.assertEqual(self.create(), 0)
        self.assertEqual(self.cluster.applies, [])
        self.assertEqual(self.cluster.maintenance, {})

    def test_dry_run_and_plan_freeze(self):
        self.assertEqual(self.create("--dry-run"), 0)
        self.assertFalse(self.path.exists())
        self.assertEqual(self.create("--confirm"), 0)
        plan = json.loads(self.path.read_text())
        plan["target_sha256"] = "c" * 64
        self.path.write_text(json.dumps(plan))
        self.assertEqual(self.resume("--proceed"), 1)

    def test_each_readiness_fact_is_required_before_release(self):
        ready_flags = ("authority_initialized", "lifecycle_ready", "recovery_complete", "relay_takeover_complete")
        cases = [(key, False) for key in ready_flags]
        cases += [(key, True) for key in ("authority_reconciling", "exiting", "bootstrap_isolated")]
        cases += [("last_recovery_error", "recovery failed"), ("session_id", "old-adx-node-2")]
        for key, value in cases:
            with self.subTest(key=key):
                self.cluster.__init__()
                self.path.unlink(missing_ok=True)
                self.cluster.node_overrides[key] = value
                with patch.object(rollout.time, "monotonic", side_effect=range(0, 2000, 100)):
                    self.assertEqual(self.create(), 1)
                releases = [call for call in self.cluster.calls
                            if call[:2] == ("POST", "/v1/node-process-maintenance/release")]
                self.assertEqual(releases, [])

    def test_failed_live_process_evidence_never_releases(self):
        cases = [("candidate_alive", False), ("running_sha256", "c" * 64),
                 ("relay_running", False), ("supervisor_instance", "recreated")]
        for key, value in cases:
            with self.subTest(key=key):
                self.cluster.__init__()
                self.path.unlink(missing_ok=True)
                self.cluster.overrides[key] = value
                with patch.object(rollout.time, "monotonic", side_effect=range(0, 2000, 100)):
                    self.assertEqual(self.create(), 1)
                self.assertTrue(all(item["state"] == "active"
                                    for item in self.cluster.maintenance.values()))

    def test_frozen_attempt_cannot_be_edited(self):
        self.assertEqual(self.create("--confirm"), 0)
        plan = json.loads(self.path.read_text())
        plan["journal"]["nodes"][plan["nodes"][0]]["attempt"] = "another-attempt"
        self.path.write_text(json.dumps(plan))
        self.assertEqual(self.resume("--proceed"), 1)

    def test_proceed_rechecks_completed_batch_before_expansion(self):
        self.assertEqual(self.create("--confirm"), 0)
        self.cluster.unknown = True
        self.assertEqual(self.resume("--proceed"), 1)
        self.assertEqual(len(self.cluster.applies), 1)

    def test_nodes_filter_and_explicit_command_paths(self):
        with patch.object(self.cluster, "assert_command") as command:
            self.assertEqual(self.create("--nodes", "adx-node-10", "--config-path", "/custom/config",
                                         "--container", "custom", "--adxctl-bin", "/custom/adxctl"), 0)
        self.assertTrue(command.called)
        self.assertEqual(len(self.cluster.applies), 1)
        calls = [call[1] for call in self.cluster.calls if call[0] == "kubectl" and call[1][0] == "exec"]
        self.assertTrue(all(args[1] == "adx-node-10" for args in calls))
        self.assertTrue(all(args[2:8] == ["-c", "custom", "--", "/custom/adxctl",
                                         "--config", "/custom/config"] for args in calls))


class RelayRolloutTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[3])
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "relay.json"
        self.cluster = Cluster()
        self.views = {}
        self.applies = []
        self.mode = "success"
        self.output = io.StringIO()
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(patch.object(rollout, "kubectl", self.cluster.kubectl))
        self.real_relayctl = rollout.relayctl
        stack.enter_context(patch.object(rollout, "relayctl", self.relayctl))
        stack.enter_context(patch.object(rollout, "http", side_effect=AssertionError("Coordinator accessed")))
        stack.enter_context(patch.object(rollout.time, "sleep"))
        stack.enter_context(contextlib.redirect_stdout(self.output))
        stack.enter_context(contextlib.redirect_stderr(self.output))

    def relayctl(self, plan, name, operation, *args):
        view = self.views.setdefault(name, {"status": "idle", "pod_uid": name + "-old",
            "supervisor_instance": "supervisor-" + name, "task_id": None, "attempt": None,
            "relay": {"running": True, "ready": True, "sha256": "b" * 64,
                      "proxy_session_id": "old-" + name}})
        if operation == "query":
            result = copy.deepcopy(view)
            if args and args[1] != view["task_id"]:
                result["status"] = "unknown"
            elif result["status"] == "in_progress":
                view["status"] = "succeeded"
            return result
        self.applies.append((name, args))
        view.update(task_id=args[1], attempt=args[3], target_sha256=args[7])
        if self.mode == "rollback":
            view.update(status="rolled_back", rollback_spawn_count=1, candidate_reaped=True,
                        old_sha256="b" * 64, target_error={"message": "candidate crashed"})
        elif self.mode == "failed":
            view.update(status="failed", error="failed")
        else:
            view.update(status="in_progress" if self.mode == "lost" else "succeeded")
            view["relay"].update(sha256=args[7], proxy_session_id="new-" + name)
            if self.mode == "lost":
                self.mode = "success"
                raise OSError("lost reply")
        return copy.deepcopy(view)

    def create(self, *args):
        with patch.object(rollout, "default_plan_path", return_value=self.path):
            return rollout.main(["apply-relay",
                                 *([] if "--binary-url" in args else ["--binary", "/work/relay"]),
                                 "--sha256", "a" * 64, *args])

    def resume(self, *args):
        return rollout.main(["apply-relay", "--plan", str(self.path), *args])

    def test_url_source_normalizes_sha_and_preserves_local_plan_contract(self):
        url = "http://artifacts.example/relay"
        self.assertEqual(self.create("--binary-url", url, "--sha256", "A" * 64, "--confirm"), 0)
        plan = json.loads(self.path.read_text())
        self.assertEqual((plan["binary_source"], plan["binary_ref"]), ("url", url))
        self.assertEqual(plan["target_sha256"], "a" * 64)
        self.assertEqual(self.resume("--proceed"), 0)
        for _, args in self.applies:
            self.assertNotIn("--binary", args)
            self.assertEqual(args[args.index("--binary-url") + 1], url)
            self.assertEqual(args[args.index("--sha256") + 1], "a" * 64)
        self.path.unlink()
        self.views.clear()
        self.assertEqual(self.create(), 0)
        self.assertEqual(json.loads(self.path.read_text())["binary"], "/work/relay")

    def test_url_relay_subprocess_and_query_budgets_cover_fetch(self):
        self.assertEqual(self.create("--binary-url", "https://example/relay", "--dry-run"), 0)
        plan = json.loads(self.output.getvalue())
        response = {"status": "in_progress"}
        with patch.object(rollout.subprocess, "run", return_value=SimpleNamespace(
                returncode=0, stdout=json.dumps(response), stderr="")) as run:
            self.assertEqual(self.real_relayctl(plan, "adx-node-2", "apply"), response)
        self.assertEqual(run.call_args.kwargs["timeout"], 251)
        original = self.relayctl
        polls = []

        def progressing(plan, name, operation, *args):
            result = original(plan, name, operation, *args)
            if result.get("task_id"):
                result["status"] = "in_progress"
                polls.append(operation)
            return result

        with patch.object(rollout, "relayctl", progressing), \
                patch.object(rollout.time, "monotonic", side_effect=[0, 140, 252]):
            self.assertEqual(self.create("--binary-url", "https://example/relay"), 1)
        self.assertEqual(polls, ["apply", "query"])
        self.assertIn("deadline", self.output.getvalue())

    def test_relay_timeout_records_only_redacted_transport_error(self):
        original = self.relayctl

        def real_apply(plan, name, operation, *args):
            if operation == "apply":
                return self.real_relayctl(plan, name, operation, *args)
            return original(plan, name, operation, *args)

        def timeout(command, **kwargs):
            raise rollout.subprocess.TimeoutExpired(command, kwargs["timeout"])

        with patch.object(rollout, "relayctl", real_apply), patch.object(rollout.subprocess, "run", timeout):
            self.assertEqual(self.create("--binary-url", "https://example/binary?token=private-value"), 1)
        journal = json.loads(self.path.read_text())["journal"]
        self.assertEqual(journal["last_error"], "adxctl upgrade-relay timed out on adx-node-2")
        self.assertNotIn("private-value", self.output.getvalue())

    def test_boot_fallback_stops_relay_batch(self):
        original = self.relayctl

        def fallback(plan, name, operation, *args):
            result = original(plan, name, operation, *args)
            if result.get("task_id"):
                result["boot_fallback_active"] = True
            return result

        with patch.object(rollout, "relayctl", fallback):
            self.assertEqual(self.create(), 1)
        self.assertEqual(len(self.applies), 1)
        self.assertIn("active cold-start fallback", self.output.getvalue())

    def test_relay_discovery_rejects_fallback_and_status_sha_is_case_insensitive(self):
        original = self.relayctl

        def fallback(plan, name, operation, *args):
            return dict(original(plan, name, operation, *args), boot_fallback_active=True)

        with patch.object(rollout, "relayctl", fallback):
            self.assertEqual(self.create(), 1)
        self.assertEqual(self.applies, [])
        self.assertIn("active cold-start fallback", self.output.getvalue())

        def uppercase(plan, name, operation, *args):
            result = original(plan, name, operation, *args)
            if result.get("target_sha256"):
                result["target_sha256"] = result["target_sha256"].upper()
                result["relay"]["sha256"] = result["relay"]["sha256"].upper()
            return result

        with patch.object(rollout, "relayctl", uppercase):
            self.assertEqual(self.create("--sha256", "A" * 64), 0)

    def test_source_validation_is_shared_by_process_commands(self):
        for command in ("apply-adxlet", "apply-relay"):
            base = [command, "--sha256", "A" * 64]
            if command == "apply-adxlet":
                base += ["--coordinator", "http://coordinator"]
            with self.subTest(command=command):
                argv = [sys.executable, str(SCRIPT), *base, "--binary", "/work/bin",
                        "--binary-url", "https://example/bin"]
                result = subprocess.run(argv, capture_output=True, text=True, check=False, timeout=30)
                self.assertEqual(result.returncode, 2)
                self.assertIn("not allowed with argument", result.stderr)
                self.assertEqual(rollout.main(base), 1)
                missing_sha = [command, "--binary-url", "https://example/bin"]
                if command == "apply-adxlet":
                    missing_sha += ["--coordinator", "http://coordinator"]
                self.assertEqual(rollout.main(missing_sha), 1)
                for url in ("file:///work/bin", "http:///bin", "https://user:secret@example/bin",
                            "https://user@example/bin", "https://:secret@example/bin", "https://[bad"):
                    self.assertEqual(rollout.main([*base, "--binary-url", url]), 1)
                for sha in ("a" * 63, "a" * 65, "g" * 64, "a" * 63 + " "):
                    self.assertEqual(rollout.main([*base, "--binary", "/work/bin", "--sha256", sha]), 1)
        self.assertEqual(self.cluster.calls, [])
        self.assertFalse(self.path.exists())

    def test_sha_normalizer_and_frozen_source_validation(self):
        self.assertEqual(rollout.normalize_sha256("Ab" * 32), "ab" * 32)
        for value in (None, 1, "", "a" * 63, "g" * 64):
            with self.assertRaises(rollout.RolloutError):
                rollout.normalize_sha256(value)
        self.assertEqual(self.create("--binary-url", "https://example/bin", "--dry-run"), 0)
        plan = json.loads(self.output.getvalue())
        plan["target_sha256"] = "A" * 64
        for entry in plan["journal"]["nodes"].values():
            entry["target_sha256"] = "A" * 64
        rollout.validate_plan(plan)
        self.assertEqual(plan["target_sha256"], "a" * 64)
        plan["binary_ref"] = "https://user:secret@example/bin"
        with self.assertRaises(rollout.RolloutError):
            rollout.validate_plan(plan)

    def test_batches_status_dry_run_and_confirmation(self):
        self.assertEqual(self.create("--dry-run"), 0)
        self.assertFalse(self.path.exists())
        self.assertEqual(self.create("--confirm", "--batch-size", "2"), 0)
        self.assertEqual(len(self.applies), 1)
        self.assertEqual(rollout.main(["status", "--plan", str(self.path)]), 0)
        self.assertEqual(self.resume("--proceed"), 0)
        self.assertEqual(len(self.applies), 2)
        self.assertEqual(json.loads(self.path.read_text())["journal"]["phase"], "completed")

    def test_timeouts_and_drift(self):
        for option, value in (("--drain-timeout-secs", "-1"), ("--drain-timeout-secs", "31"),
                              ("--ready-timeout-secs", "0"), ("--ready-timeout-secs", "86401")):
            self.assertEqual(self.create(option, value), 1)
        self.assertEqual(self.create("--confirm", "--drain-timeout-secs", "0",
                                     "--ready-timeout-secs", "86400"), 0)
        self.assertIn("0", self.applies[0][1])
        self.assertEqual(self.resume("--drain-timeout-secs", "1"), 1)
        self.assertEqual(self.resume("--ready-timeout-secs", "30"), 1)
        self.assertEqual(self.resume("--proceed"), 0)

    def test_lost_reply_and_rollback(self):
        self.mode = "lost"
        self.assertEqual(self.create(), 1)
        self.assertEqual(self.resume(), 0)
        self.assertEqual(len(self.applies), 2)
        self.path.unlink()
        self.views.clear()
        self.applies.clear()
        self.mode = "rollback"
        self.assertEqual(self.create(), 1)
        self.assertEqual(self.resume(), 1)
        self.assertEqual(len(self.applies), 1)
        self.assertIn("candidate crashed", self.output.getvalue())

    def test_failed_identity_and_kind(self):
        self.mode = "failed"
        self.assertEqual(self.create(), 1)
        self.assertEqual(self.resume(), 1)
        self.assertEqual(len(self.applies), 1)
        for command in ("apply-pod", "apply-adxlet", "abort-pod"):
            self.assertEqual(rollout.main([command, "--plan", str(self.path)]), 1)
        self.views["adx-node-2"]["supervisor_instance"] = "different"
        self.assertEqual(self.resume(), 1)

    def test_apply_nonzero_json_and_transport_failure(self):
        plan = {"context": "ctx", "namespace": "ns", "container": "runtime",
                "adxctl_bin": "/opt/adx/bin/adxctl", "config_path": "/work/deployment.yaml",
                "drain_timeout_secs": 0, "ready_timeout_secs": 86400}
        response = {"status": "rolled_back", "target_error": "candidate crashed"}
        with patch.object(rollout.subprocess, "run", return_value=SimpleNamespace(
                returncode=1, stdout=json.dumps(response), stderr="failed")) as run:
            self.assertEqual(self.real_relayctl(plan, "adx-node-2", "apply"), response)
            self.assertEqual(run.call_args.kwargs["timeout"], 172840)
        with patch.object(rollout.subprocess, "run", return_value=SimpleNamespace(
                returncode=1, stdout="disconnected", stderr="transport")):
            with self.assertRaises(rollout.RolloutError):
                self.real_relayctl(plan, "adx-node-2", "apply")


class RolloutTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "plan.json"
        self.cluster = Cluster()
        self.cluster.plan_path = self.path
        self.output = io.StringIO()
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)
        self.real_kdelete_pod = rollout.kdelete_pod
        self.stack.enter_context(patch.object(rollout, "kubectl", self.cluster.kubectl))
        self.stack.enter_context(patch.object(rollout, "kdelete_pod", self.cluster.delete_pod))
        self.stack.enter_context(patch.object(rollout, "http", self.cluster.http))
        self.stack.enter_context(patch.object(rollout.time, "sleep"))
        self.stack.enter_context(contextlib.redirect_stdout(self.output))
        self.stack.enter_context(contextlib.redirect_stderr(self.output))

    def cli(self, *args):
        return rollout.main(list(args))

    def create(self, *args):
        with patch.object(rollout, "default_plan_path", return_value=self.path):
            return self.cli("apply-pod", "--coordinator", "http://coordinator", *args)

    def external_manifest(self, raw=None, *, mounted=False):
        raw = raw if raw is not None else (
            'future: ignored\ncomponents:\n'
            '  adxlet: {url: "https://example/adxlet", sha256: "' + "A" * 64 + '", future: 1}\n'
            '  relay: {url: "http://example/relay", sha256: "' + "C" * 64 + '"}\n'
            '  future: {unrecognized: true}\nready: {future: ignored}\n')
        spec = self.cluster.sts["spec"]["template"]["spec"]
        spec["volumes"] = [{"name": "configuration" if mounted else "adx-iac-config",
                            "configMap": {"name": "adx-iac-123"}}]
        if mounted:
            spec["containers"][0]["volumeMounts"] = [
                {"name": "configuration", "mountPath": "/etc/adx-iac"}]
        self.cluster.configmaps["adx-iac-123"] = {"metadata": {"name": "adx-iac-123"},
                                                  "data": {"artifacts.yaml": raw}}
        return raw

    def test_external_manifest_freezes_raw_hash_and_normalized_targets(self):
        raw = self.external_manifest(mounted=True)
        self.assertEqual(self.create("--dry-run"), 0)
        plan = json.loads(self.output.getvalue())
        self.assertEqual(plan["artifacts_mode"], "external")
        self.assertEqual(plan["artifacts_configmap"], "adx-iac-123")
        self.assertEqual(plan["artifacts_sha256"], hashlib.sha256(raw.encode()).hexdigest())
        self.assertEqual(plan["artifact_targets"], {"adxlet": "a" * 64, "relay": "c" * 64})
        self.assertFalse(any(call[0] == "POST" for call in self.cluster.calls))
        self.assert_no_patch()

    def test_external_empty_components_and_unknown_fields_are_allowed(self):
        for raw in ("future: true\n", "components: {}\n", "components: {future: null}\n",
                    '{"components": {}, "future": []}'):
            with self.subTest(raw=raw):
                self.fresh_cluster()
                self.external_manifest(raw)
                self.assertEqual(self.create(), 0)
                plan = json.loads(self.path.read_text())
                self.assertEqual(plan["artifacts_mode"], "external")
                self.assertEqual(plan["artifact_targets"], {})

    def test_invalid_manifest_fails_before_any_delete(self):
        for raw in ("components: [", "components: null", "[]", "", "components: {adxlet: {}}",
                    "components: {adxlet: {url: https://example/bin, sha256: invalid}}",
                    'components: {relay: {sha256: "' + "a" * 64 + '"}}',
                    'components: {adxlet: {url: "file:///bin", sha256: "' + "a" * 64 + '"}}'):
            with self.subTest(raw=raw):
                self.fresh_cluster()
                self.external_manifest(raw)
                self.assertEqual(self.create(), 1)
                self.assertFalse(any(call[0] == "delete_pod" for call in self.cluster.calls))
                self.assertFalse(self.actions("prepare-node"))

    def test_artifact_manifest_drift_guard_runs_immediately_before_delete(self):
        for change in ("bytes", "name", "removed", "appeared"):
            with self.subTest(change=change):
                self.check_manifest_drift_before_delete(change)

    def check_manifest_drift_before_delete(self, change):
        self.fresh_cluster()
        self.external_manifest()
        if change == "appeared":
            self.cluster.configmaps["adx-iac-123"]["data"] = {}
        original = self.cluster.http

        def drift(origin, method, path, body=None, **kwargs):
            result = original(origin, method, path, body, **kwargs)
            if body and body.get("delete_intent"):
                if change == "name":
                    spec = self.cluster.sts["spec"]["template"]["spec"]
                    spec["volumes"][0]["configMap"]["name"] = "adx-iac-other"
                    self.cluster.configmaps["adx-iac-other"] = {"data": {"artifacts.yaml": "{}"}}
                elif change == "removed":
                    self.cluster.configmaps["adx-iac-123"]["data"] = {}
                else:
                    self.cluster.configmaps["adx-iac-123"]["data"]["artifacts.yaml"] = "{}\n"
            return result

        with patch.object(rollout, "http", drift):
            self.assertEqual(self.create(), 1)
        self.assertFalse(any(call[0] == "delete_pod" for call in self.cluster.calls))
        self.assertIn("artifact", self.journal()["last_error"].lower())

    def test_image_only_freeze_skips_status_and_unreferenced_configmap_reads(self):
        self.assertEqual(self.create(), 0)
        self.assertEqual(json.loads(self.path.read_text())["artifacts_mode"], "image-only")
        self.assertFalse(any(call[0] == "kubectl" and
                             (call[1][0] == "exec" or call[1][:2] == ["get", "configmap"])
                             for call in self.cluster.calls))

    def test_referenced_configmap_without_manifest_preserves_image_only_behavior(self):
        self.external_manifest()
        self.cluster.configmaps["adx-iac-123"]["data"] = {"config.json": "{}"}
        self.assertEqual(self.create(), 0)
        self.assertEqual(json.loads(self.path.read_text())["artifacts_mode"], "image-only")
        self.assertFalse(any(call[0] == "kubectl" and call[1][0] == "exec"
                             for call in self.cluster.calls))

    def test_unrelated_configmaps_preserve_image_only_without_reads(self):
        for count in (1, 2):
            with self.subTest(count=count):
                self.fresh_cluster()
                spec = self.cluster.sts["spec"]["template"]["spec"]
                spec["volumes"] = [{"name": f"ordinary-{i}", "configMap": {"name": f"settings-{i}"}}
                                   for i in range(count)]
                self.assertEqual(self.create(), 0)
                self.assertEqual(json.loads(self.path.read_text())["artifacts_mode"], "image-only")
                self.assertFalse(any(call[0] == "kubectl" and
                                     (call[1][0] == "exec" or call[1][:2] == ["get", "configmap"])
                                     for call in self.cluster.calls))

    def test_pending_target_identity_waits_within_startup_budget(self):
        for role in ("adxlet", "relay"):
            with self.subTest(role=role):
                self.fresh_cluster()
                self.external_manifest()
                components = {"adxlet": {"actual_sha256": "a" * 64}, "relay": {"actual_sha256": "c" * 64}}
                components[role] = {"actual_sha256": None}
                self.cluster.artifact_statuses = [{"components": components}]
                with patch.object(rollout.time, "time", return_value=1000), \
                        patch.object(rollout.time, "sleep", side_effect=KeyboardInterrupt):
                    self.assertEqual(self.create(), 130)
                self.assertFalse(self.actions("verify-node"))
                with patch.object(rollout.time, "time", return_value=1001):
                    self.assertEqual(self.resume(), 0)
                self.assertEqual(self.journal()["phase"], "completed")

    def test_pending_identity_expires_cleanly_on_resume(self):
        self.external_manifest()
        self.cluster.status_overrides = {"artifacts": {
            "state": "ready", "fallback_active": False, "external_declared": True,
            "components": {"adxlet": {"actual_sha256": None}, "relay": {"actual_sha256": "c" * 64}}}}
        with patch.object(rollout.time, "time", return_value=1000), \
                patch.object(rollout.time, "sleep", side_effect=KeyboardInterrupt):
            self.assertEqual(self.create(), 130)
        with patch.object(rollout.time, "time", return_value=1900):
            self.assertEqual(self.resume(), 1)
        self.assertIn("900s budget", self.journal()["last_error"])
        self.assertFalse(self.actions("verify-node"))

    def test_external_verified_wait_and_batch_recheck_gate_before_inspect(self):
        for phase, observation in (("first", 1), ("waiting", 2), ("batch", 2)):
            for change in ("sha", "fallback", "supervisor"):
                with self.subTest(phase=phase, change=change):
                    self.check_external_status_before_inspect(phase, observation, change)

    def check_external_status_before_inspect(self, phase, observation, change):
        self.fresh_cluster()
        self.external_manifest()
        self.cluster.isolated_not_ready = phase == "waiting"
        original = self.cluster.kubectl
        verified_statuses = []

        def changed_status(args, **kwargs):
            result = original(args, **kwargs)
            if args[0] == "exec" and self.cluster.task["nodes"][args[1]]["phase"] == "verified":
                verified_statuses.append(args[1])
                if len(verified_statuses) == observation:
                    if change == "sha":
                        result["artifacts"]["components"]["relay"]["actual_sha256"] = "d" * 64
                    elif change == "fallback":
                        result["artifacts"]["fallback_active"] = True
                    else:
                        result["supervisor_instance"] = "restarted"
            return result

        with patch.object(rollout, "kubectl", changed_status):
            self.assertEqual(self.create(), 1)
        self.assertEqual(len(verified_statuses), observation)
        # The failing status must stop before the next Coordinator inspect.
        self.assertEqual(self.cluster.calls[-1][0], "kubectl")
        self.assertEqual(self.cluster.calls[-1][1][0], "exec")
        self.assertEqual(len(self.actions("prepare-node")), 1)

    def test_external_requires_and_persists_supervisor_instance(self):
        for instance in (None, "", "  ", 3):
            with self.subTest(instance=instance):
                self.fresh_cluster()
                self.external_manifest()
                self.cluster.status_overrides = {"supervisor_instance": instance}
                self.assertEqual(self.create(), 1)
                self.assertFalse(self.actions("verify-node"))
        self.fresh_cluster()
        self.external_manifest()
        self.assertEqual(self.create(), 0)
        for name, state in self.journal()["nodes"].items():
            self.assertEqual(state["binding"]["supervisor_instance"], "supervisor-" + name)

    def test_external_rejects_missing_supervisor_instance(self):
        self.external_manifest()
        original = self.cluster.kubectl

        def missing_instance(args, **kwargs):
            result = original(args, **kwargs)
            if args[0] == "exec":
                result.pop("supervisor_instance")
            return result

        with patch.object(rollout, "kubectl", missing_instance):
            self.assertEqual(self.create(), 1)
        self.assertFalse(self.actions("verify-node"))

    def test_external_supervisor_change_during_registration_stops_on_resume(self):
        self.external_manifest()
        self.cluster.registration_polls = 1
        with patch.object(rollout.time, "sleep", side_effect=KeyboardInterrupt):
            self.assertEqual(self.create(), 130)
        self.cluster.status_overrides = {"supervisor_instance": "restarted"}
        self.assertEqual(self.resume(), 1)
        self.assertFalse(self.actions("verify-node"))

    def test_verified_readiness_deadline_survives_resume_and_bounds_inspect(self):
        self.external_manifest()
        self.cluster.isolated_not_ready = True
        with patch.object(rollout.time, "time", return_value=1000), \
                patch.object(rollout.time, "sleep", side_effect=KeyboardInterrupt):
            self.assertEqual(self.create(), 130)
        self.assertEqual(self.journal()["nodes"]["adx-node-2"]["phase"], "verified")
        self.assertNotIn("replacement_ready_at", self.journal()["nodes"]["adx-node-2"])
        self.cluster.inspect_timeouts.clear()
        with patch.object(rollout.time, "time", return_value=1898), \
                patch.object(rollout.time, "sleep", side_effect=KeyboardInterrupt):
            self.assertEqual(self.resume(), 130)
        self.assertEqual(self.cluster.inspect_timeouts, [2])
        with patch.object(rollout.time, "time", return_value=1900), \
                patch.object(rollout.time, "sleep", side_effect=AssertionError("expired readiness must fail")):
            self.assertEqual(self.resume(), 1)
        self.assertIn("900s budget", self.journal()["last_error"])
        self.assertEqual(len(self.actions("prepare-node")), 1)

    def test_replacement_inspect_uses_remaining_startup_budget(self):
        self.external_manifest()
        self.cluster.registration_polls = 1
        with patch.object(rollout.time, "time", return_value=1000), \
                patch.object(rollout.time, "sleep", side_effect=KeyboardInterrupt):
            self.assertEqual(self.create(), 130)
        original = self.cluster.http
        timeouts = []

        def slow_inspect(origin, method, path, body=None, **kwargs):
            if path.endswith("/inspect"):
                timeouts.append(kwargs.get("timeout"))
                raise TimeoutError("Coordinator unavailable")
            return original(origin, method, path, body, **kwargs)

        with patch.object(rollout, "http", slow_inspect), \
                patch.object(rollout.time, "time", return_value=1899.5), \
                patch.object(rollout.time, "sleep", side_effect=KeyboardInterrupt):
            self.assertEqual(self.resume(), 130)
        self.assertEqual(timeouts, [0.5])
        self.assertFalse(self.actions("verify-node"))

    def test_verified_inspect_timeout_rechecks_artifacts_before_retry(self):
        self.external_manifest()
        original = self.cluster.http
        slow_reads = []

        def slow_inspect(origin, method, path, body=None, **kwargs):
            result = original(origin, method, path, body, **kwargs)
            if path.endswith("/inspect") and result["phase"] == "verified":
                slow_reads.append(kwargs.get("timeout"))
                self.cluster.artifact_statuses = [{"fallback_active": True}]
                raise TimeoutError("Coordinator unavailable")
            return result

        with patch.object(rollout, "http", slow_inspect):
            self.assertEqual(self.create(), 1)
        self.assertEqual(slow_reads, [5])
        self.assertEqual(self.cluster.calls[-1][0], "kubectl")
        self.assertEqual(self.cluster.calls[-1][1][0], "exec")
        self.assertEqual(len(self.actions("prepare-node")), 1)

    def test_first_ready_observation_after_slow_inspect_cannot_exceed_deadline(self):
        self.external_manifest()
        clock = [1000]
        original = self.cluster.http

        def slow_verified_inspect(origin, method, path, body=None, **kwargs):
            result = original(origin, method, path, body, **kwargs)
            if path.endswith("/inspect") and result["phase"] == "verified":
                clock[0] = 1901
            return result

        with patch.object(rollout, "http", slow_verified_inspect), \
                patch.object(rollout.time, "time", side_effect=lambda: clock[0]):
            self.assertEqual(self.create(), 1)
        self.assertIn("900s budget", self.journal()["last_error"])
        self.assertNotIn("replacement_ready_at", self.journal()["nodes"]["adx-node-2"])

    def test_readiness_budget_ends_after_first_successful_ready_observation(self):
        self.external_manifest()
        self.cluster.isolated_not_ready = True
        with patch.object(rollout.time, "time", return_value=1000), \
                patch.object(rollout.time, "sleep", side_effect=KeyboardInterrupt):
            self.assertEqual(self.create(), 130)
        self.cluster.isolated_not_ready = False
        clock = [1001]
        original = self.cluster.http

        def advance_after_ready(origin, method, path, body=None, **kwargs):
            result = original(origin, method, path, body, **kwargs)
            if path.endswith("/inspect") and result["phase"] == "verified":
                saved = self.journal()["nodes"]["adx-node-2"]
                if "replacement_ready_at" in saved:
                    clock[0] = 3000
            return result

        with patch.object(rollout, "http", advance_after_ready), \
                patch.object(rollout.time, "time", side_effect=lambda: clock[0]):
            self.assertEqual(self.resume(), 0)
        self.assertEqual(self.journal()["nodes"]["adx-node-2"]["replacement_ready_at"], 1001)

    def test_pod_ready_condition_gates_first_ready_and_batch_recheck(self):
        self.external_manifest()
        original = self.cluster.kubectl

        def gated_pod(args, **kwargs):
            result = original(args, **kwargs)
            if args[:2] == ["get", "pod"]:
                result["status"]["conditions"] = [{"type": "Ready", "status": "False"}]
            return result

        with patch.object(rollout.time, "time", return_value=1000), \
                patch.object(rollout.time, "sleep", side_effect=KeyboardInterrupt):
            with patch.object(rollout, "kubectl", gated_pod):
                self.assertEqual(self.create(), 130)
            state = self.journal()["nodes"]["adx-node-2"]
            self.assertEqual(state["phase"], "verified")
            self.assertNotIn("replacement_ready_at", state)
            self.assertEqual(len(self.actions("prepare-node")), 1)

            def gated_after_first_ready(args, **kwargs):
                if "replacement_ready_at" in self.journal()["nodes"]["adx-node-2"]:
                    return gated_pod(args, **kwargs)
                return original(args, **kwargs)

            with patch.object(rollout, "kubectl", gated_after_first_ready):
                self.assertEqual(self.resume(), 130)
        self.assertIn("replacement_ready_at", self.journal()["nodes"]["adx-node-2"])
        self.assertEqual(len(self.actions("prepare-node")), 1)

    def test_batch_unreadable_status_expires_with_original_startup_budget(self):
        self.external_manifest()
        original = self.cluster.kubectl
        clock = [1000]
        failures = []

        def unreadable_on_recheck(args, **kwargs):
            if args[0] == "exec" and self.cluster.task["nodes"][args[1]]["phase"] == "verified":
                clock[0] = max(clock[0], 1001)
                if "replacement_ready_at" in self.journal()["nodes"][args[1]]:
                    failures.append(clock[0])
                    raise OSError("status unavailable")
            return original(args, **kwargs)

        def expire(_):
            if clock[0] == 3000:
                raise AssertionError("retried unreadable artifacts after deadline")
            clock[0] = 3000

        with patch.object(rollout, "kubectl", unreadable_on_recheck), \
                patch.object(rollout.time, "time", side_effect=lambda: clock[0]), \
                patch.object(rollout.time, "sleep", side_effect=expire):
            self.assertEqual(self.create(), 1)
        state = self.journal()["nodes"]["adx-node-2"]
        self.assertEqual((state["replacement_started_at"], state["replacement_ready_at"]), (1000, 1001))
        self.assertEqual(failures, [1001, 3000])
        self.assertIn("900s budget", self.journal()["last_error"])
        self.assertEqual(len(self.actions("prepare-node")), 1)

    def test_batch_pending_identity_waits_only_within_original_startup_budget(self):
        self.external_manifest()
        original = self.cluster.kubectl
        clock = [1000]
        verified_statuses = []
        waits = []

        def pending_batch_identity(args, **kwargs):
            result = original(args, **kwargs)
            if args[0] == "exec" and self.cluster.task["nodes"][args[1]]["phase"] == "verified":
                verified_statuses.append(args[1])
                if len(verified_statuses) >= 2:
                    result["artifacts"]["components"]["relay"]["actual_sha256"] = None
            return result

        def expire(_):
            waits.append(clock[0])
            if len(waits) > 1:
                raise KeyboardInterrupt
            clock[0] = 1900

        with patch.object(rollout, "kubectl", pending_batch_identity), \
                patch.object(rollout.time, "time", side_effect=lambda: clock[0]), \
                patch.object(rollout.time, "sleep", side_effect=expire):
            self.assertEqual(self.create(), 1)
        self.assertEqual(waits, [1000])
        self.assertEqual(self.journal()["nodes"]["adx-node-2"]["replacement_ready_at"], 1000)
        self.assertIn("900s budget", self.journal()["last_error"])
        self.assertEqual(len(self.actions("prepare-node")), 1)

    def test_image_only_startup_policy_remains_unchanged_on_resume(self):
        self.cluster.boot_polls = 1
        with patch.object(rollout.time, "time", side_effect=AssertionError("image-only must not read clock")), \
                patch.object(rollout.time, "sleep", side_effect=KeyboardInterrupt):
            self.assertEqual(self.create(), 130)
        plan = json.loads(self.path.read_text())
        state = plan["journal"]["nodes"]["adx-node-2"]
        self.assertNotIn("replacement_started_at", state)
        state.update(replacement_started_at=0, replacement_pod_uid="stale")
        rollout.save(self.path, plan)
        with patch.object(rollout.time, "time", side_effect=AssertionError("image-only must ignore old deadline")):
            self.assertEqual(self.resume(), 0)
        self.assertNotIn("replacement_ready_at", self.journal()["nodes"]["adx-node-2"])

    def test_process_transport_timeouts_redact_subprocess_arguments(self):
        spec = importlib.util.spec_from_file_location("timeout_rollout", SCRIPT)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        plan = {"context": "context", "namespace": "namespace", "container": "runtime",
                "adxctl_bin": "/opt/adx/bin/adxctl", "config_path": "/work/deployment.yaml",
                "binary_source": "url", "drain_timeout_secs": 1, "ready_timeout_secs": 1}
        secret_url = "https://example/binary?token=private-value"

        def timeout(command, **kwargs):
            raise module.subprocess.TimeoutExpired(command, kwargs["timeout"])

        for command, message in ((module.adxctl, "adxctl command timed out on adx-node-2"),
                                 (module.relayctl, "adxctl upgrade-relay timed out on adx-node-2")):
            with self.subTest(command=command.__name__), patch.object(module.subprocess, "run", timeout):
                with self.assertRaises(module.RolloutError) as error:
                    command(plan, "adx-node-2", "apply", "--binary-url", secret_url)
                self.assertEqual(str(error.exception), message)
                self.assertTrue(error.exception.__suppress_context__)

    def test_manifest_json_fallback_without_pyyaml(self):
        with patch.dict("sys.modules", {"yaml": None}):
            self.assertEqual(rollout.artifact_targets('{"components": {}}'), {})
            with self.assertRaisesRegex(rollout.RolloutError, "PyYAML"):
                rollout.artifact_targets("components: {}")

    def test_failed_or_fallback_status_stops_before_coordinator_registration(self):
        for status in ({"state": "failed"}, {"fallback_active": True}):
            with self.subTest(status=status):
                self.fresh_cluster()
                self.external_manifest()
                self.cluster.registration_polls = 100
                target_error = {"code": "ArtifactFetch", "message": "target download failed"}
                self.cluster.artifact_statuses = [dict(status, target_error=target_error)]
                self.assertEqual(self.create(), 1)
                state = self.journal()["nodes"]["adx-node-2"]
                self.assertEqual(state["target_error"], target_error)
                self.assertIn("components", state["artifacts"])
                self.assertEqual(self.cluster.registration_polls, 100)
                self.assertFalse(self.actions("verify-node"))
                self.assertEqual(len(self.actions("prepare-node")), 1)
                self.assertEqual(len([call for call in self.cluster.calls if call[0] == "delete_pod"]), 1)

    def test_starting_then_ready_checks_sha_before_verify_with_short_inspect_timeout(self):
        self.external_manifest()
        self.cluster.isolated_not_ready = True
        self.cluster.registration_polls = 1
        self.cluster.artifact_statuses = [
            {"state": "starting"}, {"components": {"adxlet": {"actual_sha256": "A" * 64},
                                                  "relay": {"actual_sha256": "C" * 64}}}]
        self.assertEqual(self.create(), 0)
        calls = self.cluster.calls
        statuses = [i for i, call in enumerate(calls) if call[0] == "kubectl" and call[1][0] == "exec"]
        verify_call = self.actions("verify-node")[0]
        first_verify = calls.index(verify_call)
        self.assertGreaterEqual(len([i for i in statuses if i < first_verify]), 3)
        self.assertIn(5, self.cluster.inspect_timeouts)
        self.assertTrue(self.journal()["nodes"]["adx-node-2"]["binding"].get("supervisor_instance"))
        self.assertFalse(any("supervisor_instance" in (call[2] or {})
                             for call in calls if call[0] == "POST"))
        self.assertEqual(self.journal()["phase"], "completed")

    def test_status_is_rechecked_before_retrying_a_slow_coordinator_read(self):
        self.external_manifest()
        target_error = {"message": "candidate exited while Coordinator unavailable"}
        self.cluster.artifact_statuses = [{"state": "ready"},
                                          {"state": "failed", "target_error": target_error}]
        original = self.cluster.http
        slow_reads = []

        def slow_inspect(origin, method, path, body=None, **kwargs):
            if path.endswith("/inspect") and kwargs.get("timeout") == 5:
                slow_reads.append(path)
                raise TimeoutError("Coordinator read timed out")
            return original(origin, method, path, body, **kwargs)

        with patch.object(rollout, "http", slow_inspect):
            self.assertEqual(self.create(), 1)
        self.assertEqual(len(slow_reads), 1)
        self.assertEqual(self.journal()["nodes"]["adx-node-2"]["target_error"], target_error)
        self.assertFalse(self.actions("verify-node"))

    def test_external_status_contract_and_target_sha_fail_closed(self):
        cases = [{"artifacts": None}, {"artifacts": {}}, {"pod_uid": "stale"}]
        required = {"state": "ready", "fallback_active": False, "external_declared": True, "components": {}}
        for missing in required:
            cases.append({"artifacts": {k: v for k, v in required.items() if k != missing}})
        changes = (
            {"external_declared": False}, {"external_declared": 1}, {"fallback_active": None},
            {"state": "unknown"}, {"components": {"adxlet": {"actual_sha256": "b" * 64}}},
            {"components": {"adxlet": {}}})
        cases += [{"artifacts": dict(required, **change)} for change in changes]
        for overrides in cases:
            with self.subTest(overrides=overrides):
                self.fresh_cluster()
                self.external_manifest()
                self.cluster.status_overrides = overrides
                self.cluster.registration_polls = 100
                self.assertEqual(self.create(), 1)
                self.assertEqual(self.cluster.registration_polls, 100)
                self.assertFalse(self.actions("verify-node"))

    def test_new_pod_startup_deadline_survives_resume_without_capping_migration(self):
        self.external_manifest()
        self.cluster.artifact_statuses = [{"state": "starting"}]
        with patch.object(rollout.time, "time", return_value=1000), \
                patch.object(rollout.time, "sleep", side_effect=KeyboardInterrupt):
            self.assertEqual(self.create(), 130)
        started = self.journal()["nodes"]["adx-node-2"]["replacement_started_at"]
        self.assertEqual(started, 1000)
        with patch.object(rollout.time, "time", return_value=1901):
            self.assertEqual(self.resume(), 1)
        self.assertEqual(self.journal()["nodes"]["adx-node-2"]["replacement_started_at"], started)
        self.assertIn("900", self.journal()["last_error"])
        self.assertFalse(self.actions("verify-node"))
        self.fresh_cluster()
        self.cluster.instances["adx-node-2"] = [row("running", "running")]
        self.cluster.busy = 3
        with patch.object(rollout.time, "time", side_effect=AssertionError("source wait must have no clock")), \
                patch.object(rollout.time, "sleep", side_effect=KeyboardInterrupt):
            self.assertEqual(self.create(), 130)
        self.assertNotIn("replacement_started_at", self.journal()["nodes"]["adx-node-2"])

    def test_startup_deadline_covers_container_boot_and_coordinator_read_timeouts(self):
        for phase in ("container", "inspect"):
            with self.subTest(phase=phase):
                self.check_startup_deadline(phase)

    def check_startup_deadline(self, phase):
        self.fresh_cluster()
        self.external_manifest()
        if phase == "container":
            self.cluster.boot_polls = 100
        original = self.cluster.http
        clock = [1000]
        timed_out = []

        def slow_inspect(origin, method, path, body=None, **kwargs):
            if path.endswith("/inspect") and kwargs.get("timeout") == 5:
                timed_out.append(path)
                raise TimeoutError("slow Coordinator")
            return original(origin, method, path, body, **kwargs)

        def expire(_):
            clock[0] = 1901

        with patch.object(rollout, "http", slow_inspect), \
                patch.object(rollout.time, "time", side_effect=lambda: clock[0]), \
                patch.object(rollout.time, "sleep", side_effect=expire):
            self.assertEqual(self.create(), 1)
        self.assertEqual(len(timed_out), 1 if phase == "inspect" else 0)
        self.assertFalse(self.actions("verify-node"))
        self.assertIn("900", self.journal()["last_error"])

    def test_disconnect_streams_option(self):
        for value in (None, 0, 30):
            with self.subTest(value=value):
                self.fresh_cluster()
                args = () if value is None else ("--disconnect-streams-after", str(value))
                self.assertEqual(self.create(*args), 0)
                plan = json.loads(self.path.read_text())
                self.assertEqual(plan.get("disconnect_streams_after_seconds"), value)
                body = plan["journal"]["operations"]["begin"]["body"]
                if value is None:
                    self.assertNotIn("disconnect_streams_after_seconds", body)
                else:
                    self.assertEqual(body["disconnect_streams_after_seconds"], value)
                    self.assertEqual(self.resume("apply-pod", "--disconnect-streams-after", "31"), 1)

        for value in (-1, 3601):
            self.assertEqual(self.create("--disconnect-streams-after", str(value)), 1)

    def test_isolated_replacement_verifies_before_admission_readiness_then_waits_ready(self):
        self.cluster.isolated_not_ready = True
        actual_wait = rollout.wait
        waits = []

        def bounded_wait(plan, path, name, environments):
            verified = any(call[0] == "POST" and call[1].endswith("/verify-node")
                           and call[2].get("node_id") == name for call in self.cluster.calls)
            self.assertTrue(verified, "isolated replacement must verify before waiting for admission readiness")
            waits.append(name)
            self.assertLessEqual(len(waits), 4, "readiness should converge after verification")
            return actual_wait(plan, path, name, environments)

        with patch.object(rollout, "wait", bounded_wait):
            self.assertEqual(self.create(), 0)
        self.assertEqual(self.journal()["phase"], "completed")
        self.assertEqual(len(waits), 4)
        self.assertTrue(all(value == 0 for value in self.cluster.readiness_after_verify.values()))

    def test_unready_replacement_still_rejects_new_session_uid_mismatch(self):
        self.cluster.isolated_not_ready = True
        self.cluster.replacement_error = "wrong-uid"
        with patch.object(rollout, "wait", side_effect=AssertionError("hard UID mismatch must not wait")):
            self.assertEqual(self.create(), 1)
        self.assertEqual(self.actions("verify-node"), [])

    def test_replacement_waits_for_known_original_session_then_verifies_fresh_session(self):
        self.cluster.isolated_not_ready = True
        self.cluster.registration_polls = 2
        actual_wait = rollout.wait
        waits = []

        def bounded_wait(plan, path, name, environments):
            waits.append(name)
            self.assertLessEqual(len(waits), 6)
            return actual_wait(plan, path, name, environments)

        with patch.object(rollout, "wait", bounded_wait):
            self.assertEqual(self.create(), 0)
        self.assertEqual(self.journal()["phase"], "completed")
        self.assertIsNone(self.journal()["waiting"])
        self.assertEqual(len(waits), 6)

    def actions(self, action):
        posts = (call for call in self.cluster.calls if call[0] == "POST")
        return [call for call in posts if call[1].endswith(f"/{action}")]

    def journal(self):
        return json.loads(self.path.read_text())["journal"]

    def fresh_cluster(self):
        self.path.unlink(missing_ok=True)
        self.cluster = Cluster()
        self.cluster.plan_path = self.path
        self.stack.enter_context(patch.object(rollout, "kubectl", self.cluster.kubectl))
        self.stack.enter_context(patch.object(rollout, "kdelete_pod", self.cluster.delete_pod))
        self.stack.enter_context(patch.object(rollout, "http", self.cluster.http))

    def resume(self, command="apply-pod", *args):
        return self.cli(command, "--plan", str(self.path), *args)

    def assert_no_patch(self):
        self.assertFalse(any(call[0] == "kubectl" and "patch" in call[1]
                             for call in self.cluster.calls))

    def abort_stages(self):
        return [call[2]["stage"] for call in self.actions("abort")]

    def test_delete_lost_reply_gone_replaced_or_terminating(self):
        for effect in ("absent", "lost-replace", "terminating"):
            with self.subTest(effect=effect):
                self.fresh_cluster()
                self.cluster.delete_effects = [effect]
                self.assertEqual(self.create(), 1)
                count = len([call for call in self.cluster.calls if call[0] == "delete_pod"])
                if effect == "lost-replace":
                    self.assertEqual(self.resume(), 0)
                else:
                    with patch.object(rollout.time, "sleep", side_effect=KeyboardInterrupt):
                        self.assertEqual(self.resume(), 130)
                    self.assertEqual(self.journal()["nodes"]["adx-node-2"]["phase"], "replacement")
                    self.assertEqual(len([call for call in self.cluster.calls
                                          if call[0] == "delete_pod"]), count)
                    self.cluster.pods["adx-node-2"] = self.cluster.pod("adx-node-2", new=True)
                    self.assertEqual(self.resume(), 0)
                self.assertEqual(len([call for call in self.cluster.calls
                                      if call[0] == "delete_pod" and call[1] == "adx-node-2"]), 1)
                self.assertFalse(self.actions("revoke-delete"))
                self.assert_no_patch()

    def test_delete_same_rv_replays_identical_preconditions(self):
        self.cluster.delete_effects = ["timeout"]
        self.assertEqual(self.create(), 1)
        intent = self.journal()["nodes"]["adx-node-2"]["pending_delete"]
        quiesces = len(self.actions("quiesce"))
        self.assertEqual(self.resume(), 0)
        deletes = [call for call in self.cluster.calls
                   if call[0] == "delete_pod" and call[1] == "adx-node-2"]
        self.assertEqual(len(deletes), 2)
        self.assertEqual(deletes[0], deletes[1])
        self.assertEqual(deletes[1][2:], (intent["pod_uid"], intent["pod_resource_version"]))
        self.assertEqual(len(self.actions("quiesce")) - quiesces, 4)  # replacement + next node
        self.assertFalse(self.actions("revoke-delete"))
        self.assert_no_patch()

    def test_delete_rv_changes_revoke_replay_and_fresh_authorizations(self):
        self.cluster.delete_effects = ["timeout"]
        self.assertEqual(self.create(), 1)
        self.cluster.pods["adx-node-2"]["metadata"]["resourceVersion"] = "8"
        self.cluster.lost.add("revoke-delete")
        self.assertEqual(self.resume(), 1)
        self.assertIsNone(self.cluster.task["nodes"]["adx-node-2"]["delete_resource_version"])
        self.assertIn("pending_delete", self.journal()["nodes"]["adx-node-2"])
        self.cluster.delete_effects = ["conflict", "replace"]
        self.assertEqual(self.resume(), 0)
        revokes = [call[2] for call in self.actions("revoke-delete")]
        self.assertEqual(len(revokes), 3)
        self.assertEqual(revokes[0], revokes[1])
        self.assertNotEqual(revokes[1]["operation_id"], revokes[2]["operation_id"])
        self.assertEqual([body["expected_delete_resource_version"] for body in revokes], ["7", "7", "8"])
        self.assertEqual([body["pod_resource_version"] for body in revokes], ["8", "8", "9"])
        intents = [call[2] for call in self.actions("quiesce")
                   if call[2].get("delete_intent") and call[2]["node_id"] == "adx-node-2"]
        self.assertEqual([body["pod_resource_version"] for body in intents], ["7", "8", "9"])
        self.assertEqual(len({body["permit_id"] for body in intents}), 3)
        self.assertEqual(len({body["operation_id"] for body in intents}), 3)
        self.assertEqual(self.journal()["nodes"]["adx-node-2"]["delete_attempt"], 2)
        self.assert_no_patch()

    def test_delete_uncertainty_remains_durable_on_repeated_failures(self):
        self.cluster.delete_effects = ["timeout", "5xx"]
        self.assertEqual(self.create(), 1)
        before = self.journal()["nodes"]["adx-node-2"]["pending_delete"]
        self.assertEqual(self.resume(), 1)
        self.assertEqual(self.journal()["nodes"]["adx-node-2"]["pending_delete"], before)
        self.assertFalse(self.actions("revoke-delete"))
        self.assertEqual(self.resume(), 0)

    def test_abort_planned_without_begin_is_local(self):
        self.assertEqual(self.create("--dry-run"), 0)
        self.path.write_text(self.output.getvalue())
        count = len(self.cluster.calls)
        self.assertEqual(self.resume("abort-pod"), 0)
        self.assertEqual(self.journal()["phase"], "aborted")
        self.assertEqual(len(self.cluster.calls), count)
        self.assertEqual(self.resume(), 1)

    def test_abort_planned_lost_begin_reconciles_task_existence(self):
        for exists in (True, False):
            with self.subTest(exists=exists):
                self.fresh_cluster()
                self.cluster.lost.add("begin")
                self.assertEqual(self.create(), 1)
                self.assertEqual(self.journal()["phase"], "planned")
                if not exists:
                    self.cluster.task = None
                before = len(self.cluster.calls)
                self.assertEqual(self.resume("abort-pod"), 0)
                self.assertEqual(self.journal()["phase"], "aborted")
                self.assertTrue(any(call[0] == "GET" and "/tasks/" in call[1]
                                    for call in self.cluster.calls[before:]))
                self.assertEqual(self.abort_stages().count("freeze"), int(exists))
                self.assertEqual(self.abort_stages().count("finalize"), int(exists))

    def test_abort_running_settles_original_migration_and_restores_other_nodes(self):
        self.cluster.pods["adx-node-30"] = self.cluster.pod("adx-node-30")
        self.cluster.instances["adx-node-30"] = []
        self.assertEqual(self.create("--confirm"), 0)
        self.cluster.instances["adx-node-10"] = [row("running", "running")]
        self.cluster.lost.add("migrate-pending")
        self.assertEqual(self.resume("apply-pod", "--proceed"), 1)
        original = self.cluster.migrations[-1]
        self.assertEqual(self.resume("abort-pod"), 0)
        rollback = self.cluster.migrations[-1]
        self.assertEqual(rollback["operation_id"], original["operation_id"])
        self.assertTrue(rollback["rollback"])
        self.assertEqual(self.journal()["in_flight"], {})
        self.assertEqual(self.journal()["nodes"]["adx-node-2"]["outcome"], "already_upgraded")
        for name in ("adx-node-10", "adx-node-30"):
            self.assertEqual(self.journal()["nodes"][name]["outcome"], "restored_original")
        self.assertEqual(self.abort_stages(), ["freeze", "restore-original", "restore-original", "finalize"])
        count = len(self.cluster.calls)
        self.assertEqual(self.resume(), 1)
        self.assertEqual(self.resume("abort-pod"), 0)
        self.assertEqual(len(self.cluster.calls), count)
        self.assertIn("IaC", self.output.getvalue())
        self.assert_no_patch()

    def test_abort_paused_and_lost_stage_replies_replay(self):
        for lost_stage in (None, "freeze", "restore-original", "finalize"):
            with self.subTest(lost_stage=lost_stage):
                self.fresh_cluster()
                self.assertEqual(self.create("--confirm"), 0)
                if lost_stage:
                    self.cluster.lost.add(lost_stage)
                    self.assertEqual(self.resume("abort-pod"), 1)
                    self.assertEqual(self.journal()["phase"], "aborting")
                    count = len(self.cluster.calls)
                    self.assertEqual(self.resume(), 1)
                    self.assertEqual(len(self.cluster.calls), count)
                self.assertEqual(self.resume("abort-pod"), 0)
                self.assertEqual(self.journal()["phase"], "aborted")
                if lost_stage:
                    calls = [call[2] for call in self.actions("abort") if call[2]["stage"] == lost_stage]
                    self.assertEqual(len(calls), 2)
                    self.assertEqual(calls[0], calls[1])

    def test_abort_ignores_iac_template_rollback(self):
        self.assertEqual(self.create("--confirm"), 0)
        self.cluster.sts["status"]["updateRevision"] = "old"
        self.cluster.sts["spec"]["template"]["spec"]["containers"][0]["image"] = OLD
        before = len(self.cluster.calls)
        self.assertEqual(self.resume("abort-pod"), 0)
        self.assertFalse(any(call[0] == "kubectl" and call[1][:2] == ["get", "statefulset"]
                             for call in self.cluster.calls[before:]))

    def test_abort_blocks_uncertain_delete_and_replacement_but_restores_peers(self):
        for replacement in (False, True):
            with self.subTest(replacement=replacement):
                self.fresh_cluster()
                if replacement:
                    self.cluster.replacement_error = "old-image"
                else:
                    self.cluster.delete_effects = ["timeout"]
                self.assertEqual(self.create(), 1)
                before = len(self.cluster.calls)
                self.assertEqual(self.resume("abort-pod"), 1)
                journal = self.journal()
                self.assertEqual(journal["phase"], "aborting")
                node = journal["nodes"]["adx-node-2"]
                self.assertEqual(node["outcome"], "blocked")
                self.assertIn("delete_pending_or_replacement", node["reason"])
                self.assertIn("observed_pod", node)
                self.assertEqual(journal["nodes"]["adx-node-10"]["outcome"], "restored_original")
                self.assertFalse(self.actions("revoke-delete"))
                self.assertNotIn("finalize", self.abort_stages())
                self.assertFalse(any(call[0] == "delete_pod" for call in self.cluster.calls[before:]))
                self.assertEqual(self.cluster.task["nodes"]["adx-node-2"]["phase"], "quiescing")
                self.assert_no_patch()

    def test_abort_session_conflict_is_blocked_and_peers_restore(self):
        self.cluster.instances["adx-node-2"] = [row("running", "running")]
        self.cluster.capacity = True
        with patch.object(rollout.time, "sleep", side_effect=KeyboardInterrupt):
            self.assertEqual(self.create(), 130)
        self.cluster.capacity = False
        self.cluster.sessions["adx-node-2"] = "restarted-session"
        self.assertEqual(self.resume("abort-pod"), 1)
        self.assertEqual(self.journal()["nodes"]["adx-node-2"]["outcome"], "blocked")
        self.assertEqual(self.journal()["nodes"]["adx-node-10"]["outcome"], "restored_original")
        self.assertNotIn("finalize", self.abort_stages())

    def test_abort_completed_is_local(self):
        self.assertEqual(self.create(), 0)
        count = len(self.cluster.calls)
        self.assertEqual(self.resume("abort-pod"), 0)
        self.assertEqual(self.journal()["phase"], "completed")
        self.assertEqual(len(self.cluster.calls), count)

    def test_delete_conflict_rechecks_absence_uid_termination_and_unchanged_rv(self):
        for effect in ("conflict-absent", "conflict-new", "conflict-terminating", "conflict-stale", "404"):
            with self.subTest(effect=effect):
                self.fresh_cluster()
                self.cluster.delete_effects = ["timeout"]
                self.assertEqual(self.create(), 1)
                self.cluster.delete_effects = [effect]
                if effect in ("conflict-absent", "conflict-terminating", "404"):
                    with patch.object(rollout.time, "sleep", side_effect=KeyboardInterrupt):
                        self.assertEqual(self.resume(), 130)
                    self.assertEqual(self.journal()["nodes"]["adx-node-2"]["phase"], "replacement")
                else:
                    self.assertEqual(self.resume(), int(effect == "conflict-stale"))
                self.assertFalse(self.actions("revoke-delete"))
                deletes = [call for call in self.cluster.calls
                           if call[0] == "delete_pod" and call[1] == "adx-node-2"]
                self.assertEqual(len(deletes), 2)
                self.assertEqual(deletes[0], deletes[1])
                self.assert_no_patch()

    def test_abort_unattempted_delete_restores_only_without_server_intent(self):
        for delivered in (False, True):
            with self.subTest(delivered=delivered):
                self.fresh_cluster()
                self.cluster.lost.add("delete-intent" if delivered else "before-delete-intent")
                self.assertEqual(self.create(), 1)
                self.assertFalse(self.journal()["nodes"]["adx-node-2"]["pending_delete"]["attempted"])
                self.assertEqual(self.resume("abort-pod"), int(delivered))
                outcome = self.journal()["nodes"]["adx-node-2"]["outcome"]
                self.assertEqual(outcome, "blocked" if delivered else "restored_original")
                self.assertFalse(any(call[0] == "delete_pod" for call in self.cluster.calls))
                self.assert_no_patch()

    def test_abort_polls_original_migration_until_server_settles(self):
        self.cluster.instances["adx-node-2"] = [row("running", "running")]
        self.cluster.lost.add("migrate-pending")
        self.assertEqual(self.create(), 1)
        self.cluster.rollback_polls = 1
        self.cluster.sts["status"]["updateRevision"] = "iac-rollback"
        self.assertEqual(self.resume("abort-pod"), 0)
        rollback = [body for body in self.cluster.migrations if body.get("rollback")]
        self.assertEqual(len(rollback), 2)
        self.assertEqual(rollback[0], rollback[1])

    def test_abort_unsettled_migration_blocks_source_but_restores_peer_then_retries(self):
        self.cluster.instances["adx-node-2"] = [row("running", "running")]
        self.cluster.lost.add("migrate-pending")
        self.assertEqual(self.create(), 1)
        self.cluster.capacity = True
        self.assertEqual(self.resume("abort-pod"), 1)
        self.assertTrue(self.journal()["abort_errors"])
        self.assertEqual(self.journal()["nodes"]["adx-node-2"]["outcome"], "blocked")
        self.assertEqual(self.journal()["nodes"]["adx-node-10"]["outcome"], "restored_original")
        self.assertNotIn("finalize", self.abort_stages())
        self.cluster.capacity = False
        self.assertEqual(self.resume("abort-pod"), 0)
        self.assertEqual(self.journal()["abort_errors"], {})

    def test_abort_freeze_settles_prepared_and_deferring_without_migrate_replay(self):
        self.cluster.instances["adx-node-2"] = [row("running", "running")]
        self.cluster.lost.add("migrate-pending")
        self.assertEqual(self.create(), 1)
        operation = self.cluster.migrations[-1]["operation_id"]
        self.cluster.task["operations"][operation]["phase"] = "Prepared"
        self.cluster.task["operations"]["deferring"] = {
            "phase": "Deferring", "source_node_id": "adx-node-2", "target_node_id": "peer"}
        count = len(self.cluster.migrations)
        self.assertEqual(self.resume("abort-pod"), 0)
        self.assertEqual(len(self.cluster.migrations), count)
        self.assertEqual(self.cluster.task["operations"][operation]["phase"], "Cancelled")
        self.assertEqual(self.cluster.task["operations"]["deferring"]["phase"], "Deferred")
        self.assertFalse(self.journal()["in_flight"])

    def test_abort_removes_local_in_flight_not_admitted_before_freeze(self):
        self.cluster.instances["adx-node-2"] = [row("running", "running")]
        self.cluster.capacity = True
        with patch.object(rollout.time, "sleep", side_effect=KeyboardInterrupt):
            self.assertEqual(self.create(), 130)
        self.assertTrue(self.journal()["in_flight"])
        self.assertEqual(self.resume("abort-pod"), 0)
        self.assertFalse(self.journal()["in_flight"])
        self.assertFalse(any(body.get("rollback") for body in self.cluster.migrations))

    def test_abort_rechecks_session_after_cached_restore(self):
        self.cluster.instances["adx-node-2"] = [row("running", "running")]
        self.cluster.lost.add("migrate-pending")
        self.assertEqual(self.create(), 1)
        self.cluster.capacity = True
        self.assertEqual(self.resume("abort-pod"), 1)
        self.assertEqual(self.journal()["nodes"]["adx-node-10"]["outcome"], "restored_original")
        self.cluster.sessions["adx-node-10"] = "restarted-session"
        self.cluster.capacity = False
        self.assertEqual(self.resume("abort-pod"), 1)
        self.assertEqual(self.journal()["nodes"]["adx-node-10"]["outcome"], "blocked")
        self.assertNotIn("finalize", self.abort_stages())

    def test_default_plan_and_automatic_batches(self):
        self.cluster.instances["adx-node-2"] = [row("paused", "paused"), row("running", "running")]
        self.cluster.boot_polls = 2
        self.assertEqual(self.create(), 0)
        plan = json.loads(self.path.read_text())
        self.assertEqual(plan["batches"], [["adx-node-2"], ["adx-node-10"]])
        self.assertEqual(plan["context"], "frozen-context")
        self.assertEqual(plan["namespace"], "frozen-namespace")
        self.assertEqual(self.journal()["phase"], "completed")
        self.assertEqual(len(self.actions("complete")), 1)
        self.assertEqual(len(self.actions("quiesce")), 6)
        self.assertEqual([m["environment_id"] for m in self.cluster.migrations], ["paused", "running"])
        self.assertFalse(any(call[0] == "kubectl" and call[1][0] in ("patch", "exec", "apply")
                             for call in self.cluster.calls))

    def test_confirmation_dry_run_and_frozen_resume(self):
        self.assertEqual(self.create("--confirm", "--dry-run"), 0)
        self.assertFalse(self.path.exists())
        self.assertFalse(any(call[0] == "POST" for call in self.cluster.calls))
        plan = json.loads(self.output.getvalue())
        plan["batches"] = [["adx-node-10"], ["adx-node-2"]]
        self.path.write_text(json.dumps(plan))
        self.assertEqual(self.cli("apply-pod", "--plan", str(self.path)), 0)
        self.assertEqual(self.journal()["phase"], "awaiting_confirmation")
        calls = len(self.cluster.calls)
        with patch.dict(os.environ, {"ADX_COORDINATOR": "http://wrong"}):
            self.assertEqual(self.cli("status", "--plan", str(self.path)), 0)
            self.assertEqual(self.cli("apply-pod", "--plan", str(self.path),
                                      "--context", "wrong", "--namespace", "wrong"), 0)
        self.assertFalse(any(call[0] == "POST" for call in self.cluster.calls[calls:]))
        self.assertEqual(len(self.actions("prepare-node")), 1)
        self.assertEqual(self.cli("apply-pod", "--plan", str(self.path), "--proceed"), 0)
        self.assertEqual(self.journal()["confirmed_batches"], [1])
        self.assertEqual(self.journal()["phase"], "completed")

    def test_policy_and_version_failures_stop_batch(self):
        for failure in ("strategy", "digest", "drift", "old-image", "missing-status", "unknown"):
            with self.subTest(failure=failure):
                self.path.unlink(missing_ok=True)
                self.cluster = Cluster()
                self.cluster.plan_path = self.path
                if failure == "strategy":
                    self.cluster.sts["spec"]["updateStrategy"]["type"] = "RollingUpdate"
                elif failure == "digest":
                    self.cluster.sts["spec"]["template"]["spec"]["containers"][0]["image"] = "runtime:latest"
                elif failure == "drift":
                    self.cluster.drift = True
                else:
                    self.cluster.replacement_error = failure
                with patch.object(rollout, "kubectl", self.cluster.kubectl), \
                        patch.object(rollout, "kdelete_pod", self.cluster.delete_pod), \
                        patch.object(rollout, "http", self.cluster.http):
                    self.assertEqual(self.create(), 1)
                self.assertLessEqual(len(self.actions("prepare-node")), 1)
                self.assertFalse(self.actions("complete"))

    def test_busy_paused_first_and_revision_pagination(self):
        self.cluster.instances["adx-node-2"] = [row("running", "running"), row("paused", "paused")]
        self.cluster.busy = 2
        self.cluster.busy_timeout = 1
        self.assertEqual(self.create(), 0)
        migrations = self.cluster.migrations
        self.assertEqual(migrations[0]["environment_id"], "paused")
        self.assertIn("paused-late", [m["environment_id"] for m in migrations])
        running = [m for m in migrations if m["environment_id"] == "running"]
        self.assertEqual(running[0]["operation_id"], running[1]["operation_id"])
        self.assertEqual(len({m["operation_id"] for m in running}), 3)
        self.assertTrue(all(m["defer_on_capacity"] for m in running))
        self.assertIn("running", self.output.getvalue())
        # A changed catalog revision must discard the partial first scan.
        responses = [
            {"epoch": 1, "revision": 1, "count": 1001, "instanceInfos": [row("stale", "paused")]},
            {"epoch": 1, "revision": 2, "count": 1001, "instanceInfos": [row("stale2", "paused")]},
            {"epoch": 1, "revision": 2, "count": 1, "instanceInfos": [row("fresh", "paused")]},
        ]
        with patch.object(rollout, "http", side_effect=responses) as request:
            found = rollout.instances({"coordinator": "http://coordinator"}, "adx-node-2")
        self.assertEqual([item["instanceID"] for item in found], ["fresh"])
        self.assertIn("page=2", request.call_args_list[1].args[2])
        self.assertIn("page=1", request.call_args_list[2].args[2])

    def test_capacity_retains_source_and_waits(self):
        self.cluster.instances["adx-node-2"] = [row("running", "running")]
        self.cluster.capacity = True
        with patch.object(rollout.time, "sleep", side_effect=KeyboardInterrupt):
            self.assertEqual(self.create(), 130)
        self.assertFalse(any(call[0] == "delete_pod" for call in self.cluster.calls))
        self.assertEqual(len(self.journal()["in_flight"]), 1)
        self.assertEqual(len(self.actions("prepare-node")), 1)

    def test_resume_operation_and_uncertain_delete_are_safe(self):
        self.cluster.instances["adx-node-2"] = [row("running", "running")]
        self.cluster.lost_migrate = True
        self.assertEqual(self.create(), 1)
        operation = self.cluster.migrations[0]["operation_id"]
        self.assertEqual(self.cli("apply-pod", "--plan", str(self.path)), 0)
        self.assertEqual(self.cluster.migrations[1]["operation_id"], operation)
        self.assertTrue(any(call[0] == "GET" and "/tasks/" in call[1] for call in self.cluster.calls))
        for error in ("lost DELETE reply", "resourceVersion conflict"):
            with self.subTest(error=error):
                self.path.unlink()
                self.cluster = Cluster()
                self.cluster.plan_path = self.path
                self.cluster.delete_error = error
                with patch.object(rollout, "kubectl", self.cluster.kubectl), \
                        patch.object(rollout, "kdelete_pod", self.cluster.delete_pod), \
                        patch.object(rollout, "http", self.cluster.http):
                    self.assertEqual(self.create(), 1)
                    before = len(self.cluster.calls)
                    self.assertEqual(self.cli("apply-pod", "--plan", str(self.path)), 1)
                self.assertTrue(self.journal()["nodes"]["adx-node-2"]["pending_delete"])
                self.assertFalse(any(call[0] == "POST" for call in self.cluster.calls[before:]))
                self.assertEqual(len(self.actions("prepare-node")), 1)

    def test_identities_ordinals_and_executor_lock(self):
        for stage, error in (("source", "missing-uid"), ("source", "wrong-uid"),
                             ("new", "missing-uid"), ("new", "wrong-uid"),
                             ("new", "wrong-owner"), ("source", "ordinal"),
                             ("source", "owner")):
            with self.subTest(stage=stage, error=error):
                self.path.unlink(missing_ok=True)
                self.cluster = Cluster()
                self.cluster.plan_path = self.path
                if error == "ordinal":
                    self.cluster.pods["adx-node-02"] = self.cluster.pod("adx-node-02")
                elif error == "owner":
                    self.cluster.pods["adx-node-2"]["metadata"]["ownerReferences"][0]["uid"] = "other"
                elif stage == "source":
                    self.cluster.source_error = error
                else:
                    self.cluster.replacement_error = error
                with patch.object(rollout, "kubectl", self.cluster.kubectl), \
                        patch.object(rollout, "kdelete_pod", self.cluster.delete_pod), \
                        patch.object(rollout, "http", self.cluster.http):
                    self.assertEqual(self.create(), 1)
                self.assertLessEqual(len(self.actions("prepare-node")), 1)
        self.path.unlink(missing_ok=True)
        self.cluster = Cluster()
        self.cluster.plan_path = self.path
        with patch.object(rollout, "kubectl", self.cluster.kubectl), \
                patch.object(rollout, "kdelete_pod", self.cluster.delete_pod), \
                patch.object(rollout, "http", self.cluster.http):
            self.assertEqual(self.create("--confirm"), 0)
            with rollout.plan_lock(self.path):
                self.assertEqual(self.cli("apply-pod", "--plan", str(self.path), "--proceed"), 1)

    def test_kdelete_pod_sends_preconditions_via_proxy(self):
        class FakeProxy:
            def __init__(self):
                self.stdout = io.StringIO("Starting to serve on 127.0.0.1:43210\n")
                self.stderr = io.StringIO("")
                self.terminated = False

            def terminate(self):
                self.terminated = True

            @staticmethod
            def wait(timeout=None):
                return 0

        proxy = FakeProxy()
        sent = []

        def fake_http(origin, method, path, body=None):
            sent.append((origin, method, path, body))
            return {"status": "Success"}

        plan = {"context": "ctx-a", "namespace": "ns-a"}
        with patch.object(rollout.subprocess, "Popen", return_value=proxy) as popen, \
                patch.object(rollout, "http", side_effect=fake_http):
            self.real_kdelete_pod(plan, "adx-node-2", "uid-1", "rv-7")
        self.assertEqual(popen.call_args.args[0],
                         ["kubectl", "--context", "ctx-a", "proxy", "--address=127.0.0.1", "--port=0"])
        self.assertTrue(proxy.terminated)
        self.assertEqual(sent, [(
            "http://127.0.0.1:43210", "DELETE", "/api/v1/namespaces/ns-a/pods/adx-node-2",
            {"apiVersion": "v1", "kind": "DeleteOptions",
             "preconditions": {"uid": "uid-1", "resourceVersion": "rv-7"}},
        )])

    def test_paused_lost_reply_and_replacement_lost_replies_recover(self):
        # B1 + B2 + B3: atomic in_flight+body save, Paused lost reply rescan (no duplicate op),
        # and lost replies on second quiesce & verify-node when inspect phase is Quiescing/verified.
        self.cluster.instances["adx-node-2"] = [row("paused", "paused")]
        self.cluster.lost_migrate = True
        self.cluster.lost_replacement_quiesce = True
        self.cluster.lost_verify = True
        original_save = rollout.save

        def verify_atomic_in_flight(path, plan):
            for op_id in plan["journal"]["in_flight"].values():
                self.assertIn("migrate:" + op_id, plan["journal"]["operations"])
                self.assertIn("body", plan["journal"]["operations"]["migrate:" + op_id])
            original_save(path, plan)

        with patch.object(rollout, "save", side_effect=verify_atomic_in_flight):
            # 1) Fails on lost Paused migrate reply -> resume replays same op_id, does not re-dispatch.
            self.assertEqual(self.create(), 1)
            self.assertEqual(self.cli("apply-pod", "--plan", str(self.path)), 1)  # lost 2nd quiesce
            self.assertEqual(self.cli("apply-pod", "--plan", str(self.path)), 1)  # lost verify-node
            self.assertEqual(self.cli("apply-pod", "--plan", str(self.path)), 0)  # completes cleanly
        self.assertEqual(self.journal()["phase"], "completed")
        paused_ops = [m["operation_id"] for m in self.cluster.migrations if m["environment_id"] == "paused"]
        self.assertEqual(len(set(paused_ops)), 1)
        self.assertEqual(len(self.actions("complete")), 1)


if __name__ == "__main__":
    unittest.main()
