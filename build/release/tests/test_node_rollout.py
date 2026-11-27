"""Black-box rollout contracts with one shared Kubernetes/HTTP fixture."""
import contextlib
import copy
import importlib.util
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit


SCRIPT = Path(__file__).resolve().parents[1] / "node_rollout.py"
IMAGE = "registry/runtime@sha256:" + "a" * 64
OLD = "registry/runtime@sha256:" + "b" * 64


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
            "status": {"phase": "Running", "containerStatuses": [{"name": "runtime",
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
        if args[:2] == ["get", "pod"]:
            pod = copy.deepcopy(self.pods[args[2]])
            if pod["metadata"]["uid"].endswith("-new") and self.boot_polls > 0:
                self.boot_polls -= 1
                pod["status"] = {"phase": "Pending", "containerStatuses": [{
                    "name": "runtime", "ready": False,
                    "state": {"waiting": {"reason": "ContainerCreating"}}, "imageID": ""}]}
            return pod
        raise AssertionError((args, kwargs))

    def delete_pod(self, plan, name, pod_uid, resource_version):
        self.calls.append(("delete_pod", name, pod_uid, resource_version))
        intent = json.loads(self.plan_path.read_text())["journal"]["nodes"][name]["pending_delete"]
        assert pod_uid == intent["pod_uid"]
        assert resource_version == intent["pod_resource_version"]
        assert intent["permit_id"] == "permit-old"
        assert intent["attempted"]
        if self.delete_error:
            raise RuntimeError(self.delete_error)
        self.pods[name] = self.pod(name, new=True)
        if self.replacement_error == "old-image":
            self.pods[name]["status"]["containerStatuses"][0]["imageID"] = OLD
        if self.replacement_error == "missing-status":
            self.pods[name]["status"].pop("containerStatuses")
        if self.replacement_error == "wrong-owner":
            self.pods[name]["metadata"]["ownerReferences"][0]["uid"] = "intruder"
        return {}

    def http(self, origin, method, path, body=None):
        self.calls.append((method, path, copy.deepcopy(body), origin))
        if path.endswith("/capabilities"):
            return {"version": 2, "node_protocol_version": 3, "migrate_deferral": True}
        if path.endswith("/inspect"):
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
                    "node_session_id": name + ("-session-new" if new else "-session-old"),
                    "phase": phase,
                    "task_id": self.task["task_id"] if self.task else "", "epoch": 1,
                    "guarded_resume": True}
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
            return copy.deepcopy(self.task)
        assert body["operation_id"]
        if path.endswith("/tasks"):
            self.task = {"task_id": body["task_id"], "epoch": body["epoch"],
                         "nodes": {node["node_id"]: dict(node, phase="pending") for node in body["nodes"]},
                         "operations": {}, "phase": "Active"}
            return copy.deepcopy(self.task)
        assert body["task_id"] == self.task["task_id"]
        action = path.split("/")[-1]
        name = body.get("node_id")
        if action == "prepare-node":
            if self.drift:
                self.sts["status"]["updateRevision"] = "external-drift"
            self.task["nodes"][name]["phase"] = "evacuating"
        elif action == "migrate":
            self.migrations.append(copy.deepcopy(body))
            if self.capacity:
                raise rollout.RemoteError(429, "ResourceExhausted", "no target")
            op_id = body["operation_id"]
            if op_id in self.completed_ops:
                return copy.deepcopy(self.completed_ops[op_id])
            if not any(row["instanceID"] == body["environment_id"] for row in self.instances[name]):
                raise rollout.RemoteError(409, "Aborted", "source ownership mismatch")
            if self.busy_timeout and body["environment_id"] == "running":
                self.busy_timeout -= 1
                self.instances[name].append(row("paused-late", "paused"))
                raise rollout.RemoteError(504, "DeadlineExceeded", "source remained busy")
            if self.busy and body["environment_id"] == "running":
                self.busy -= 1
                return {"outcome": "deferred", "completed": False}
            self.instances[name] = [row for row in self.instances[name]
                                    if row["instanceID"] != body["environment_id"]]
            receipt = {"outcome": "completed", "completed": True}
            self.completed_ops[op_id] = receipt
            if self.lost_migrate:
                self.lost_migrate = False
                raise OSError("lost migrate reply")
            return copy.deepcopy(receipt)
        elif action == "quiesce":
            new = body["pod_uid"].endswith("-new")
            if new:
                assert body["node_session_id"].endswith("-session-new")
                self.task["nodes"][name]["pod_uid"] = body["pod_uid"]
                self.task["nodes"][name]["node_session_id"] = body["node_session_id"]
                self.task["nodes"][name]["phase"] = "quiescing"
                if self.lost_replacement_quiesce:
                    self.lost_replacement_quiesce = False
                    raise OSError("lost replacement quiesce reply")
            permit = "permit-new" if new else "permit-old"
            if body.get("delete_intent"):
                intent = json.loads(self.plan_path.read_text())["journal"]["nodes"][name]["pending_delete"]
                assert intent["pod_resource_version"] == body["pod_resource_version"]
            return {"strict_empty": True, "unknown": False, "permit_id": permit}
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


class RolloutTests(unittest.TestCase):
    def setUp(self):
        self.assertTrue(SCRIPT.exists(), "node_rollout implementation is missing")
        global rollout
        spec = importlib.util.spec_from_file_location("node_rollout", SCRIPT)
        rollout = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(rollout)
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

    def actions(self, action):
        return [call for call in self.cluster.calls if call[0] == "POST"
                and call[1].endswith("/" + action)]

    def journal(self):
        return json.loads(self.path.read_text())["journal"]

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

            def wait(self, timeout=None):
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
