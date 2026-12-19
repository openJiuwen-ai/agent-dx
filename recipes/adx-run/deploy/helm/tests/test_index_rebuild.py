import json
import unittest

from test_charts import _render_run


class IndexRebuildTests(unittest.TestCase):
    def test_rebuild_job_is_explicit_and_uses_target_config(self):
        self.assertFalse(any(obj["kind"] == "Job" for obj in _render_run()))
        objects = _render_run([
            "deployment_component=index-rebuild",
            "images.activator=example.invalid/activator:v2",
            "run.namespace=target",
            "run.redis_host=aliases:6379",
            "run.redis_db=3",
        ])
        self.assertCountEqual([obj["kind"] for obj in objects], ["ConfigMap", "Job"])
        by_kind = {obj["kind"]: obj for obj in objects}
        settings = json.loads(by_kind["ConfigMap"]["data"]["activator.json"])
        self.assertEqual(settings["namespace"], "target")
        self.assertEqual(settings["redis_url"], "redis://aliases:6379/3")
        job = by_kind["Job"]["spec"]
        self.assertEqual(job["backoffLimit"], 0)
        pod = job["template"]["spec"]
        self.assertEqual(pod["restartPolicy"], "Never")
        container = pod["containers"][0]
        self.assertEqual(container["image"], "example.invalid/activator:v2")
        self.assertEqual(container["args"], ["index", "rebuild"])

    def test_rebuild_resources_satisfy_quota_and_can_be_tuned_independently(self):
        def resources(*extra):
            objects = _render_run(["deployment_component=index-rebuild", *extra])
            job = next(obj for obj in objects if obj["kind"] == "Job")
            return job["spec"]["template"]["spec"]["containers"][0]["resources"]

        defaults = resources()
        for field in ("requests", "limits"):
            for resource in ("cpu", "memory"):
                self.assertTrue(defaults[field][resource])
        tuned = resources("components.index-rebuild.resources.limits.memory=2Gi")
        self.assertEqual(tuned["limits"]["memory"], "2Gi")
        self.assertEqual(tuned["requests"], defaults["requests"])

    def test_rebuild_matches_activator_node_scheduling(self):
        for nodes in ([], ["worker-1"], ["worker-1", "worker-2"]):
            flags = [f"kubernetes_scheduling.node_names[{i}]={node}" for i, node in enumerate(nodes)]
            pods = []
            for component, kind in (("activator", "Deployment"), ("index-rebuild", "Job")):
                objects = _render_run([f"deployment_component={component}", *flags])
                workload = next(obj for obj in objects if obj["kind"] == kind)
                pods.append(workload["spec"]["template"]["spec"])
            self.assertEqual(pods[0].get("affinity"), pods[1].get("affinity"))
            self.assertEqual(bool(pods[1].get("affinity")), bool(nodes))
