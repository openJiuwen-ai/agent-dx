import json
import posixpath
import shutil
import subprocess
import unittest
from pathlib import Path

import yaml


ROOT = Path(__file__).resolve().parents[5]
CORE_CHART = ROOT / "deploy/helm"
RUN_CHART = ROOT / "recipes/adx-run/deploy/helm"
PAYLOAD_PATH = posixpath.join("/opt/adx/runtime", ("0" * 64) + ".erofs")


def _helm(args):
    helm = shutil.which("helm")
    if helm is None:
        raise FileNotFoundError("helm is required")
    return subprocess.run(
        [str(Path(helm).absolute()), *args],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )


def _render_core(mode="standalone"):
    result = _helm([
        "template",
        "adx",
        str(CORE_CHART),
        "--set",
        "images.control=example.invalid/adx-control:v1",
        "--set",
        "images.node=example.invalid/adx-node:v1",
        "--set",
        f"runtime_payload_path={PAYLOAD_PATH}",
        "--set",
        "sfs.server=nfs.example.internal",
        "--set",
        f"ingress.mode={mode}",
    ])
    if result.returncode != 0:
        raise AssertionError(result.stderr or result.stdout)
    return [doc for doc in yaml.safe_load_all(result.stdout) if doc]


def _render_run(extra=None):
    args = [
        "template",
        "adx-run",
        str(RUN_CHART),
        "--set",
        "images.run=example.invalid/adx-run:v1",
    ]
    for item in extra or []:
        args.extend(["--set", item])
    result = _helm(args)
    if result.returncode != 0:
        raise AssertionError(result.stderr or result.stdout)
    return [doc for doc in yaml.safe_load_all(result.stdout) if doc]


def _by_kind_name(docs):
    return {(doc["kind"], doc["metadata"]["name"]): doc for doc in docs}


class AdxRunHelmChartTests(unittest.TestCase):
    def test_run_ingress_mounts_configured_certificate_keys(self):
        objects = _render_run(extra=[
            "secrets.ingress_cert_key=run-ingress.pem",
            "secrets.ingress_private_key=run-ingress.key",
        ])
        ingress = _by_kind_name(objects)[("Deployment", "run-ingress")]
        volumes = ingress["spec"]["template"]["spec"]["volumes"]
        credentials = next(volume for volume in volumes if volume["name"] == "credentials")
        self.assertIn(
            {"key": "run-ingress.pem", "path": "ingress.pem"}, credentials["secret"]["items"]
        )
        self.assertIn(
            {"key": "run-ingress.key", "path": "ingress.key"}, credentials["secret"]["items"]
        )

    def test_pool_configuration_and_operator_secret_render_separately(self):
        run_id = "a" * 40
        docs = _render_run([
            "run.service_pool_redis_run_id=" + run_id,
            "run.service_pool_redis_replid=" + "b" * 40,
            "run.service_pool_metrics.origin=https://monitor.example",
            "run.service_pool_metrics.token_env=PROMETHEUS_BEARER",
            "run.pool_operator_token_env=POOL_OPERATOR",
        ])
        configs = [doc["data"] for doc in docs if doc["kind"] == "ConfigMap"]
        activator = json.loads(next(cfg["activator.json"] for cfg in configs if "activator.json" in cfg))
        ingress = json.loads(next(cfg["agent.json"] for cfg in configs if "agent.json" in cfg))
        self.assertEqual(activator["service_pool_redis_run_id"], run_id)
        self.assertEqual(activator["service_pool_metrics"]["token_env"], "PROMETHEUS_BEARER")
        self.assertEqual(ingress["pool_operator_token_env"], "POOL_OPERATOR")
        for role, variable, secret_key in [
            ("activator", "PROMETHEUS_BEARER", "prometheus-token"),
            ("run-ingress", "POOL_OPERATOR", "pool-operator-token"),
        ]:
            deploy = _by_kind_name(docs)[("Deployment", role)]
            env = deploy["spec"]["template"]["spec"]["containers"][0]["env"]
            source = next(item["valueFrom"] for item in env if item["name"] == variable)
            self.assertEqual(source["secretKeyRef"]["key"], secret_key)

    def test_helm_show_values_and_strict_lint_pass(self):
        result = _helm(["show", "values", str(RUN_CHART)])
        self.assertEqual(result.returncode, 0, result.stderr)
        defaults = yaml.safe_load(result.stdout)
        self.assertEqual(defaults["components"]["run-ingress"]["replicas"], 1)
        self.assertIn("cpu", defaults["components"]["run-ingress"]["resources"]["requests"])
        self.assertNotIn("tenant", defaults["core"])

        lint = _helm(["lint", "--strict", str(RUN_CHART), "-f", str(RUN_CHART / "examples/minimal/values.yaml")])
        self.assertEqual(lint.returncode, 0, lint.stderr or lint.stdout)

    def test_run_chart_renders_disjoint_resources_and_delegated_auth_without_static_tenant(self):
        docs = _render_run()
        rendered_text = yaml.safe_dump_all(docs)
        for forbidden in (
            "tenant-key",
            "ADX_PLATFORM_TENANT_API_KEY",
            "api_key_envs",
            "environment_api_key_envs",
            "unauthenticated_tenant",
            "gomplate",
            "initContainers",
        ):
            self.assertNotIn(forbidden, rendered_text)

        run_index = _by_kind_name(docs)
        for kind, name in [
            ("Deployment", "activator"),
            ("Service", "activator"),
            ("ServiceAccount", "adx-activator"),
            ("Deployment", "run-ingress"),
            ("Service", "run-ingress"),
            ("ServiceAccount", "adx-run-ingress"),
        ]:
            self.assertIn((kind, name), run_index)

        act_pod = run_index[("Deployment", "activator")]["spec"]["template"]["spec"]
        self.assertEqual(act_pod["terminationGracePeriodSeconds"], 150)

        act_cm = next(
            d for d in docs if d["kind"] == "ConfigMap" and d["metadata"]["name"].startswith("adx-run-activator-")
        )
        act_cfg = json.loads(act_cm["data"]["activator.json"])
        self.assertEqual(act_cfg["listen"], "0.0.0.0:8091")
        self.assertEqual(act_cfg["redis_url"], "redis://redis:6379/1")
        self.assertEqual(act_cfg["redis_password_env"], "ADX_REDIS_PASSWORD")
        self.assertEqual(
            act_cfg["registration"],
            {
                "instance_id_env": "POD_NAME",
                "advertise_ip_env": "POD_IP",
                "advertise_port": 8091,
                "lease_seconds": 15,
                "heartbeat_seconds": 5,
            },
        )
        self.assertNotIn("egress_isolation", act_cfg)

        ing_cm = next(
            d for d in docs
            if d["kind"] == "ConfigMap" and d["metadata"]["name"].startswith("adx-run-run-ingress-")
        )
        for filename in ("agent.json", "ingress-control.json", "environment-files.json"):
            self.assertIn(filename, ing_cm["data"])
        agent_cfg = json.loads(ing_cm["data"]["agent.json"])
        self.assertTrue(agent_cfg["activator"]["allow_plaintext"])
        self.assertEqual(agent_cfg["activator"]["discovery"]["redis_url"], "redis://redis:6379/1")
        self.assertEqual(agent_cfg["activator"]["discovery"]["redis_password_env"], "ADX_REDIS_PASSWORD")
        control_cfg = json.loads(ing_cm["data"]["ingress-control.json"])
        self.assertEqual(control_cfg["redis_url"], "redis://redis:6379/0")
        self.assertEqual(control_cfg["redis_password_env"], "ADX_REDIS_PASSWORD")
        self.assertEqual(
            json.loads(ing_cm["data"]["environment-files.json"]),
            {"port": 50090, "token_env": "ADX_EXECD_HTTP_TOKEN"},
        )
        run_container = run_index[("Deployment", "run-ingress")]["spec"]["template"]["spec"]["containers"][0]
        self.assertEqual(run_container["command"], ["/opt/adx/bin/adx-run-ingress"])
        run_env_names = {e["name"] for e in run_container["env"]}
        self.assertIn("ADX_REDIS_PASSWORD", run_env_names)
        activator_container = act_pod["containers"][0]
        act_env_names = {e["name"] for e in activator_container["env"]}
        self.assertIn("ADX_REDIS_PASSWORD", act_env_names)

        api_container = _by_kind_name(_render_core())[("Deployment", "apiserver")][
            "spec"
        ]["template"]["spec"]["containers"][0]

        def service_token(container):
            return next(
                entry["valueFrom"]["secretKeyRef"]
                for entry in container["env"]
                if entry["name"] == "ADX_ACTIVATOR_SERVICE_TOKEN"
            )

        self.assertEqual(service_token(api_container), service_token(activator_container))

        for mode in ("standalone", "embedded", "disabled"):
            core_index = _by_kind_name(_render_core(mode))
            collisions = set(core_index) & set(run_index)
            self.assertEqual(collisions, set(), f"collision under core mode={mode}: {collisions}")

    def test_run_sandbox_network_compiles_egress_isolation_and_enforces_limit(self):
        docs = _render_run(["sandbox_network.enabled=true"])
        act_cm = next(
            d for d in docs if d["kind"] == "ConfigMap" and d["metadata"]["name"].startswith("adx-run-activator-")
        )
        act_cfg = json.loads(act_cm["data"]["activator.json"])
        self.assertIn("egress_isolation", act_cfg)

        too_many = [f"10.20.{i // 256}.{i % 256}/32" for i in range(60)]
        res = _helm([
            "template",
            "adx-run",
            str(RUN_CHART),
            "--set",
            "images.run=example.invalid/adx-run:v1",
            "--set",
            "sandbox_network.enabled=true",
            "--set",
            "sandbox_network.internal_cidrs={" + ",".join(too_many) + "}",
        ])
        self.assertNotEqual(res.returncode, 0)

    def test_single_tenant_unauthenticated_mode_propagates_to_run_ingress(self):
        docs = _render_run(["core.unauthenticated_tenant=default"])
        ing_cm = next(
            d for d in docs
            if d["kind"] == "ConfigMap" and d["metadata"]["name"].startswith("adx-run-run-ingress-")
        )
        control_cfg = json.loads(ing_cm["data"]["ingress-control.json"])
        self.assertEqual(control_cfg["unauthenticated_tenant"], "default")

        for bad in ("..", ".", " default", "a/b"):
            res = _helm([
                "template",
                "adx-run",
                str(RUN_CHART),
                "--set",
                "images.run=example.invalid/adx-run:v1",
                "--set-string",
                f"core.unauthenticated_tenant={bad}",
            ])
            self.assertNotEqual(res.returncode, 0, bad)

    def test_separate_activator_secret_does_not_generate_mismatched_token(self):
        res = _helm([
            "template",
            "adx-run",
            str(RUN_CHART),
            "--set",
            "images.run=example.invalid/adx-run:v1",
            "--set",
            "secrets.activator=custom-activator-secret",
        ])
        self.assertNotEqual(res.returncode, 0)
        self.assertIn("service-token", res.stderr)

        docs = _render_run(["secrets.activator=custom-activator-secret", "bootstrap.enabled=false"])
        run_index = _by_kind_name(docs)
        self.assertFalse(any(d["kind"] == "Secret" for d in docs))
        act_env = run_index[("Deployment", "activator")]["spec"]["template"]["spec"]["containers"][0]["env"]
        token_ref = next(e["valueFrom"]["secretKeyRef"] for e in act_env if e["name"] == "ADX_ACTIVATOR_SERVICE_TOKEN")
        self.assertEqual(token_ref, {"name": "custom-activator-secret", "key": "service-token"})
