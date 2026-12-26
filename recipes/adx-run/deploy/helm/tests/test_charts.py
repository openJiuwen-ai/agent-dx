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


def _render_run(extra=None, *, shared=False):
    args = [
        "template",
        "adx-run",
        str(RUN_CHART),
        "--set",
        "images.run=example.invalid/adx-run:v1",
    ]
    if shared:
        args.extend(["--set-json", "run.shared_pool={}"])
    for item in extra or []:
        args.extend(["--set", item])
    result = _helm(args)
    if result.returncode != 0:
        raise AssertionError(result.stderr or result.stdout)
    return [doc for doc in yaml.safe_load_all(result.stdout) if doc]


def _by_kind_name(docs):
    return {(doc["kind"], doc["metadata"]["name"]): doc for doc in docs}


class ConsoleChartTests(unittest.TestCase):
    def render(self, release, *values):
        return _helm([
            "template", release, str(ROOT / "recipes/adx-run/console/deploy"),
            "--set", "image.repository=example.invalid/console,image.tag=v1", *values,
        ])

    def test_isolated_secrets_and_probes(self):
        for release in ("first", "second"):
            result = self.render(release)
            self.assertEqual(result.returncode, 0, result.stderr)
            deployment = next(d for d in yaml.safe_load_all(result.stdout) if d["kind"] == "Deployment")
            spec = deployment["spec"]["template"]["spec"]
            secrets = [v["secret"]["secretName"] for v in spec["volumes"] if "secret" in v]
            self.assertEqual(secrets, [f"{release}-{part}" for part in ("config", "credentials", "tls")])
            for container in spec["containers"]:
                for probe in ("startupProbe", "livenessProbe", "readinessProbe"):
                    self.assertIn(probe, container)
            proxy = next(d for d in yaml.safe_load_all(result.stdout) if d["kind"] == "ConfigMap")
            self.assertIn("$binary_remote_addr", proxy["data"]["nginx.conf"])
            self.assertIn("limit_req_status 429", proxy["data"]["nginx.conf"])
            self.assertRegex(spec["containers"][1]["image"], r"@sha256:[a-f0-9]{64}$")

    def test_console_pod_security_options(self):
        for profile in ({"type": "RuntimeDefault"}, {"type": "Localhost", "localhostProfile": "profiles/app.json"}):
            options = {"supplementalGroups": [1001, 1002], "seccompProfile": profile}
            result = self.render("first", "--set-json", "securityContext=" + json.dumps(options))
            self.assertEqual(result.returncode, 0, result.stderr)
            deployment = next(d for d in yaml.safe_load_all(result.stdout) if d["kind"] == "Deployment")
            context = deployment["spec"]["template"]["spec"]["securityContext"]
            for key, value in options.items():
                self.assertEqual(context[key], value)
            self.assertTrue(context["runAsNonRoot"])

    def test_schema_rejects_invalid_inputs(self):
        for value in ("image.tag=bad tag", "securityContext.runAsUser=0", "proxyImage=bad image",
                      "legacyImage=v1", "image.legacyTag=v1", "securityContext.extra=true",
                      "securityContext.supplementalGroups[0]=-1", "securityContext.seccompProfile.type=invalid",
                      "securityContext.seccompProfile.type=Localhost"):
            self.assertNotEqual(self.render("first", "--set", value).returncode, 0)


class AdxRunHelmChartTests(unittest.TestCase):
    def test_affinity_store_requires_explicit_pool_configuration(self):
        for shared in (False, True):
            docs = _render_run(shared=shared)
            config = next(json.loads(doc["data"]["agent.json"]) for doc in docs
                          if doc["kind"] == "ConfigMap" and "agent.json" in doc["data"])
            self.assertEqual("affinity_store" in config, shared)
            if shared:
                discovery = config["activator"]["discovery"]
                self.assertEqual(config["affinity_store"],
                                 {k: v for k, v in discovery.items() if k != "refresh_seconds"})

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
        docs = _render_run(["sandbox_network.enabled=true", "sandbox_network.priorities.template=175"])
        act_cm = next(
            d for d in docs if d["kind"] == "ConfigMap" and d["metadata"]["name"].startswith("adx-run-activator-")
        )
        act_cfg = json.loads(act_cm["data"]["activator.json"])
        self.assertEqual(act_cfg["egress_isolation"]["template_priority"], 175)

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

    def test_default_priorities_preserve_template_exceptions_and_platform_isolation(self):
        docs = _render_run([
            "sandbox_network.enabled=true",
            "sandbox_network.public_egress=true",
            "sandbox_network.internal_cidrs={192.168.0.0/16}",
            "sandbox_network.egress_allow[0].cidr=10.233.16.1/32",
            "sandbox_network.egress_allow[0].protocol=udp",
            "sandbox_network.egress_allow[0].ports.first=53",
            "sandbox_network.egress_allow[0].ports.last=53",
        ])
        config_map = next(doc for doc in docs if "activator.json" in doc.get("data", {}))
        isolation = json.loads(config_map["data"]["activator.json"])["egress_isolation"]

        self.assertEqual(isolation["template_priority"], 200)
        self.assertEqual(
            {rule["cidr"]: rule["priority"] for rule in isolation["egress"]["allow"]},
            {"0.0.0.0/0": 50, "10.233.16.1/32": 400},
        )
        denied = {rule["cidr"]: rule["priority"] for rule in isolation["egress"]["deny"]}
        self.assertEqual(denied["10.233.16.0/20"], 300)
        self.assertEqual(denied["10.0.0.0/8"], 100)
        self.assertEqual(
            [rule["priority"] for rule in isolation["egress"]["deny"] if rule["cidr"] == "192.168.0.0/16"],
            [300],
        )

    def test_run_network_mode_renders_http_without_core_certificates(self):
        docs = _render_run(["core.internal_security=network", "core.unauthenticated_tenant=demo"])
        index = _by_kind_name(docs)
        files = {}
        for doc in docs:
            if doc["kind"] == "ConfigMap":
                for name, config in doc["data"].items():
                    files[name] = json.loads(config)
        activator = files.get("activator.json")
        self.assertIsNotNone(activator, "Activator configuration is missing")
        self.assertEqual(activator["environment_url"], "http://apiserver:8888")
        self.assertNotIn("environment_ca_file", activator)
        ingress_control = files.get("ingress-control.json")
        self.assertIsNotNone(ingress_control, "Ingress control configuration is missing")
        self.assertEqual(ingress_control["tls"], {"mode": "network"})
        self.assertEqual(ingress_control["unauthenticated_tenant"], "demo")
        self.assertEqual(index[("Service", "run-ingress")]["spec"]["ports"], [
            {"name": "http", "port": 8080, "protocol": "TCP", "targetPort": 8080},
        ])
        pod = index[("Deployment", "run-ingress")]["spec"]["template"]["spec"]
        env = {entry["name"]: entry.get("value") for entry in pod["containers"][0]["env"]}
        self.assertEqual(env["ADX_DATA_PLANE_INGRESS_NODE_SECURITY_MODE"], "network")
        self.assertEqual(env["ADX_DATA_PLANE_INGRESS_CONTROL_PLANE_ADDRESS"], "http://apiserver:8888")
        self.assertEqual(json.loads(env["ADX_DATA_PLANE_INGRESS_LISTENERS"]), [
            {"listen": "0.0.0.0:8080", "tls": False, "allow_http_credentials": True},
        ])
        self.assertNotIn("ADX_DATA_PLANE_INGRESS_PLAIN_BIND", env)
        for name in env:
            self.assertNotIn("_TLS_", name)
            self.assertFalse(name.endswith("_CA_FILE"))
        for workload in ("activator", "run-ingress"):
            pod = index[("Deployment", workload)]["spec"]["template"]["spec"]
            credentials = next(
                volume["secret"] for volume in pod["volumes"] if volume["name"] == "credentials"
            )
            for item in credentials["items"]:
                self.assertIn(item["key"], ("redis-key", "execd-token"))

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
