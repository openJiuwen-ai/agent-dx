import io
import json
import posixpath
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

import tomllib
import yaml


ROOT = Path(__file__).resolve().parents[3]
CORE_CHART = ROOT / "deploy/helm"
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


def _render_core(mode="standalone", extra=None, extra_json=None):
    args = [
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
    ]
    for item in extra or []:
        args.extend(["--set", item])
    for item in extra_json or []:
        args.extend(["--set-json", item])
    result = _helm(args)
    if result.returncode != 0:
        raise AssertionError(result.stderr or result.stdout)
    return [doc for doc in yaml.safe_load_all(result.stdout) if doc]


def _by_kind_name(docs):
    return {(doc["kind"], doc["metadata"]["name"]): doc for doc in docs}


def _apiserver_configs(docs):
    configs = []
    for doc in docs:
        if doc["kind"] != "ConfigMap" or "deployment.yaml" not in doc.get("data", {}):
            continue
        deployment = json.loads(doc["data"]["deployment.yaml"])
        for service in deployment["services"]:
            if service["role"] == "apiserver":
                configs.append(service["config"])
    return configs


class CoreHelmChartTests(unittest.TestCase):
    def test_environment_label_export_and_image_affinity_reach_coordinator(self):
        docs = _render_core(extra=[
            "scheduling.image_affinity=false",
            "coordinator.metrics.export_environment_labels=true",
            "coordinator.metrics.environment_labels_max_bytes=320",
        ])
        config_map = next(
            d for d in docs if d["kind"] == "ConfigMap" and d["metadata"]["name"].startswith("adx-iac-coordinator-")
        )
        service = json.loads(config_map["data"]["deployment.yaml"])["services"][0]
        self.assertIs(service["config"]["image_affinity"], False)
        self.assertEqual(service["config"]["metrics"], {
            "export_environment_labels": True,
            "environment_labels_max_bytes": 320,
        })

    def test_coordinator_access_control_is_not_supported_by_this_chart_slice(self):
        default_docs = _render_core()
        default_config = next(
            d for d in default_docs if d["kind"] == "ConfigMap" and d["metadata"]["name"].startswith("adx-iac-coordinator-")
        )
        default_service = json.loads(default_config["data"]["deployment.yaml"])["services"][0]
        self.assertNotIn("access_control", default_service["config"])
        with self.assertRaisesRegex(AssertionError, "access_control"):
            _render_core(extra_json=['coordinator.access_control={"egress_default_managed":true}'])

    def test_coordinator_mounts_configured_ingress_peer_key(self):
        objects = _render_core(
            mode="disabled", extra=["secrets.ingress_der_key=run-ingress.der"]
        )
        coordinator = _by_kind_name(objects)[("Deployment", "coordinator")]
        volumes = coordinator["spec"]["template"]["spec"]["volumes"]
        credentials = next(volume for volume in volumes if volume["name"] == "credentials")
        self.assertIn(
            {"key": "run-ingress.der", "path": "ingress.der"}, credentials["secret"]["items"]
        )

    def test_helm_show_values_includes_workload_defaults_and_public_redis_image(self):
        result = _helm(["show", "values", str(CORE_CHART)])
        self.assertEqual(result.returncode, 0, result.stderr)
        defaults = yaml.safe_load(result.stdout)
        self.assertEqual(defaults["components"]["apiserver"]["replicas"], 1)
        self.assertIn("cpu", defaults["components"]["apiserver"]["resources"]["requests"])
        self.assertIs(defaults["scheduling"]["image_affinity"], True)
        self.assertNotIn("tenant", defaults)
        self.assertEqual(defaults["managed_dependencies"]["redis"]["image"], "redis:7.2.5-alpine")

    def test_cluster_oversubscription_reaches_each_apiserver_mode(self):
        # Fresh renders otherwise generate different bootstrap credentials.
        extra = ["bootstrap.enabled=false", "components.apiserver.replicas=2"]
        for mode in ["standalone", "embedded", "disabled"]:
            with self.subTest(mode=mode):
                docs = _render_core(mode=mode, extra=extra)
                updated_docs = _render_core(
                    mode=mode,
                    extra=extra,
                    extra_json=['oversubscription={"cpu":4,"memory":2.5,"disk":8}'],
                )
                apis = _apiserver_configs(updated_docs)
                self.assertEqual(len(apis), 1)
                self.assertEqual(apis[0]["oversubscription_file"],
                                 "/etc/adx-oversubscription/oversubscription.json")
                updated = _by_kind_name(updated_docs)
                config_map = updated[("ConfigMap", "adx-oversubscription")]
                self.assertFalse(config_map.get("immutable", False))
                self.assertEqual(json.loads(config_map["data"]["oversubscription.json"]),
                                 {"oversubscription": {"cpu": 4, "memory": 2.5, "disk": 8}})
                deployment = updated[("Deployment", "apiserver")]
                self.assertEqual(deployment, _by_kind_name(docs)[("Deployment", "apiserver")])
                pod = deployment["spec"]["template"]["spec"]
                volumes = {volume["name"]: volume for volume in pod["volumes"]}
                self.assertEqual(volumes["oversubscription"]["configMap"]["name"], "adx-oversubscription")
                self.assertTrue(volumes["configuration"]["configMap"]["name"].startswith("adx-iac-apiserver-"))
                self.assertIn({"name": "oversubscription", "mountPath": "/etc/adx-oversubscription", "readOnly": True},
                              pod["containers"][0]["volumeMounts"])
        for field in ["cpu", "memory", "disk"]:
            with self.assertRaisesRegex(AssertionError, "oversubscription"):
                _render_core(extra_json=[f"oversubscription.{field}=0.5"])

    def test_oversubscription_policy_is_opt_in(self):
        for mode in ["standalone", "embedded", "disabled"]:
            for override, expected in [
                (None, None), ("null", None), ("{}", {}),
                ('{"cpu":1,"memory":1,"disk":1}', {"cpu": 1, "memory": 1, "disk": 1}),
            ]:
                with self.subTest(mode=mode, override=override):
                    docs = _render_core(mode=mode, extra_json=(
                        [] if override is None else [f"oversubscription={override}"]))
                    config_map = _by_kind_name(docs)[("ConfigMap", "adx-oversubscription")]
                    self.assertEqual(json.loads(config_map["data"]["oversubscription.json"]),
                                     {"oversubscription": expected})

    def test_partial_values_override_preserves_component_defaults(self):
        core = _by_kind_name(_render_core(extra=["components.apiserver.replicas=2"]))
        api = core[("Deployment", "apiserver")]["spec"]
        self.assertEqual(api["replicas"], 2)
        self.assertEqual(api["template"]["spec"]["containers"][0]["resources"]["requests"]["cpu"], "50m")

    def test_execd_directory_matches_control_and_node(self):
        profiles = [json.loads(doc["data"]["deployment.yaml"])["runtime_profile"] for doc in _render_core()
                    if doc["kind"] == "ConfigMap" and "deployment.yaml" in doc["data"]]
        self.assertGreaterEqual(len(profiles), 3)
        for profile in profiles:
            self.assertEqual(profile["rootfs"]["path"], PAYLOAD_PATH)
            self.assertEqual(profile["bootstrap"], {
                "type": "bind", "root": "/opt/adx/runtime/execd", "target": "/__adx",
                "entrypoint": ["/__adx_init/adx-init"],
            })

    def test_node_only_renders_static_config_without_an_init_image(self):
        image = "example.invalid/adx-node@sha256:" + "3" * 64
        artifacts = {
            "adxlet": {"url": "https://artifacts.example/adxlet", "sha256": "1" * 64},
            "relay": {"url": "https://artifacts.example/adx-relay", "sha256": "2" * 64},
        }
        core = _by_kind_name(_render_core(extra=[
            "deployment_component=adx-node", "images.control=", "node.dns_address=10.0.0.53",
            "node.mode=standalone", "node.update_strategy=OnDelete", f"images.node={image}",
        ], extra_json=[f"node.artifacts={json.dumps(artifacts)}"]))
        node = core[("StatefulSet", "adx-node")]
        pod = node["spec"]["template"]["spec"]
        self.assertNotIn("initContainers", pod)
        self.assertEqual((pod["containers"][0]["image"], node["spec"]["updateStrategy"]),
                         (image, {"type": "OnDelete"}))
        for name in ("POD_UID", "ADX_POD_UID"):
            self.assertIn({"name": name, "valueFrom": {
                "fieldRef": {"apiVersion": "v1", "fieldPath": "metadata.uid"},
            }}, pod["containers"][0]["env"])
        bootstrap = next(volume["configMap"]["name"] for volume in pod["volumes"] if volume["name"] == "node-bootstrap")
        files = core[("ConfigMap", bootstrap)]["data"]
        self.assertTrue(files["resolv.conf"].startswith("nameserver 10.0.0.53\n"))
        sandboxd = tomllib.loads(files["config.toml"])
        self.assertEqual(sandboxd["rootDir"], "/work/sandboxd/root")
        self.assertEqual(sandboxd["plugin"]["runtime"]["runtime_binary"]["runsc"], "/opt/adx/backend/runsc")
        self.assertNotIn("oci_zero_ref_ttl", sandboxd["plugin"]["image"])
        deployment = json.loads(files["deployment.yaml"])
        self.assertEqual((deployment["redis_url"], deployment["artifacts_file"],
                          yaml.safe_load(files["artifacts.yaml"])),
                         ("${ADX_NODE_REDIS_URL}", "/etc/adx-iac/artifacts.yaml", {"components": artifacts}))
        self.assertEqual((deployment["services"][0]["config"]["node_id"],
                          deployment["services"][0]["config"]["proxy_mode"],
                          [service["role"] for service in deployment["services"]]),
                         ("${POD_NAME}", "standalone", ["adxlet", "relay"]))
        self.assertNotIn("pressure", deployment["services"][0]["config"])
        self.assertNotIn("checkpoint_runtime_binaries", deployment["services"][0]["config"])
        self.assertNotIn("execd_cache_bytes", deployment["services"][0]["config"])
        self.assertNotIn("max_concurrent_checkpoints", deployment["services"][0]["config"])
        self.assertEqual(deployment["runtime_profile"]["rootfs"]["path"], PAYLOAD_PATH)
        namespace = {"__name__": "node_start"}
        source = (CORE_CHART / "files/node/start.py").read_text()
        with patch.object(Path, "read_text", return_value='{"node":{}}'):
            exec(compile(source, "node-start.py", "exec"), namespace)
        with tempfile.TemporaryDirectory() as directory:
            namespace["W"] = Path(directory)
            target = Path(directory) / "deployment.yaml"
            target.write_text("previous config")
            resolved = {"state_dir": "/work/supervisor-current-pod", "redis_url": "redis://:test@redis/"}

            def dump(_command, *, env, stdout, check):
                self.assertEqual(env, {"POD_UID": "current-pod"})
                json.dump(resolved, stdout)
                self.assertEqual(target.read_text(), "previous config")

            with patch.object(subprocess, "run", side_effect=dump):
                result = namespace["write_deployment"]({"POD_UID": "current-pod"})
            self.assertEqual(result, target)
            self.assertEqual(json.loads(target.read_text()), resolved)
            self.assertEqual(target.stat().st_mode & 0o777, 0o600)

    def test_node_renders_oci_zero_ref_ttl(self):
        for ttl in ("240h", "0s"):
            with self.subTest(ttl=ttl):
                core = _by_kind_name(_render_core(extra=[f"node.oci_zero_ref_ttl={ttl}"]))
                pod = core[("StatefulSet", "adx-node")]["spec"]["template"]["spec"]
                bootstrap = next(
                    volume["configMap"]["name"] for volume in pod["volumes"] if volume["name"] == "node-bootstrap"
                )
                config = tomllib.loads(core[("ConfigMap", bootstrap)]["data"]["config.toml"])
                self.assertEqual(config["plugin"]["image"]["oci_zero_ref_ttl"], ttl)

    def test_node_pressure_uses_the_sandboxd_parent_only_for_memory(self):
        for mode, pressure in (
            ("embedded", {"disk_enabled": False}),
            ("embedded", {"disk_enabled": False, "disk_paths": ["/work", "/work/"]}),
            ("embedded", {"disk_paths": ["/work", "/data"], "require_distinct_mounts": True}),
            ("embedded", {"disk_enabled": False, "memory_enabled": False}),
            ("standalone", {"memory_enabled": True, "disk_path": "/work"}),
            ("embedded", {"memory_enabled": False, "disk_path": "/work"}),
        ):
            with self.subTest(mode=mode, pressure=pressure):
                docs = _render_core(extra=[f"node.mode={mode}"], extra_json=[f"node.pressure={json.dumps(pressure)}"])
                files = next(d["data"] for d in docs if d["kind"] == "ConfigMap" and "config.toml" in d["data"])
                resource = tomllib.loads(files["config.toml"])["plugin"]["resource"]
                config = json.loads(files["deployment.yaml"])["services"][0]["config"]
                self.assertNotIn("memory_limit", resource)
                self.assertNotIn("memory_limit", config)
                expected = pressure.copy()
                if pressure.get("memory_enabled", True):
                    expected["sandbox_cgroup_root"] = resource["cgroup_root_name"]
                self.assertEqual(config["pressure"], expected)

    def test_node_rejects_incomplete_pressure_settings(self):
        for pressure in (
            {}, {"memory_enabled": True}, {"disk_enabled": True}, {"disk_paths": []},
            {"disk_path": "/work", "disk_paths": ["/work"]},
            {"disk_path": "/work", "require_distinct_mounts": True},
            {"disk_paths": ["/work", "/work"]}, {"disk_paths": ["/work/../data"]},
            {"disk_paths": ["/work", "/work/"]}, {"disk_paths": ["/a/b", "/a//./b/"]},
        ):
            with self.subTest(pressure=pressure), self.assertRaisesRegex(AssertionError, "pressure"):
                _render_core(extra_json=[f"node.pressure={json.dumps(pressure)}"])

    def test_node_probe_allows_pressure_isolation_and_falls_back_for_older_nodes(self):
        core = _by_kind_name(_render_core(extra=["node.pressure.disk_enabled=false"]))
        spec = core[("StatefulSet", "adx-node")]["spec"]
        self.assertEqual(spec["podManagementPolicy"], "OrderedReady")
        command = spec["template"]["spec"]["containers"][0]["readinessProbe"]["exec"]["command"]
        probe = compile(command[-1], "node-readiness", "exec")
        for ready, accepting, fresh, devices, expected in (
            (1, 0, 1, 1, True), (0, 0, 1, 1, False), (1, 0, 0, 1, False), (1, 0, 1, 0, False),
            (None, 1, 1, 1, True), (None, 0, 1, 1, False),
        ):
            metrics = (f"adx_node_accepting_allocations {accepting}\n"
                       f"adx_node_resource_observation_fresh {fresh}\n"
                       f"adx_node_device_observation_fresh {devices}\n")
            if ready is not None:
                metrics += f"adx_node_ready {ready}\n"
            with self.subTest(metrics=metrics), patch("socket.create_connection") as connect, \
                    patch("urllib.request.urlopen", return_value=io.BytesIO(metrics.encode())):
                if expected:
                    exec(probe, {})
                    connect.assert_called_once_with(("127.0.0.1", 17001), timeout=1)
                else:
                    with self.assertRaises(AssertionError):
                        exec(probe, {})
                    connect.assert_not_called()

    def test_node_renders_checkpoint_recovery_settings(self):
        runsc_path = "/usr/local/bin/runsc"
        core = _by_kind_name(_render_core(extra=[
            f"node.checkpoint_runtime_binaries.runsc={runsc_path}",
            "node.max_concurrent_checkpoints=4",
            "node.execd_cache_bytes=536870912",
        ]))
        pod = core[("StatefulSet", "adx-node")]["spec"]["template"]["spec"]
        bootstrap = next(volume["configMap"]["name"] for volume in pod["volumes"] if volume["name"] == "node-bootstrap")
        files = core[("ConfigMap", bootstrap)]["data"]
        deployment = json.loads(files["deployment.yaml"])
        node_config = deployment["services"][0]["config"]
        self.assertEqual(node_config["checkpoint_runtime_binaries"], {"runsc": runsc_path})
        self.assertEqual(node_config["max_concurrent_checkpoints"], 4)
        self.assertEqual(node_config["execd_cache_bytes"], 536870912)
        sandboxd = tomllib.loads(files["config.toml"])
        self.assertEqual(sandboxd["plugin"]["runtime"]["runtime_binary"]["runsc"], runsc_path)

    def test_node_rejects_ambiguous_checkpoint_runtime_binary_paths(self):
        for path in ("usr/bin/runsc", "/usr//bin/runsc", "/usr/bin/./runsc", "/usr/bin/../runsc", "/usr/bin/runsc/"):
            with self.subTest(path=path), self.assertRaisesRegex(
                AssertionError, r"checkpoint_runtime_binaries[./]runsc"
            ):
                _render_core(extra=[f"node.checkpoint_runtime_binaries.runsc={path}"])

    def test_node_workload_is_independent_of_control_image_updates(self):
        original = _by_kind_name(_render_core())
        updated = _by_kind_name(_render_core(extra=["images.control=example.invalid/adx-control:v2"]))
        self.assertEqual(original[("StatefulSet", "adx-node")], updated[("StatefulSet", "adx-node")])

    def test_helm_lint_passes(self):
        res = _helm(["lint", "--strict", str(CORE_CHART), "-f", str(CORE_CHART / "examples/minimal/values.yaml")])
        self.assertEqual(res.returncode, 0, res.stderr or res.stdout)

    def test_sandbox_network_public_egress_renders_without_nil_panic(self):
        docs = _render_core(extra=[
            "sandbox_network.enabled=true",
            "sandbox_network.public_egress=true",
            "node.dns_address=10.0.0.53",
        ])
        index = _by_kind_name(docs)
        public_egress = index[("NetworkPolicy", "adx-node-public-egress")]
        except_cidrs = public_egress["spec"]["egress"][0]["to"][0]["ipBlock"]["except"]
        self.assertIn("10.233.16.0/20", except_cidrs)
        self.assertIn("127.0.0.0/8", except_cidrs)

        control_egress = index[("NetworkPolicy", "adx-node-control-egress")]
        dns_rule = control_egress["spec"]["egress"][-1]
        self.assertEqual(
            dns_rule["ports"],
            [{"protocol": "UDP", "port": 53}, {"protocol": "TCP", "port": 53}],
        )
        self.assertEqual(
            dns_rule["to"],
            [
                {"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "kube-system"}}},
                {"ipBlock": {"cidr": "10.0.0.53/32"}},
            ],
        )

    def test_node_pod_egress_policies_can_be_set_independently_of_sandbox_acl(self):
        cases = (
            (False, None, False),
            (True, None, True),
            (True, False, False),
            (False, True, True),
        )
        for sandbox_acl, policy_override, expected_policy in cases:
            with self.subTest(sandbox_acl=sandbox_acl, policy_override=policy_override):
                values = [f"sandbox_network.enabled={str(sandbox_acl).lower()}"]
                if policy_override is not None:
                    values.append(
                        f"sandbox_network.pod_egress_policy_enabled={str(policy_override).lower()}"
                    )
                docs = _render_core(extra=values)
                index = _by_kind_name(docs)
                for name in ("adx-node-control-egress", "adx-node-public-egress"):
                    self.assertIs(("NetworkPolicy", name) in index, expected_policy)
                sandboxd = next(
                    d["data"]["config.toml"] for d in docs if "config.toml" in d.get("data", {})
                )
                network = tomllib.loads(sandboxd)["plugin"]["network"]
                self.assertIs(network["enable_network_acl"], sandbox_acl)

    def test_core_standalone_mode_is_clean_and_has_no_static_tenant(self):
        docs = _render_core("standalone")
        rendered_text = yaml.safe_dump_all(docs)
        for forbidden in (
            "agent_namespace",
            "agent.json",
            "ADX_AGENT_CONFIG",
            "tenant-key",
            "ADX_PLATFORM_TENANT_API_KEY",
            "api_key_envs",
            "unauthenticated_tenant",
            "gomplate",
            "initContainers",
        ):
            self.assertNotIn(forbidden, rendered_text)
        index = _by_kind_name(docs)
        self.assertIn(("Deployment", "ingress"), index)
        self.assertIn(("ServiceAccount", "adx-ingress"), index)
        self.assertIn(("Service", "ingress"), index)
        self.assertEqual(index[("Service", "ingress")]["spec"]["selector"], {"app": "ingress"})
        self.assertEqual(index[("Service", "ingress")]["spec"]["ports"][0]["port"], 8443)

        coord_cm = next(
            d for d in docs if d["kind"] == "ConfigMap" and d["metadata"]["name"].startswith("adx-iac-coordinator-")
        )
        coord_deployment = json.loads(coord_cm["data"]["deployment.yaml"])
        self.assertEqual(coord_deployment["redis_url"], "redis://redis:6379/")
        self.assertEqual(coord_deployment["redis_password_env"], "ADX_REDIS_PASSWORD")
        self.assertEqual(coord_deployment["state_dir"], "/work/supervisor-${POD_UID}")
        self.assertEqual(coord_deployment["runtime_profile"]["rootfs"]["path"], PAYLOAD_PATH)
        coord_cfg = coord_deployment["services"][0]["config"]
        self.assertEqual([c["tenant_id"] for c in coord_cfg["bootstrap_credentials"]], ["admin"])
        self.assertEqual(coord_cfg["storage_domains"]["sfs"]["base_path"], "default/workspaces")
        self.assertEqual(coord_cfg["storage_domains"]["sfs"]["tenant_paths"], {})

        api_deploy = index[("Deployment", "apiserver")]
        api_container = api_deploy["spec"]["template"]["spec"]["containers"][0]
        api_env_names = {e["name"] for e in api_container.get("env", [])}
        self.assertTrue({"POD_UID", "ADX_REDIS_PASSWORD", "ADX_EXECD_HTTP_TOKEN"}.issubset(api_env_names))
        self.assertEqual(api_container["args"], ["run", "--config", "/etc/adx-iac/deployment.yaml"])
        self.assertIn({"containerPort": 18888, "protocol": "TCP"}, api_container["ports"])
        self.assertEqual(
            api_container["readinessProbe"]["httpGet"],
            {"path": "/readyz", "port": 18888, "scheme": "HTTP"},
        )
        self.assertEqual(
            api_container["startupProbe"]["httpGet"],
            {"path": "/healthz", "port": 18888, "scheme": "HTTP"},
        )
        api_cm = next(
            d for d in docs if d["kind"] == "ConfigMap" and d["metadata"]["name"].startswith("adx-iac-apiserver-")
        )
        deployment_cfg = json.loads(api_cm["data"]["deployment.yaml"])
        self.assertEqual([svc["role"] for svc in deployment_cfg["services"]], ["apiserver"])
        self.assertEqual(deployment_cfg["services"][0]["config"]["ingress_mode"], "standalone")
        self.assertEqual(deployment_cfg["services"][0]["config"]["readiness_listen"], "0.0.0.0:18888")

        ingress_cm = next(
            d for d in docs if d["kind"] == "ConfigMap" and d["metadata"]["name"].startswith("adx-iac-ingress-")
        )
        file_config = json.loads(ingress_cm["data"]["environment-files.json"])
        self.assertEqual(file_config, {"port": 50090, "token_env": "ADX_EXECD_HTTP_TOKEN"})

    def test_control_rolling_upgrade_wiring_uses_per_pod_addressing_and_http_probes(self):
        docs = _render_core("standalone")
        index = _by_kind_name(docs)

        coord_deploy = index[("Deployment", "coordinator")]
        coord_container = coord_deploy["spec"]["template"]["spec"]["containers"][0]
        self.assertIn({"containerPort": 17091, "protocol": "TCP"}, coord_container["ports"])
        self.assertEqual(
            coord_container["livenessProbe"]["httpGet"],
            {"path": "/healthz", "port": 17091, "scheme": "HTTP"},
        )
        self.assertEqual(
            coord_container["readinessProbe"]["httpGet"],
            {"path": "/readyz", "port": 17091, "scheme": "HTTP"},
        )
        self.assertEqual(
            coord_container["startupProbe"]["httpGet"],
            {"path": "/healthz", "port": 17091, "scheme": "HTTP"},
        )
        # A throttled primary misses the lease deadline and flips ownership
        # without any Kubernetes-visible signal; the limit must leave headroom,
        # and requests are the only CPU floor under node contention, so the
        # lease holder keeps renewing on a busy node.
        self.assertEqual(coord_container["resources"]["requests"]["cpu"], "500m")
        self.assertEqual(coord_container["resources"]["limits"]["cpu"], "2")
        # The replacement pod becomes primary before the old one exits.
        self.assertEqual(
            coord_deploy["spec"]["strategy"]["rollingUpdate"],
            {"maxSurge": 1, "maxUnavailable": 0},
        )

        coord_cm = next(
            d for d in docs if d["kind"] == "ConfigMap" and d["metadata"]["name"].startswith("adx-iac-coordinator-")
        )
        coord_cfg = json.loads(coord_cm["data"]["deployment.yaml"])["services"][0]["config"]
        self.assertEqual(coord_cfg["advertised_address"], "auto")
        self.assertEqual(coord_cfg["readiness_listen"], "0.0.0.0:17091")
        self.assertEqual(coord_cfg["autoscaling_listen"], "127.0.0.1:19092")
        self.assertNotIn("image_affinity", coord_cfg)
        self.assertNotIn("metrics", coord_cfg)

        ingress_deploy = index[("Deployment", "ingress")]
        self.assertEqual(
            ingress_deploy["spec"]["strategy"]["rollingUpdate"],
            {"maxSurge": 1, "maxUnavailable": 0},
        )
        ingress_container = ingress_deploy["spec"]["template"]["spec"]["containers"][0]
        self.assertIn({"containerPort": 18080, "protocol": "TCP"}, ingress_container["ports"])

        # Clients follow the per-Pod advertise key from discovery; the static
        # Service address must not leak back into any rendered configuration.
        self.assertNotIn("https://coordinator:17000", yaml.safe_dump_all(docs))

    def test_core_embedded_mode_merges_logical_ingress_into_apiserver(self):
        docs = _render_core("embedded")
        index = _by_kind_name(docs)
        self.assertNotIn(("Deployment", "ingress"), index)
        self.assertNotIn(("ServiceAccount", "adx-ingress"), index)
        self.assertIn(("Service", "ingress"), index)
        self.assertEqual(index[("Service", "ingress")]["spec"]["selector"], {"app": "apiserver"})
        self.assertEqual(index[("Service", "ingress")]["spec"]["ports"][0]["port"], 8443)

        api_deploy = index[("Deployment", "apiserver")]
        self.assertNotIn("initContainers", api_deploy["spec"]["template"]["spec"])
        container = api_deploy["spec"]["template"]["spec"]["containers"][0]
        ports = {p["containerPort"] for p in container["ports"]}
        self.assertTrue({8888, 8080, 8443, 18080}.issubset(ports))
        env_names = {e["name"] for e in container.get("env", [])}
        self.assertNotIn("ADX_PLATFORM_TENANT_API_KEY", env_names)
        cred_vol = next(
            v for v in api_deploy["spec"]["template"]["spec"]["volumes"] if v["name"] == "credentials"
        )
        cred_keys = {item["key"] for item in cred_vol["secret"]["items"]}
        self.assertTrue({"ingress.pem", "ingress.key", "coordinator.der"}.issubset(cred_keys))
        self.assertNotIn("tenant-key", cred_keys)

        api_cm = next(
            d for d in docs if d["kind"] == "ConfigMap" and d["metadata"]["name"].startswith("adx-iac-apiserver-")
        )
        file_config = json.loads(api_cm["data"]["environment-files.json"])
        self.assertEqual(file_config, {"port": 50090, "token_env": "ADX_EXECD_HTTP_TOKEN"})
        deployment_cfg = json.loads(api_cm["data"]["deployment.yaml"])
        services = {svc["role"]: svc for svc in deployment_cfg["services"]}
        self.assertEqual(set(services), {"apiserver", "ingress"})
        self.assertEqual(services["apiserver"]["config"]["ingress_mode"], "embedded")

    def test_core_disabled_mode_omits_ingress_resources_and_image_requirement(self):
        res = _helm([
            "template",
            "adx",
            str(CORE_CHART),
            "--set",
            "images.coordinator=example.invalid/adx-coord:v1",
            "--set",
            "images.apiserver=example.invalid/adx-api:v1",
            "--set",
            "images.node=example.invalid/adx-node:v1",
            "--set",
            f"runtime_payload_path={PAYLOAD_PATH}",
            "--set",
            "sfs.server=nfs.example.internal",
            "--set",
            "ingress.mode=disabled",
        ])
        self.assertEqual(res.returncode, 0, res.stderr or res.stdout)
        docs = [doc for doc in yaml.safe_load_all(res.stdout) if doc]
        index = _by_kind_name(docs)
        self.assertNotIn(("Deployment", "ingress"), index)
        self.assertNotIn(("Service", "ingress"), index)
        self.assertNotIn(("ServiceAccount", "adx-ingress"), index)
        api_deploy = index[("Deployment", "apiserver")]
        api_container = api_deploy["spec"]["template"]["spec"]["containers"][0]
        self.assertIn({"containerPort": 18888, "protocol": "TCP"}, api_container["ports"])
        self.assertEqual(
            api_container["readinessProbe"]["httpGet"],
            {"path": "/readyz", "port": 18888, "scheme": "HTTP"},
        )
        self.assertEqual(
            api_container["startupProbe"]["httpGet"],
            {"path": "/healthz", "port": 18888, "scheme": "HTTP"},
        )
        api_cm = next(
            d for d in docs if d["kind"] == "ConfigMap" and d["metadata"]["name"].startswith("adx-iac-apiserver-")
        )
        deployment_cfg = json.loads(api_cm["data"]["deployment.yaml"])
        self.assertEqual([svc["role"] for svc in deployment_cfg["services"]], ["apiserver"])
        self.assertEqual(deployment_cfg["services"][0]["config"]["ingress_mode"], "standalone")
        self.assertEqual(deployment_cfg["services"][0]["config"]["readiness_listen"], "0.0.0.0:18888")

    def test_core_invalid_ingress_mode_is_rejected_by_schema(self):
        res = _helm([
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
            "ingress.mode=invalid",
        ])
        self.assertNotEqual(res.returncode, 0)

    def test_network_mode_renders_http_and_no_pki(self):
        for mode in ("standalone", "embedded", "disabled"):
            with self.subTest(mode=mode):
                docs = _render_core(mode, extra=[
                    "internal_security=network",
                    "auth.unauthenticated_tenant=demo",
                ])
                index = _by_kind_name(docs)
                services = {}
                for doc in docs:
                    if doc["kind"] != "ConfigMap":
                        continue
                    deployment = doc["data"].get("deployment.yaml")
                    if deployment is None:
                        continue
                    for service in json.loads(deployment)["services"]:
                        services[service["role"]] = service
                coordinator = services.get("coordinator", {}).get("config")
                self.assertIsNotNone(coordinator, "Coordinator configuration is missing")
                self.assertEqual(coordinator["tls"], {"mode": "network"})
                self.assertEqual(coordinator["advertised_address"], "http://${POD_IP}:17000")
                coord_container = index[("Deployment", "coordinator")]["spec"]["template"]["spec"]["containers"][0]
                self.assertIn({"name": "POD_IP", "valueFrom": {
                    "fieldRef": {"apiVersion": "v1", "fieldPath": "status.podIP"},
                }}, coord_container["env"])
                self.assertEqual(coordinator["bootstrap_credentials"], [])
                api = services.get("apiserver", {}).get("config")
                self.assertIsNotNone(api, "API Server configuration is missing")
                self.assertEqual(api["internal_security"], "network")
                self.assertTrue(api["allow_http_credentials"])
                self.assertNotIn("certificate", api)
                self.assertEqual(index[("Service", "apiserver")]["spec"]["ports"][0]["name"], "http")
                node = services.get("adxlet")
                self.assertIsNotNone(node, "adxlet service is missing")
                self.assertEqual(node["config"]["tls"], {"mode": "network"})
                self.assertEqual(node["env"]["ADX_DATA_PLANE_INGRESS_NODE_SECURITY_MODE"], "network")
                self.assertNotIn("ADX_DATA_PLANE_RELAY_TLS_CERT", node["env"])
                if mode == "disabled":
                    self.assertNotIn("ingress", services)
                    self.assertNotIn(("Service", "ingress"), index)
                else:
                    ingress = services.get("ingress")
                    self.assertIsNotNone(ingress, "Ingress service is missing")
                    self.assertEqual(ingress["config"]["tls"], {"mode": "network"})
                    self.assertEqual(ingress["config"]["unauthenticated_tenant"], "demo")
                    self.assertEqual(ingress["env"]["ADX_DATA_PLANE_INGRESS_NODE_SECURITY_MODE"], "network")
                    self.assertEqual(
                        ingress["env"]["ADX_DATA_PLANE_INGRESS_CONTROL_PLANE_ADDRESS"], "http://apiserver:8888",
                    )
                    self.assertEqual(json.loads(ingress["env"]["ADX_DATA_PLANE_INGRESS_LISTENERS"]), [
                        {"listen": "0.0.0.0:8080", "tls": False, "allow_http_credentials": True},
                    ])
                    self.assertNotIn("ADX_DATA_PLANE_INGRESS_PLAIN_BIND", ingress["env"])
                    self.assertEqual(index[("Service", "ingress")]["spec"]["ports"], [
                        {"name": "http", "port": 8080, "protocol": "TCP", "targetPort": 8080},
                    ])
                self.assertNotIn(("Secret", "adx-node-identities-v1"), index)
                self.assertNotIn(("Secret", "adx-node-peers-v1"), index)
                runtime = index[("Secret", "runtime-credentials")]["data"]
                self.assertNotIn("ca.pem", runtime)
                self.assertIn("service-token", runtime)
                for doc in docs:
                    if doc["kind"] not in ("Deployment", "StatefulSet"):
                        continue
                    for volume in doc["spec"]["template"]["spec"]["volumes"]:
                        if volume["name"] == "credentials":
                            for item in volume["secret"].get("items", []):
                                self.assertIn(item["key"], runtime)
                        self.assertNotIn(volume["name"], ("node-identity", "node-peers"))

    def test_single_tenant_unauthenticated_mode_standalone_and_embedded(self):
        standalone = _render_core("standalone", extra=["auth.unauthenticated_tenant=default"])
        coord_cm = next(
            d
            for d in standalone
            if d["kind"] == "ConfigMap" and d["metadata"]["name"].startswith("adx-iac-coordinator-")
        )
        coord_cfg = json.loads(coord_cm["data"]["deployment.yaml"])["services"][0]["config"]
        self.assertEqual(coord_cfg["unauthenticated_tenant"], "default")
        self.assertEqual(coord_cfg["bootstrap_credentials"], [])

        api_cm = next(
            d for d in standalone if d["kind"] == "ConfigMap" and d["metadata"]["name"].startswith("adx-iac-apiserver-")
        )
        api_cfg = json.loads(api_cm["data"]["deployment.yaml"])["services"][0]["config"]
        self.assertEqual(api_cfg["unauthenticated_tenant"], "default")

        ing_cm = next(
            d for d in standalone if d["kind"] == "ConfigMap" and d["metadata"]["name"].startswith("adx-iac-ingress-")
        )
        ing_cfg = json.loads(ing_cm["data"]["deployment.yaml"])["services"][0]["config"]
        self.assertEqual(ing_cfg["unauthenticated_tenant"], "default")

        embedded = _render_core("embedded", extra=["auth.unauthenticated_tenant=default"])
        emb_cm = next(
            d for d in embedded if d["kind"] == "ConfigMap" and d["metadata"]["name"].startswith("adx-iac-apiserver-")
        )
        services = {
            svc["role"]: svc["config"]
            for svc in json.loads(emb_cm["data"]["deployment.yaml"])["services"]
        }
        self.assertEqual(services["apiserver"]["unauthenticated_tenant"], "default")
        self.assertEqual(services["ingress"]["unauthenticated_tenant"], "default")

        for bad in ("..", ".", " default", "a/b"):
            res = _helm([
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
                "--set-string",
                f"auth.unauthenticated_tenant={bad}",
            ])
            self.assertNotEqual(res.returncode, 0, bad)

    def _node_deployment(self, docs):
        core = _by_kind_name(docs)
        pod = core[("StatefulSet", "adx-node")]["spec"]["template"]["spec"]
        bootstrap = next(
            volume["configMap"]["name"] for volume in pod["volumes"] if volume["name"] == "node-bootstrap"
        )
        deployment = json.loads(core[("ConfigMap", bootstrap)]["data"]["deployment.yaml"])
        return core, pod, deployment

    def _sandboxd_network(self, core):
        config = next(d["data"]["config.toml"] for d in core.values() if "config.toml" in d.get("data", {}))
        return tomllib.loads(config)["plugin"]["network"]

    def test_node_egress_matches_sandboxd_delivery_port(self):
        core, _, deployment = self._node_deployment(_render_core(extra=["node.egress.endpoint=0.0.0.0:23333"]))
        network = self._sandboxd_network(core)
        self.assertTrue(network["enable_network_acl"])
        self.assertEqual(network["nat_backend"], "iptables")
        self.assertEqual(network["selective_egress_port"], 23333)
        self.assertEqual(deployment["services"][0]["config"]["egress"]["endpoint"], "0.0.0.0:23333")
        for endpoint in ("127.0.0.1:19004", "0.0.0.0:0", "0.0.0.0:65536"):
            with self.subTest(endpoint=endpoint), self.assertRaisesRegex(AssertionError, "node.egress.endpoint"):
                _render_core(extra=[f"node.egress.endpoint={endpoint}"])

    def test_node_egress_reaches_adxlet_with_defaults(self):
        core, pod, deployment = self._node_deployment(
            _render_core(extra_json=['node.egress={"internal_endpoints":["10.0.0.5:9000"]}'])
        )
        self.assertFalse(any(v["name"] == "egress-ca" for v in pod["volumes"]))
        self.assertEqual(self._sandboxd_network(core)["selective_egress_port"], 19004)
        egress_config = deployment["services"][0]["config"]["egress"]
        self.assertEqual(egress_config["endpoint"], "0.0.0.0:19004")
        self.assertNotIn("sandbox_cidr", egress_config)
        self.assertEqual(egress_config["internal_endpoints"], ["10.0.0.5:9000"])
        self.assertEqual(self._sandboxd_network(core)["trusted_local_endpoints"], ["${ADX_NODE_HOST}:17002"])
        files = next(d["data"] for d in core.values() if "config.toml" in d.get("data", {}))
        namespace = {"__name__": "node_start"}
        source = (CORE_CHART / "files/node/start.py").read_text()
        with patch.object(Path, "read_text", return_value='{"node":{"dns_address":"10.0.0.53"}}'):
            exec(compile(source, "node-start.py", "exec"), namespace)
        with tempfile.TemporaryDirectory() as directory, patch.dict("os.environ", POD_IP="10.1.2.3"):
            root = Path(directory)
            namespace.update(BOOTSTRAP=root, W=root, R=root / "sandboxd")
            for name in ("config.toml", "registry.json", "oss.json", "oss_auths.json", "resolv.conf"):
                (root / name).write_text(files.get(name, ""))
            prepare_config = namespace.get("prepare_sandboxd_config")
            self.assertTrue(callable(prepare_config), "node/start.py must define prepare_sandboxd_config")
            prepare_config()
            network = tomllib.loads((root / "sandboxd/config.toml").read_text())["plugin"]["network"]
            self.assertEqual(network["trusted_local_endpoints"], ["10.1.2.3:17002"])

    def _node_start_namespace(self, node_config):
        namespace = {"__name__": "node_start"}
        source = (CORE_CHART / "files/node/start.py").read_text()
        with patch.object(Path, "read_text", return_value=json.dumps({"node": node_config})):
            exec(compile(source, "node-start.py", "exec"), namespace)
        return namespace

    def test_rp_filter_is_relaxed_only_when_node_egress_is_enabled(self):
        for node_config, enabled in (({}, False), ({"egress": {}}, True)):
            with self.subTest(enabled=enabled):
                namespace = self._node_start_namespace(node_config)
                with tempfile.TemporaryDirectory() as directory:
                    root = Path(directory)
                    for name in ("all", "default", "sandbox1", "tap.1", "eth0"):
                        path = root / name
                        path.mkdir()
                        (path / "rp_filter").write_text("1\n")
                    namespace["relax_node_rp_filter"](root)
                    namespace["relax_sandbox_rp_filter"](root)
                    expected = "0\n" if enabled else "1\n"
                    for name in ("all", "default", "sandbox1", "tap.1"):
                        self.assertEqual((root / name / "rp_filter").read_text(), expected)
                    self.assertEqual((root / "eth0" / "rp_filter").read_text(), "1\n")
                    if not enabled:
                        (root / "default" / "rp_filter").chmod(0o444)
                        namespace["relax_node_rp_filter"](root)
                        namespace["relax_sandbox_rp_filter"](root)

    def test_node_egress_standalone_splits_node_and_relay_configuration(self):
        egress = (
            '{"control_socket":"/work/proxy/custom-egress.sock",'
            '"head_read_timeout_seconds":20,'
            '"internal_endpoints":["10.0.0.5:9000","10.0.0.6:9000"]}'
        )
        core, pod, deployment = self._node_deployment(
            _render_core(extra=["node.mode=standalone"], extra_json=[f"node.egress={egress}"])
        )
        self.assertFalse(any(v["name"] == "egress-ca" for v in pod["volumes"]))
        services = {service["role"]: service for service in deployment["services"]}
        self.assertEqual(set(services), {"adxlet", "relay"})
        node_egress = services["adxlet"]["config"]["egress"]
        self.assertEqual(services["adxlet"]["env"], {})
        self.assertEqual(
            node_egress,
            {"control_socket": "/work/proxy/custom-egress.sock"},
        )
        relay_env = services["relay"]["env"]
        self.assertEqual(relay_env["ADX_EGRESS_ENDPOINT"], "0.0.0.0:19004")
        self.assertEqual(
            relay_env["ADX_EGRESS_CONTROL_SOCKET"], "/work/proxy/custom-egress.sock"
        )
        self.assertEqual(relay_env["ADX_EGRESS_HEAD_READ_TIMEOUT_SECONDS"], "20")
        self.assertEqual(
            relay_env["ADX_EGRESS_INTERNAL_ENDPOINTS"], "10.0.0.5:9000,10.0.0.6:9000"
        )
        self.assertEqual(
            self._sandboxd_network(core)["selective_egress_port"], 19004
        )

    def test_default_render_has_no_egress_and_no_ca_secret(self):
        core, pod, deployment = self._node_deployment(_render_core())
        network = self._sandboxd_network(core)
        self.assertEqual(network["nat_backend"], "iptables")
        self.assertNotIn("selective_egress_port", network)
        self.assertNotIn("trusted_local_endpoints", network)
        self.assertNotIn("egress", deployment["services"][0]["config"])
        self.assertFalse(any(v["name"] == "egress-ca" for v in pod["volumes"]))

    def test_host_modules_mount_exists_only_when_node_egress_is_enabled(self):
        for mode in ("embedded", "standalone"):
            with self.subTest(mode=mode, egress=False):
                _, pod, _ = self._node_deployment(_render_core(extra=[f"node.mode={mode}"]))
                self.assertFalse(any(v["name"] == "host-modules" for v in pod["volumes"]))
                container = pod["containers"][0]
                self.assertFalse(
                    any(m["name"] == "host-modules" for m in container["volumeMounts"])
                )
            with self.subTest(mode=mode, egress=True):
                _, pod, _ = self._node_deployment(
                    _render_core(
                        extra=[f"node.mode={mode}", "node.egress.endpoint=0.0.0.0:19004"]
                    )
                )
                volume = next(v for v in pod["volumes"] if v["name"] == "host-modules")
                self.assertEqual(volume["hostPath"], {"path": "/lib/modules", "type": "Directory"})
                container = pod["containers"][0]
                mount = next(
                    m for m in container["volumeMounts"] if m["name"] == "host-modules"
                )
                self.assertEqual(mount["mountPath"], "/lib/modules")
                self.assertTrue(mount["readOnly"])
