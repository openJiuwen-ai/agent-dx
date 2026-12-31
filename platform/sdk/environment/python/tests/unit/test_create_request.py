"""Create-request contracts at the ADX HTTP boundary."""

import inspect
import json
import unittest
from unittest.mock import patch

import httpx
from adx_environment import (
    ConnectionConfig,
    DNSPolicy,
    DNSRule,
    NetworkPolicy,
    NetworkRule,
    PortRange,
    Environment,
    LocalRootfs,
    TrafficPolicy,
)
from adx_environment._transport import EnvironmentError as SDKEnvironmentError


class CreateRequestTests(unittest.TestCase):
    def test_create_rebuilds_required_capabilities_on_retry(self):
        from adx_environment._transport import EnvironmentClient

        attempts = []

        def answer(request):
            attempts.append(request)
            if len(attempts) == 1:
                raise httpx.ConnectError("reconnect", request=request)
            return httpx.Response(200, json=self.create_response)

        http = httpx.Client(transport=httpx.MockTransport(answer))
        self.addCleanup(http.close)
        self.pool_factory.side_effect = None
        self.pool_factory.return_value = http
        client = EnvironmentClient(connection=self.connection)
        self.addCleanup(client.close)
        with patch("adx_environment._transport.time.sleep"):
            client.create_info({"access": {"inlinePolicy": {}}, "readinessProbe": {"port": 80}})
        self.assertEqual(len(attempts), 2)
        self.assertEqual(attempts[0].headers["x-request-id"], attempts[1].headers["x-request-id"])
        for attempt in attempts:
            self.assertEqual(set(attempt.headers["x-adx-required-capabilities"].split(",")),
                             {"inline-access-v1", "workload-probes-v1"})
        client.create_info({"image": "image"})
        self.assertNotIn("x-adx-required-capabilities", attempts[-1].headers)

    def test_lifecycle_capability_is_required_on_the_write(self):
        self.capabilities = ["lifecycle-hooks-v1"]
        hooks = {"pre_pause": {"exec": {"command": ["/app/pre.sh"]}, "timeout_seconds": 10}}
        for options in (
            {"lifecycle_hooks": hooks},
            {"termination_grace_period_seconds": 30},
            {"lifecycle_hooks": hooks, "termination_grace_period_seconds": 30},
        ):
            with self.subTest(options=options):
                self.capture_create(**options)
                self.assertEqual(self.exchanges[-2].headers.get("x-adx-required-capabilities"),
                                 "lifecycle-hooks-v1")
                self.assertNotIn("x-adx-required-capabilities", self.exchanges[-1].headers)

    def test_sandboxd_start_options_reach_http_without_changing_defaults(self):
        import adx_environment as sdk
        default_body = self.capture_create()
        self.assertNotIn("preferImagePath", default_body)
        self.assertNotIn("processUser", default_body)
        for prefer, uid, gid in ((True, 1001, 1002), (False, 0, 0)):
            body = self.capture_create(
                prefer_image_path=prefer, process_user=sdk.ProcessUser(uid=uid, gid=gid),
                env={"PATH": "/caller/bin"},
            )
            self.assertEqual(body["preferImagePath"], prefer)
            self.assertEqual(body["processUser"], {"uid": uid, "gid": gid})
            self.assertEqual(body["env"]["PATH"], "/caller/bin")
            self.assertNotIn("user", body)
            self.assertNotIn("group", body)

    def test_invalid_sandboxd_start_options_never_open_transport(self):
        import adx_environment as sdk
        for value in (1, "true", []):
            with self.subTest(value=value), self.assertRaises(TypeError):
                Environment(image="image", prefer_image_path=value, connection=self.connection)
        with self.assertRaises(TypeError):
            Environment(image="image", process_user={"uid": 0, "gid": 0}, connection=self.connection)
        with self.assertRaises(ValueError):
            Environment(image="image", user="1001", group="1002",
                        process_user=sdk.ProcessUser(uid=0, gid=0), connection=self.connection)
        for uid, gid in ((-1, 0), (0, 4294967295), (True, 0), (0, "1")):
            with self.subTest(uid=uid, gid=gid), self.assertRaises(ValueError):
                sdk.ProcessUser(uid=uid, gid=gid)
        self.assert_no_transport_setup()

    def test_local_rootfs_sends_node_path_and_preserves_environment(self):
        with Environment(
            rootfs=LocalRootfs(path="/var/lib/agentos/images/tools/rootfs"),
            runtime="runsc", rootfs_readonly=True, env={"IMAGE_VALUE": "prepared"},
            detached=True, connection=self.connection,
        ):
            pass
        body = json.loads(self.exchanges[0].content)
        self.assertEqual(body["rootfs"], {
            "runtime": "runsc", "type": "local",
            "path": "/var/lib/agentos/images/tools/rootfs", "readonly": True,
        })
        self.assertEqual(body["env"], {"IMAGE_VALUE": "prepared"})
        self.assertNotIn("image", body)
        self.assertNotIn("inheritEntrypoint", body)

    def test_local_rootfs_rejects_image_and_snapshot_before_transport(self):
        for options in ({"image": "tools:v1"}, {"snapshot_id": "snapshot"}):
            with self.subTest(options=options), self.assertRaises(ValueError):
                Environment(rootfs=LocalRootfs("/node/rootfs"), connection=self.connection, **options)
        self.assert_no_transport_setup()

    def test_local_rootfs_requires_external_entrypoint_resolution(self):
        with self.assertRaises(ValueError):
            Environment(rootfs=LocalRootfs("/node/rootfs"), inherit_entrypoint=True,
                        connection=self.connection)
        self.assert_no_transport_setup()

    def test_local_rootfs_path_is_a_node_absolute_path(self):
        for value in ("", "relative/rootfs", None, 12, "/node/\x00rootfs", "/node/../rootfs",
                      "/node/./rootfs", "/node/\nrootfs", "/node/\x85rootfs"):
            with self.subTest(path=value), self.assertRaises((ValueError, TypeError)):
                LocalRootfs(value)

    def test_explicit_forever_retention_and_typed_actions(self):
        import adx_environment as sdk
        for name in ("RetentionPolicy", "IdleAction", "CheckpointStorage"):
            self.assertTrue(hasattr(sdk, name), name)
        body = self.capture_create(
            idle_timeout=30,
            idle_action=sdk.IdleAction.PAUSE,
            pause_policy=sdk.PausePolicy(retention=sdk.RetentionPolicy.forever(), storage=sdk.CheckpointStorage.SHARED),
        )
        self.assertNotIn("autoResume", body)
        self.assertEqual(body["pauseOptions"]["retention"], {"kind": "forever"})

    def create_tunneled_environment(self):
        return Environment(
            image="adx-contract-fixture:1",
            name="shared",
            detached=True,
            upstream="http://127.0.0.1:9000",
            tunnel_http_timeout_seconds=3600,
            connection=self.connection,
        )

    def test_tunnel_http_timeout_is_rejected_before_create_if_unsupported(self):
        self.capabilities = ["workload-probes-v1"]
        with self.assertRaisesRegex(SDKEnvironmentError, "does not support tunnel HTTP timeouts"):
            self.create_tunneled_environment()
        self.assertEqual(
            [(request.method, request.url.path) for request in self.exchanges],
            [("GET", "/api/environment/v1/capabilities")],
        )

    def test_tunnel_http_timeout_requires_confirmation_and_preserves_ownership(self):
        self.capabilities = ["tunnel-http-timeout-v1"]
        capability = ("GET", "/api/environment/v1/capabilities")
        create = ("POST", "/api/environment/v1/environments")
        delete = ("DELETE", "/api/environment/v1/environments/create-contract")
        for confirmed, newly_created, expected in (
            (3600, True, [capability, create]),
            (None, True, [capability, create, delete]),
            (600, False, [capability, create]),
        ):
            with self.subTest(confirmed=confirmed, newly_created=newly_created):
                self.create_response["newlyCreated"] = newly_created
                self.create_response["tunnel"] = (
                    {} if confirmed is None else {"httpTimeoutSeconds": confirmed}
                )
                start = len(self.exchanges)
                with patch("adx_environment.tunnel_client.TunnelClient") as client:
                    client.return_value.start.return_value = True
                    if confirmed == 3600:
                        with self.create_tunneled_environment():
                            self.assertEqual(client.call_args.kwargs["http_timeout_seconds"], 3600)
                    else:
                        with self.assertRaisesRegex(RuntimeError, "did not confirm"):
                            self.create_tunneled_environment()
                        client.assert_not_called()
                exchanges = self.exchanges[start:]
                self.assertEqual([(request.method, request.url.path) for request in exchanges], expected)
                body = json.loads(exchanges[1].content)
                self.assertEqual(body["tunnel"]["httpTimeoutSeconds"], 3600)
                self.assertNotIn("ADX_TUNNEL_HTTP_TIMEOUT", body.get("env", {}))

    def create_concurrency_environment(self):
        return Environment(
            image="adx-contract-fixture:1",
            name="shared",
            detached=True,
            upstream="http://127.0.0.1:9000",
            tunnel_max_inflight=32,
            connection=self.connection,
        )

    def test_tunnel_max_inflight_is_rejected_before_create_if_unsupported(self):
        self.capabilities = ["workload-probes-v1"]
        with self.assertRaisesRegex(SDKEnvironmentError, "does not support tunnel concurrency"):
            self.create_concurrency_environment()
        self.assertEqual(
            [(request.method, request.url.path) for request in self.exchanges],
            [("GET", "/api/environment/v1/capabilities")],
        )

    def test_tunnel_max_inflight_requires_confirmation_and_preserves_ownership(self):
        self.capabilities = ["tunnel-concurrency-v1"]
        capability = ("GET", "/api/environment/v1/capabilities")
        create = ("POST", "/api/environment/v1/environments")
        delete = ("DELETE", "/api/environment/v1/environments/create-contract")
        for confirmed, newly_created, expected in (
            (32, True, [capability, create]),
            (None, True, [capability, create, delete]),
            (16, False, [capability, create]),
        ):
            with self.subTest(confirmed=confirmed, newly_created=newly_created):
                self.create_response["newlyCreated"] = newly_created
                self.create_response["tunnel"] = (
                    {} if confirmed is None else {"maxInflight": confirmed}
                )
                start = len(self.exchanges)
                with patch("adx_environment.tunnel_client.TunnelClient") as client:
                    client.return_value.start.return_value = True
                    if confirmed == 32:
                        with self.create_concurrency_environment():
                            self.assertEqual(client.call_args.kwargs["max_inflight"], 32)
                    else:
                        with self.assertRaisesRegex(RuntimeError, "did not confirm"):
                            self.create_concurrency_environment()
                        client.assert_not_called()
                exchanges = self.exchanges[start:]
                self.assertEqual([(request.method, request.url.path) for request in exchanges], expected)
                body = json.loads(exchanges[1].content)
                self.assertEqual(body["tunnel"]["maxInflight"], 32)
                self.assertNotIn("ADX_TUNNEL_MAX_INFLIGHT", body.get("env", {}))

    def test_omitted_tunnel_concurrency_uses_persisted_setting(self):
        for confirmed in (None, 16, 32, 64):
            with self.subTest(confirmed=confirmed):
                self.create_response["tunnel"] = {} if confirmed is None else {"maxInflight": confirmed}
                with patch("adx_environment.tunnel_client.TunnelClient") as client:
                    client.return_value.start.return_value = True
                    with Environment(image="image", upstream="localhost:9000", detached=True,
                                     connection=self.connection):
                        self.assertEqual(client.call_args.kwargs["max_inflight"], confirmed or 32)

    def test_create_rollback_delete_uses_configured_termination_grace(self):
        self.capabilities = ["lifecycle-hooks-v1"]
        self.create_response["newlyCreated"] = True
        self.create_response["tunnel"] = {}
        with patch("adx_environment.tunnel_client.TunnelClient") as tunnel:
            tunnel.return_value.start.return_value = False
            with self.assertRaisesRegex(RuntimeError, "TunnelClient connection timeout"):
                Environment(
                    image="image", upstream="localhost:9000", detached=True,
                    termination_grace_period_seconds=300, connection=self.connection,
                )
        deletes = []
        for request in self.exchanges:
            if request.method != "DELETE":
                continue
            if request.url.path != "/api/environment/v1/environments/create-contract":
                continue
            deletes.append(request)
        self.assertEqual(len(deletes), 1)
        self.assertGreaterEqual(deletes[0].extensions["timeout"]["read"], 300)

    def test_invalid_tunnel_concurrency_never_opens_transport(self):
        for value in (0, -1, 65, 1024, True, 1.5, "32"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                Environment(image="image", upstream="localhost:9000", tunnel_max_inflight=value,
                            connection=self.connection)
        with self.assertRaisesRegex(ValueError, "requires upstream"):
            Environment(image="image", tunnel_max_inflight=32, connection=self.connection)
        with self.assertRaisesRegex(ValueError, "snapshot_id"):
            Environment(snapshot_id="saved", upstream="localhost:9000", tunnel_max_inflight=32,
                        connection=self.connection)
        self.assert_no_transport_setup()

    def setUp(self):
        self.exchanges = []
        self.capabilities = []
        self.create_response = {"environmentId": "create-contract", "status": "running"}
        self.http_clients = []
        self.connection = ConnectionConfig(server_address="create.adx.test:7443", token="fixture-token")
        self.pool_patch = patch(
            "adx_environment._transport.acquire_shared_http_client",
            side_effect=self.open_http_client,
        )
        self.pool_factory = self.pool_patch.start()
        self.addCleanup(self.pool_patch.stop)
        self.addCleanup(self.close_http_clients)

    def close_http_clients(self):
        for client in self.http_clients:
            client.close()

    def open_http_client(self, *_args):
        client = httpx.Client(transport=httpx.MockTransport(self.answer_gateway_request))
        self.http_clients.append(client)
        return client

    def answer_gateway_request(self, request):
        self.exchanges.append(request)
        if request.method == "GET" and request.url.path == "/api/environment/v1/capabilities":
            return httpx.Response(200, json={"capabilities": self.capabilities})
        if request.method == "DELETE" and request.url.path == "/api/environment/v1/environments/create-contract":
            return httpx.Response(200, json={})
        if request.method == "POST" and request.url.path == "/api/environment/v1/environments":
            final_event = json.dumps(self.create_response)
            return httpx.Response(
                200,
                headers={"Content-Type": "text/event-stream"},
                text=f"event: final\ndata: {final_event}\n\n",
            )
        if request.method == "POST" and request.url.path == "/direct/create-contract/invoke":
            self.assertEqual(json.loads(request.content)["action"], "process.list")
            return httpx.Response(200, json={"processes": []})
        raise AssertionError(f"Unexpected gateway request: {request.method} {request.url}")

    def capture_create(self, **options):
        start = len(self.exchanges)
        with Environment(
            image="adx-contract-fixture:1", detached=True, connection=self.connection, **options
        ) as environment:
            self.assertEqual(environment.commands.list(), [])
        exchanged = self.exchanges[start:]
        expected = []
        if options.get("lifecycle_hooks") is not None or options.get(
            "termination_grace_period_seconds", 0
        ) > 0:
            expected.append(("GET", "/api/environment/v1/capabilities"))
        expected.extend(
            [("POST", "/api/environment/v1/environments"), ("POST", "/direct/create-contract/invoke")]
        )
        self.assertEqual(
            [(request.method, request.url.path) for request in exchanged],
            expected,
        )
        for request in exchanged:
            if request.method == "POST" and request.url.path.endswith("/environments"):
                return json.loads(request.content)
        raise AssertionError("create request missing")

    def assert_no_transport_setup(self):
        self.pool_factory.assert_not_called()
        self.assertEqual(self.exchanges, [])

    def test_tool_identity_reaches_create_and_is_optional(self):
        for runtime in ("conch", "runsc"):
            body = self.capture_create(runtime=runtime, user="1001", group="1002")
            self.assertEqual((body["user"], body["group"]), ("1001", "1002"))
        body = self.capture_create()
        self.assertNotIn("user", body)
        self.assertNotIn("group", body)

    def test_invalid_or_incomplete_tool_identity_never_opens_transport(self):
        for options in ({"user": "1001"}, {"group": "1002"},
                        {"user": "", "group": "1002"},
                        {"user": "a:b", "group": "1002"},
                        {"user": "4294967295", "group": "1002"}):
            with self.subTest(options=options), self.assertRaises(ValueError):
                Environment(image="tools:1", connection=self.connection, **options)
        self.assert_no_transport_setup()

    def test_omitted_options_inherit_cluster_defaults(self):
        body = self.capture_create()
        self.assertTrue({"network", "xpu", "storageMb", "extra_config"}.isdisjoint(body))
        self.assertEqual(body["storage_limit_mb"], 0)
        parameters = inspect.signature(Environment).parameters
        for option in ("network", "xpu", "storage_mb"):
            with self.subTest(option=option):
                self.assertIsNone(parameters[option].default)
        self.assertEqual(parameters["storage_limit_mb"].default, 0)

    def test_legacy_policies_keep_runtime_options_in_a_separate_field(self):
        cases = (
            ("empty", NetworkPolicy(), None),
            ("blocked", NetworkPolicy.block(), {"blockNetwork": True}),
            (
                "dns",
                NetworkPolicy.deny_dns("Artifacts.ADX.EXAMPLE.", "*.Artifacts.ADX.example", "artifacts.adx.example"),
                {"dnsBlacklist": ["artifacts.adx.example", "*.artifacts.adx.example"]},
            ),
        )
        runtime_options = {"overlayMode": "session"}
        for label, policy, expected in cases:
            with self.subTest(policy=label):
                body = self.capture_create(network=policy, extra_config=runtime_options)
                self.assertEqual(body.get("network"), expected)
                if expected is None:
                    self.assertNotIn("network", body)
                self.assertEqual(body["extra_config"], runtime_options)
                self.assertEqual(runtime_options, {"overlayMode": "session"})

    def test_allowlist_encodes_ordered_peer_and_port_selectors(self):
        inputs = (
            {"cidr": "198.51.100.7", "protocol": "tcp", "port_range": 3478, "priority": 17},
            {"domain": "CAFÉ.ADX.EXAMPLE.", "protocol": "tcp", "port_range": PortRange(8443, 8445)},
            {"protocol": "udp", "port_range": 123},
        )
        policy = NetworkPolicy.allowlist(tuple(NetworkRule(**options) for options in inputs))
        network = self.capture_create(network=policy)["network"]
        self.assertEqual(set(network), {"schemaVersion", "traffic"})
        self.assertEqual(network["schemaVersion"], 2)
        traffic = network["traffic"]
        self.assertEqual(
            (traffic["ingressDefaultAction"], traffic["egressDefaultAction"], traffic["mode"]),
            ("allow", "deny", "stateful"),
        )
        expected_peers = (
            {"cidr": "198.51.100.7/32", "portRange": {"first": 3478, "last": 3478}},
            {"domain": "xn--caf-dma.adx.example", "portRange": {"first": 8443, "last": 8445}},
            {"portRange": {"first": 123, "last": 123}},
        )
        self.assertEqual(len(traffic["rules"]), len(inputs))
        for options, expected_peer, encoded in zip(inputs, expected_peers, traffic["rules"]):
            with self.subTest(selector=options):
                self.assertEqual(set(encoded), {"action", "direction", "protocol", "priority", "peer"})
                self.assertEqual(
                    (encoded["action"], encoded["direction"], encoded["protocol"], encoded["priority"]),
                    ("allow", "egress", options["protocol"], options.get("priority", 100)),
                )
                self.assertEqual(encoded["peer"], expected_peer)

    def test_explicit_traffic_and_dns_sections_travel_in_one_create_request(self):
        policy = NetworkPolicy(
            traffic=TrafficPolicy(
                mode="stateless",
                ingress_default_action="deny",
                egress_default_action="allow",
                rules=[
                    NetworkRule(
                        cidr="203.0.113.29/27",
                        direction="ingress",
                        action="deny",
                        protocol="tcp",
                        priority=255,
                        environment_port_range=PortRange(9020, 9030),
                    )
                ],
            ),
            dns=DNSPolicy(rules=[DNSRule("*.Cache.ADX.EXAMPLE.", action="allow")], default_action="deny"),
        )
        encoded = self.capture_create(network=policy)["network"]
        self.assertEqual(set(encoded), {"schemaVersion", "traffic", "dns"})
        self.assertEqual(encoded["schemaVersion"], 2)
        traffic = encoded["traffic"]
        self.assertEqual(
            (traffic["mode"], traffic["ingressDefaultAction"], traffic["egressDefaultAction"]),
            ("stateless", "deny", "allow"),
        )
        self.assertEqual(len(traffic["rules"]), 1)
        rule = traffic["rules"][0]
        self.assertEqual(
            (rule["direction"], rule["action"], rule["protocol"], rule["priority"]),
            ("ingress", "deny", "tcp", 255),
        )
        self.assertEqual(rule["peer"], {"cidr": "203.0.113.0/27"})
        self.assertEqual(rule["environmentPortRange"], {"first": 9020, "last": 9030})
        self.assertEqual(encoded["dns"]["defaultAction"], "deny")
        self.assertEqual(encoded["dns"]["rules"], [{"pattern": "*.cache.adx.example", "action": "allow"}])

    def test_invalid_policy_models_fail_before_opening_a_client(self):
        cases = (
            (PortRange, (0,), {}, ValueError),
            (PortRange, (65536,), {}, ValueError),
            (PortRange, (True,), {}, TypeError),
            (PortRange, (51, 50), {}, ValueError),
            (NetworkRule, (), {"cidr": "2001:db8:1::/48"}, ValueError),
            (NetworkRule, (), {"cidr": "192.0.2.0/24", "domain": "api.adx.example"}, ValueError),
            (NetworkRule, (), {"domain": "*.adx.example", "direction": "both"}, ValueError),
            (NetworkRule, (), {"protocol": "any", "port_range": 8443}, ValueError),
            (NetworkRule, (), {"priority": 4294967295}, ValueError),
            (TrafficPolicy, (), {"rules": [NetworkRule()] * 257}, ValueError),
            (NetworkPolicy, (), {"block_network": True, "traffic": TrafficPolicy()}, ValueError),
            (NetworkPolicy, (), {"block_network": "enabled"}, TypeError),
            (NetworkPolicy, (), {"dns_blacklist": "api.adx.example"}, TypeError),
            (NetworkPolicy, (), {"block_network": True, "dns_blacklist": ("api.adx.example",)}, ValueError),
            (NetworkPolicy.allowlist, ([],), {}, ValueError),
            (NetworkPolicy.deny_dns, (), {}, ValueError),
        )
        for constructor, arguments, keywords, error_type in cases:
            with self.subTest(model=constructor.__name__, arguments=arguments, keywords=keywords):
                with self.assertRaises(error_type):
                    self.capture_create(network=constructor(*arguments, **keywords))
        self.assert_no_transport_setup()

    def test_malformed_dns_patterns_never_reach_the_gateway(self):
        for pattern in ("api.*", "api..adx.example", "api.adx.example.."):
            with self.subTest(pattern=pattern), self.assertRaises(ValueError):
                self.capture_create(network=NetworkPolicy.deny_dns(pattern))
        self.assert_no_transport_setup()

    def test_create_requires_a_typed_network_policy(self):
        with self.assertRaisesRegex(TypeError, "NetworkPolicy"):
            self.capture_create(network={"blockNetwork": True})
        self.assert_no_transport_setup()

    def test_accelerator_requests_preserve_spelling_and_runtime_selection(self):
        for request in ("GPU:A30:3", "GPU::4", "npu:ascend910b4:1"):
            with self.subTest(request=request):
                body = self.capture_create(xpu=request, runtime="runc")
                self.assertEqual((body["xpu"], body["rootfs"]["runtime"]), (request, "runc"))

    def test_invalid_accelerator_requests_fail_before_transport_setup(self):
        malformed = {
            "exactly three fields": ("", "gpu:a30", "gpu:a30:3:0", ":a30:3", "gpu:a30:", "gpu:a30:3,gpu:a30:4"),
            "positive integer": ("gpu:a30:0", "gpu:a30:-3", "gpu:a30:2.5"),
            "unsupported xpu type": ("tpu:v4:2",),
            "whitespace": (" gpu:a30:3",),
        }
        for diagnostic, requests in malformed.items():
            for request in requests:
                with self.subTest(request=request), self.assertRaisesRegex(ValueError, diagnostic):
                    self.capture_create(xpu=request)
        with self.assertRaisesRegex(TypeError, "string or None"):
            self.capture_create(xpu=3)
        self.assert_no_transport_setup()

    def test_storage_capacity_and_ceiling_have_distinct_wire_fields(self):
        cases = (
            ({"storage_mb": 8192}, (8192, 0)),
            ({"storage_mb": 8192, "storage_limit_mb": 12288}, (8192, 12288)),
            ({"storage_mb": 8192, "storage_limit_mb": 8192}, (8192, 8192)),
            ({"storage_mb": 8192, "storage_limit_mb": 4096}, (8192, 4096)),
            ({"storage_limit_mb": 12288}, (None, 12288)),
        )
        for options, expected in cases:
            with self.subTest(options=options):
                body = self.capture_create(**options)
                self.assertEqual((body.get("storageMb"), body["storage_limit_mb"]), expected)
                self.assertNotIn("storage_mb", body)
                self.assertNotIn("storageLimitMb", body)

    def test_invalid_storage_options_fail_before_transport_setup(self):
        cases = (
            ({"storage_mb": True}, TypeError),
            ({"storage_mb": "8192"}, TypeError),
            ({"storage_mb": 0}, ValueError),
            ({"storage_mb": -8192}, ValueError),
            ({"storage_limit_mb": True}, TypeError),
            ({"storage_limit_mb": "8192"}, TypeError),
            ({"storage_limit_mb": -8192}, ValueError),
        )
        for options, error_type in cases:
            with self.subTest(options=options), self.assertRaises(error_type):
                self.capture_create(**options)
        self.assert_no_transport_setup()

    def test_idle_pause_with_shared_storage_is_preserved(self):
        from adx_environment import PausePolicy, RetentionPolicy, IdleAction, CheckpointStorage
        body = self.capture_create(idle_timeout=30, idle_action=IdleAction.PAUSE,
                                   pause_policy=PausePolicy(retention=RetentionPolicy.for_seconds(3600),
                                       timeout_seconds=120, storage=CheckpointStorage.SHARED))
        self.assertEqual(body["idleAction"], "pause")
        self.assertNotIn("autoResume", body)
        self.assertEqual(body["pauseOptions"], {
            "retention": {"kind": "ttl", "ttlSeconds": 3600}, "timeoutSeconds": 120, "storage": "shared"})

    def test_invalid_idle_pause_options_do_not_open_transport(self):
        from adx_environment import PausePolicy, IdleAction
        for options in ({"idle_action": "missing"}, {"idle_action": IdleAction.PAUSE, "idle_timeout": 0},
                        {"auto_resume": 1}, {"pause_policy": {"storage": "shared"}}):
            with self.subTest(options=options), self.assertRaises((ValueError, TypeError)):
                Environment(image="fixture", connection=self.connection, **options)
        self.assert_no_transport_setup()
        for options in ({"retention": 0}, {"timeout_seconds": 3601}, {"storage": "missing"}):
            with self.subTest(options=options), self.assertRaises((ValueError, TypeError)):
                PausePolicy(**options)

    def test_lifecycle_hooks_and_termination_grace_are_validated_and_encoded(self):
        from adx_environment import LifecycleHook, LifecycleHooks
        self.capabilities = ["lifecycle-hooks-v1"]
        body = self.capture_create(
            lifecycle_hooks={
                "pre_pause": {"exec": {"command": ["/app/pre.sh"]}, "timeout_seconds": 10},
                "post_resume": {"exec": {"command": ["/app/post.sh", "--ready"]}, "timeout_seconds": 5},
            },
            termination_grace_period_seconds=30,
        )
        self.assertEqual(
            body["lifecycleHooks"],
            {
                "prePause": {"exec": {"command": ["/app/pre.sh"]}, "timeoutSeconds": 10},
                "postResume": {"exec": {"command": ["/app/post.sh", "--ready"]}, "timeoutSeconds": 5},
            },
        )
        self.assertEqual(body["terminationGracePeriodSeconds"], 30)
        typed = self.capture_create(
            lifecycle_hooks=LifecycleHooks(
                pre_pause=LifecycleHook(command=["/app/pre.sh"], timeout_seconds=3),
                post_resume={"exec": {"command": ["/app/post.sh"]}, "timeout_seconds": 4},
            )
        )
        self.assertEqual(typed["lifecycleHooks"]["prePause"]["timeoutSeconds"], 3)
        self.assertEqual(typed["lifecycleHooks"]["postResume"]["timeoutSeconds"], 4)
        self.assertNotIn("terminationGracePeriodSeconds", typed)
        self.assertNotIn("lifecycleHooks", self.capture_create())
        self.pool_factory.reset_mock()
        exchanges_before = len(self.exchanges)
        with self.assertRaises(ValueError):
            LifecycleHooks(
                pre_pause=LifecycleHook(command=["/" + "a" * 16383], timeout_seconds=1),
                post_resume=LifecycleHook(command=["/" + "b" * 16383], timeout_seconds=1),
            )
        LifecycleHooks(
            pre_pause=LifecycleHook(command=["/" + "中" * 5460], timeout_seconds=1)
        )
        with self.assertRaises(ValueError):
            LifecycleHooks(
                pre_pause=LifecycleHook(command=['"' * 16383], timeout_seconds=1)
            )
        for kwargs, error in (
            ({"termination_grace_period_seconds": -1}, ValueError),
            ({"termination_grace_period_seconds": 3601}, ValueError),
            ({"termination_grace_period_seconds": True}, ValueError),
            ({"lifecycle_hooks": {"pre_pause": {"exec": {"command": []}, "timeout_seconds": 1}}}, ValueError),
            ({"lifecycle_hooks": {"pre_pause": {"exec": {"command": ["/h"]}, "timeout_seconds": 0}}}, ValueError),
            ({"lifecycle_hooks": {"pre_pause": {"exec": {"command": ["/h"]}, "timeout_seconds": 3601}}}, ValueError),
            ({"lifecycle_hooks": {"pre_pause": {"http_get": {"port": 80}, "timeout_seconds": 1}}}, ValueError),
            ({"lifecycle_hooks": {"unknown": {"exec": {"command": ["/h"]}, "timeout_seconds": 1}}}, ValueError),
            (
                {
                    "lifecycle_hooks": {
                        "pre_pause": {
                            "exec": {"command": ["/h"], "extra": 1},
                            "timeout_seconds": 1,
                        }
                    }
                },
                ValueError,
            ),
            ({"lifecycle_hooks": {
                "pre_pause": {"exec": {"command": ["/" + "a" * 16383]}, "timeout_seconds": 1},
                "post_resume": {"exec": {"command": ["/" + "b" * 16383]}, "timeout_seconds": 1},
            }}, ValueError),
        ):
            with self.subTest(kwargs=kwargs), self.assertRaises(error):
                Environment(image="fixture", connection=self.connection, **kwargs)
        self.pool_factory.assert_not_called()
        self.assertEqual(len(self.exchanges), exchanges_before)

    def test_lifecycle_hooks_require_server_capability_before_create(self):
        self.capabilities = []
        for kwargs in (
            {
                "lifecycle_hooks": {
                    "pre_pause": {"exec": {"command": ["/h"]}, "timeout_seconds": 1}
                }
            },
            {"termination_grace_period_seconds": 1},
        ):
            with self.subTest(kwargs=kwargs):
                start = len(self.exchanges)
                with self.assertRaisesRegex(
                    SDKEnvironmentError, "does not support lifecycle hooks"
                ):
                    Environment(image="fixture", connection=self.connection, **kwargs)
                self.assertEqual(
                    [(request.method, request.url.path) for request in self.exchanges[start:]],
                    [("GET", "/api/environment/v1/capabilities")],
                )
