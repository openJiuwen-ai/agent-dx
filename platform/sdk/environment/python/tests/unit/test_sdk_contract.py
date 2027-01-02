import asyncio
import inspect
import unittest
from unittest.mock import patch

import adx_environment
import httpx
from adx_environment import (
    ConnectionConfig,
    DataPlaneSecurityPolicy,
    PortForwarding,
    S3Config,
    Environment,
)
from adx_environment._transport import EnvironmentClient, EnvironmentHTTPError
from adx_environment.commands import (
    CommandConflict,
    CommandExpired,
    CommandHandle,
    CommandNotFound,
    Commands,
    CommandSubmissionError,
    ResourceExhausted,
)
from adx_environment.shell import Shells
from adx_environment.shell.shell import Shell


class _FakeClient:
    created = []
    token = "environment-token"

    def __init__(self, *, connection=None):
        self.calls = []
        self.closed = False
        self.direct_enabled = True
        self.connection = connection

    def create_info(self, body):
        type(self).created.append(dict(body))
        return {"environmentId": "environment-1", "status": "running"}

    def set_direct_enabled(self, enabled):
        self.direct_enabled = enabled

    def invoke(self, environment_id, action, args, **_kwargs):
        self.calls.append((environment_id, action, args))
        if action == "process.capabilities":
            return {
                "protocol_version": 1,
                "capabilities": [
                    "stable-command-id",
                    "recoverable-command-result",
                    "multiplexed-command-watch",
                ],
            }
        if action == "process.exec":
            return {"stdout": "", "stderr": "", "exit_code": 0}
        if action == "process.list":
            return {
                "processes": [
                    {"pid": 7, "cmd": "sleep 1", "running": True},
                    {"pid": 8, "cmd": "true", "running": False},
                ]
            }
        if action == "process.start":
            return {
                "command_id": args["command_id"],
                "pid": 42,
                "status": "running",
                "error": None,
            }
        if action == "process.get":
            return {
                "command_id": args["command_id"],
                "pid": 42,
                "cmd": "sleep 1",
                "status": "running",
                "started_at_ms": 123,
            }
        if action == "process.wait":
            return {
                "command_id": args["command_id"],
                "pid": 42,
                "status": "finished",
                "stdout": "done",
                "stderr": "",
                "exit_code": 0,
            }
        if action in ("shell.create", "shell.close"):
            return {}
        if action == "shell.run":
            return {}
        if action == "shell.poll":
            return {"status": "done", "stdout": "", "stderr": "", "exit_code": 0}
        if action == "entrypoint.poll":
            return {
                "status": "exited",
                "exit_code": None,
                "signal": 9,
                "shell_exit_code": 137,
                "message": "entrypoint exited after signal SIGKILL",
            }
        raise AssertionError(action)

    @staticmethod
    def environment_info(environment_id):
        return {
            "id": environment_id,
            "status": "running",
            "required_cpu": 1000,
            "required_mem": 4096,
            "image": "ubuntu:22.04",
        }

    def delete(self, _environment_id):
        pass

    def close(self):
        self.closed = True

    @staticmethod
    def _safe_id(environment_id):
        return environment_id


class SDKContractTests(unittest.TestCase):
    def setUp(self):
        _FakeClient.created.clear()

    def test_structured_platform_error_preserves_retry_contract(self):
        response = httpx.Response(
            503,
            headers={"x-request-id": "request-from-header"},
            json={
                "code": 503,
                "message": "reply lost",
                "data": None,
                "error": {
                    "code": "OUTCOME_UNKNOWN",
                    "retry": "same_operation",
                    "outcome": "unknown",
                    "requestId": "request-a",
                    "operationId": "pause-a",
                    "environmentId": "instance-a",
                },
            },
            request=httpx.Request("POST", "https://adx.example/api/environment"),
        )

        with self.assertRaises(EnvironmentHTTPError) as raised:
            EnvironmentClient._json(response)

        error = raised.exception
        self.assertEqual(error.code, "OUTCOME_UNKNOWN")
        self.assertEqual(error.retry, "same_operation")
        self.assertEqual(error.outcome, "unknown")
        self.assertEqual(error.request_id, "request-a")
        self.assertEqual(error.operation_id, "pause-a")
        self.assertEqual(error.environment_id, "instance-a")

    def test_pause_resume_results_are_public_frozen_value_types(self):
        pause_result_type = getattr(adx_environment, "PauseResult", None)
        resume_result_type = getattr(adx_environment, "ResumeResult", None)
        environment_error_type = getattr(adx_environment, "EnvironmentError", None)
        self.assertIsNotNone(pause_result_type, "PauseResult must be public")
        self.assertIsNotNone(resume_result_type, "ResumeResult must be public")
        self.assertIsNotNone(environment_error_type, "EnvironmentError must be public")
        pause = pause_result_type(
            environment_id="environment-1",
            snapshot_id="pause-1",
            size=17,
            state="paused",
            expires_at=1_800_000_000,
        )
        resume = resume_result_type(
            environment_id="environment-1",
            state="running",
            route_address="10.0.0.8:9000",
            function_proxy_id="proxy-a",
            node_id="node-a",
            port_mappings={"8080": 41080},
        )

        with self.assertRaisesRegex(Exception, "cannot assign"):
            pause.state = "running"
        with self.assertRaisesRegex(Exception, "cannot assign"):
            resume.state = "paused"

    def test_environment_runtime_and_constructor_cwd_are_sent_for_runtime_initialization(self):
        with patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
            environment = Environment(
                image="ubuntu:22.04",
                runtime="kata",
                cwd="/workspace",
                detached=True,
            )
            environment.commands.run("pwd", timeout=10)

        body = _FakeClient.created[-1]
        self.assertNotIn("runtime", body)
        self.assertEqual(body["rootfs"]["runtime"], "kata")
        self.assertEqual(body["rootfs"]["imageurl"], "ubuntu:22.04")
        self.assertNotIn("readonly", body["rootfs"])
        self.assertNotIn("image", body)
        self.assertEqual(body["cwd"], "/workspace")
        self.assertNotIn("cwdMode", body)
        self.assertEqual(
            environment._client.calls[-1][2]["cwd"],
            "/workspace",
        )

    def test_rootfs_readonly_is_an_explicit_default_overlay(self):
        with patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
            Environment(
                image="ubuntu:22.04",
                rootfs_readonly=True,
                detached=True,
            )
            self.assertTrue(_FakeClient.created[-1]["rootfs"]["readonly"])

            Environment(
                rootfs=S3Config("endpoint", "bucket", "object"),
                rootfs_readonly=False,
                detached=True,
            )
            self.assertFalse(_FakeClient.created[-1]["rootfs"]["readonly"])

            with self.assertRaisesRegex(TypeError, "rootfs_readonly"):
                Environment(image="ubuntu:22.04", rootfs_readonly=1)

    def test_inherit_entrypoint_is_image_only_and_serialized_when_enabled(self):
        with patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
            environment = Environment(
                image="example/image:latest",
                inherit_entrypoint=True,
                detached=True,
            )

        self.assertTrue(_FakeClient.created[-1]["inheritEntrypoint"])
        self.assertEqual(environment.wait_entrypoint(), 137)
        self.assertEqual(environment.entrypoint_exit_info["signal"], 9)
        self.assertEqual(environment._client.calls[-1][1], "entrypoint.poll")

    def test_inherit_entrypoint_false_is_omitted_and_invalid_combinations_fail(self):
        with patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
            Environment(image="ubuntu:22.04", detached=True)
            self.assertNotIn("inheritEntrypoint", _FakeClient.created[-1])
            with self.assertRaisesRegex(TypeError, "inherit_entrypoint"):
                Environment(image="ubuntu:22.04", inherit_entrypoint=1)
            with self.assertRaisesRegex(ValueError, "image rootfs"):
                Environment(
                    rootfs=S3Config("endpoint", "bucket", "object"),
                    inherit_entrypoint=True,
                )
            with self.assertRaisesRegex(ValueError, "snapshot_id"):
                Environment(
                    image="ubuntu:22.04",
                    snapshot_id="snapshot-1",
                    inherit_entrypoint=True,
                )

    def test_explicit_connection_config_is_shared_without_environment_state(self):
        connection = ConnectionConfig(
            server_address="frontend.example:443",
            token="secret",
            use_tls=True,
            gateway_address="gateway.example:8080",
            gateway_use_tls=True,
        )
        with (
            patch("adx_environment.environment_api.EnvironmentClient", _FakeClient),
            patch.dict("os.environ", {}, clear=True),
        ):
            environment = Environment(
                image="ubuntu:22.04",
                port_forwardings=[8080],
                connection=connection,
                detached=True,
            )

        self.assertIs(environment._client.connection, connection)
        self.assertIs(environment.pty._connection_config, connection)
        self.assertEqual(
            environment.get_port_url(8080),
            "https://gateway.example:8080/environment-1/8080",
        )

    def test_environment_forwards_runtime_without_owning_runtime_registry(self):
        with patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
            Environment(
                image="ubuntu:22.04",
                runtime="gvisor-next",
                detached=True,
            )

        body = _FakeClient.created[-1]
        self.assertNotIn("runtime", body)
        self.assertEqual(body["rootfs"]["runtime"], "gvisor-next")

    def test_failover_defaults_false_and_forwards_true(self):
        with patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
            Environment(image="ubuntu:22.04", detached=True)
            Environment(image="ubuntu:22.04", failover=True, detached=True)

        self.assertIs(_FakeClient.created[-2]["failover"], False)
        self.assertIs(_FakeClient.created[-1]["failover"], True)

    def test_failover_rejects_non_boolean_values(self):
        with (
            patch("adx_environment.environment_api.EnvironmentClient", _FakeClient),
            self.assertRaisesRegex(TypeError, "failover"),
        ):
            Environment(image="ubuntu:22.04", failover=1, detached=True)

    def test_affinity_groups_keep_weights_and_conjoin_node_id_in_every_alternative(self):
        groups = [
            {"kind": 0, "affinity": 2, "labelOps": [{"type": 0, "labelKey": "pool", "labelValues": [pool]}]}
            for pool in ("a", "b")
        ]
        groups.append({"kind": 1, "affinity": 0, "weight": 9, "labelOps": [{"type": 2, "labelKey": "app"}]})
        with patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
            Environment(
                image="ubuntu", node_id="node-a", labels={"app": "worker"}, schedule_affinities=groups, detached=True
            )
        body = _FakeClient.created[-1]
        self.assertEqual(body["labels"], {"app": "worker"})
        self.assertEqual(body["scheduleAffinities"][2]["weight"], 9)
        for group in body["scheduleAffinities"][:2]:
            self.assertEqual(group["labelOps"][-1]["labelKey"], "NODE_ID")
        self.assertEqual(len(groups[0]["labelOps"]), 1)

    def test_node_id_is_encoded_as_frontend_affinity_semantics(self):
        with patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
            Environment(
                image="ubuntu:22.04",
                node_id="node-a",
                detached=True,
            )

        body = _FakeClient.created[-1]
        self.assertNotIn("nodeId", body)
        self.assertEqual(
            body["scheduleAffinities"],
            [
                {
                    "kind": 0,
                    "affinity": 2,
                    "labelOps": [
                        {
                            "type": 0,
                            "labelKey": "NODE_ID",
                            "labelValues": ["node-a"],
                        }
                    ],
                }
            ],
        )

    def test_data_plane_security_policy_is_scoped_to_create_request(self):
        with patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
            Environment(
                image="ubuntu:22.04",
                data_plane_security=DataPlaneSecurityPolicy(
                    tunnel_mode="tls-token",
                    port_forward_mode="tls",
                ),
                detached=True,
            )

        self.assertEqual(
            _FakeClient.created[-1]["dataPlane"],
            {
                "tunnelSecurityMode": "tls-token",
                "portForwardSecurityMode": "tls",
            },
        )

    def test_empty_data_plane_security_policy_inherits_cluster_defaults(self):
        with patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
            Environment(
                image="ubuntu:22.04",
                data_plane_security=DataPlaneSecurityPolicy(),
                detached=True,
            )

        self.assertNotIn("dataPlane", _FakeClient.created[-1])

    def test_commands_list_reads_execd_running_field(self):
        client = _FakeClient()
        processes = Commands(client, "environment-1").list()
        self.assertEqual(processes[0].command, "sleep 1")
        self.assertTrue(processes[0].running)
        self.assertFalse(processes[1].running)

    def test_commands_list_accepts_legacy_status_field(self):
        class _LegacyClient(_FakeClient):
            def invoke(self, environment_id, action, args, **kwargs):
                if action == "process.list":
                    return {
                        "processes": [
                            {"pid": 7, "cmd": "sleep 1", "status": "running"},
                            {"pid": 8, "cmd": "true", "status": "done"},
                        ]
                    }
                return super().invoke(environment_id, action, args, **kwargs)

        processes = Commands(_LegacyClient(), "environment-1").list()
        self.assertTrue(processes[0].running)
        self.assertFalse(processes[1].running)

    def test_background_command_has_stable_id_and_can_be_retrieved(self):
        client = _FakeClient()
        commands = Commands(client, "environment-1")
        handle = commands.run("sleep 1", background=True)
        self.assertIsInstance(handle, CommandHandle)
        self.assertTrue(handle.id)
        self.assertEqual(handle.pid, 42)
        self.assertEqual(client.calls[-1][2]["command_id"], handle.id)

        recovered = commands.get(handle.id)
        self.assertEqual(recovered.id, handle.id)
        self.assertEqual(recovered.pid, 42)
        self.assertEqual(recovered.wait().stdout, "done")

    def test_long_foreground_command_preserves_requested_remote_timeout(self):
        client = _FakeClient()

        result = Commands(client, "environment-1").run("sleep 31", timeout=31)

        start = next(call for call in client.calls if call[1] == "process.start")
        self.assertEqual(start[2]["timeout"], 31)
        self.assertEqual(result.stdout, "done")

    def test_submission_unknown_preserves_recoverable_command_id(self):
        class _FailingClient(_FakeClient):
            def invoke(self, environment_id, action, args, **kwargs):
                if action == "process.start":
                    raise TimeoutError("response lost")
                return super().invoke(environment_id, action, args, **kwargs)

        with self.assertRaises(CommandSubmissionError) as caught:
            Commands(_FailingClient(), "environment-1").run("true", background=True)
        self.assertTrue(caught.exception.command_id)
        self.assertTrue(caught.exception.may_have_started)

    def test_command_errors_preserve_request_and_resource_identity(self):
        class _ConflictResult(dict):
            request_id = "request-conflict"

        class _ConflictClient(_FakeClient):
            def invoke(self, environment_id, action, args, **kwargs):
                if action == "process.start":
                    return _ConflictResult(
                        error="same id has a different request",
                        error_code="COMMAND_CONFLICT",
                    )
                return super().invoke(environment_id, action, args, **kwargs)

        with self.assertRaises(CommandConflict) as conflict:
            Commands(_ConflictClient(), "environment-1").run("true", background=True, command_id="stable-id")
        self.assertEqual(conflict.exception.environment_id, "environment-1")
        self.assertEqual(conflict.exception.command_id, "stable-id")
        self.assertEqual(conflict.exception.request_id, "request-conflict")

        class _MissingClient(_FakeClient):
            def invoke(self, environment_id, action, args, **kwargs):
                if action == "process.get":
                    raise EnvironmentHTTPError(
                        404,
                        {"error": "missing"},
                        "missing",
                        request_id="request-missing",
                    )
                return super().invoke(environment_id, action, args, **kwargs)

        with self.assertRaises(CommandNotFound) as missing:
            Commands(_MissingClient(), "environment-1").get("missing-id")
        self.assertEqual(missing.exception.environment_id, "environment-1")
        self.assertEqual(missing.exception.command_id, "missing-id")
        self.assertEqual(missing.exception.request_id, "request-missing")

    def test_registry_rejection_preserves_full_response_context(self):

        class _FullClient(_FakeClient):
            def invoke(self, environment_id, action, args, **kwargs):
                if action == "process.start":
                    raise EnvironmentHTTPError(429, {
                        "error_code": "RESOURCE_EXHAUSTED", "error": "registry full",
                        "retry": "after_backoff", "outcome": "not_started",
                    }, "full", request_id="request")
                return super().invoke(environment_id, action, args, **kwargs)

        with self.assertRaises(ResourceExhausted) as caught:
            Commands(_FullClient(), "env").run("true", background=True)
        error = caught.exception
        self.assertTrue(error.command_id)
        self.assertEqual((error.status_code, error.code, error.request_id), (429, "RESOURCE_EXHAUSTED", "request"))
        self.assertEqual((error.retry, error.outcome), ("after_backoff", "not_started"))

    def test_other_http_rejections_keep_their_service_error(self):
        for status_code, code in [(503, "UNAVAILABLE"), (429, "RATE_LIMITED")]:
            with self.subTest(status_code=status_code):
                error = EnvironmentHTTPError(status_code, {"error": "gateway busy"}, "gateway busy", code=code)
                client = _FakeClient()
                with patch.object(client, "invoke", side_effect=[
                    client.invoke("env", "process.capabilities", {}), error,
                ]), self.assertRaises(EnvironmentHTTPError) as caught:
                    Commands(client, "env").run("true", background=True)
                self.assertIs(caught.exception, error)

    def test_expired_command_cannot_be_started_again(self):
        class _ExpiredClient(_FakeClient):
            def invoke(self, environment_id, action, args, **kwargs):
                if action == "process.get":
                    return {"command_id": args["command_id"], "status": "EXPIRED"}
                if action == "process.start":
                    raise EnvironmentHTTPError(
                        410,
                        {"error": "command result expired", "error_code": "COMMAND_EXPIRED"},
                        "command result expired",
                        request_id="request-expired",
                    )
                return super().invoke(environment_id, action, args, **kwargs)

        commands = Commands(_ExpiredClient(), "environment-1")
        with self.assertRaises(CommandExpired) as lookup:
            commands.get("expired-id")
        self.assertEqual(lookup.exception.command_id, "expired-id")
        with self.assertRaises(CommandExpired) as restarted:
            commands.run("true", background=True, command_id="expired-id")
        self.assertEqual(restarted.exception.command_id, "expired-id")
        self.assertEqual(restarted.exception.request_id, "request-expired")

    def test_environment_from_id_does_not_create_or_delete_remote(self):
        with patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
            environment = Environment.from_id("environment-existing")
            self.assertEqual(environment.id, "environment-existing")
            self.assertEqual(_FakeClient.created, [])
            environment.close()
            self.assertTrue(environment._client.closed)

    def test_ambiguous_connect_aliases_are_not_exposed(self):
        self.assertFalse(hasattr(Environment, "connect"))
        self.assertFalse(hasattr(Commands, "connect"))

    def test_shell_uses_environment_default_cwd(self):
        client = _FakeClient()
        shells = Shells(client, "environment-1", default_cwd="/workspace")
        asyncio.run(shells.create())
        shell_run = next(call for call in client.calls if call[1] == "shell.run")
        self.assertIn("cd /workspace", shell_run[2]["command"])

    def test_get_info_uses_frontend_instance_summary(self):
        with patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
            environment = Environment(image="ubuntu:22.04", detached=True)
            info = environment.get_info()
            self.assertEqual(info.id, "environment-1")
            self.assertEqual(info.state, "running")
            self.assertTrue(environment.is_running())

    def test_environment_without_explicit_rootfs_preserves_cluster_default(self):
        with patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
            Environment(detached=True)

        body = _FakeClient.created[-1]
        self.assertNotIn("image", body)
        self.assertEqual(body["rootfs"], {})

    def test_runtime_override_without_explicit_rootfs_preserves_cluster_default(self):
        with patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
            Environment(runtime="kata", detached=True)

        body = _FakeClient.created[-1]
        self.assertNotIn("runtime", body)
        self.assertNotIn("image", body)
        self.assertEqual(body["rootfs"], {"runtime": "kata"})

    def test_s3_rootfs_uses_nested_runtime_only(self):
        rootfs = S3Config(
            endpoint="https://s3.example.com",
            bucket="rootfs",
            object="runtime.img",
        )
        with patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
            Environment(rootfs=rootfs, runtime="kata", detached=True)

        body = _FakeClient.created[-1]
        self.assertNotIn("runtime", body)
        self.assertEqual(body["rootfs"]["type"], "s3")
        self.assertEqual(body["rootfs"]["runtime"], "kata")

    def test_image_and_rootfs_are_mutually_exclusive(self):
        rootfs = S3Config(
            endpoint="https://s3.example.com",
            bucket="rootfs",
            object="rootfs.img",
        )
        with patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
            with self.assertRaisesRegex(ValueError, "mutually exclusive"):
                Environment(
                    image="ubuntu:24.04",
                    rootfs=rootfs,
                    detached=True,
                )
        self.assertEqual(_FakeClient.created, [])

    def test_schedule_source_distinguishes_default_and_explicit_thirty(self):
        for args, source in [({}, "default"), ({"schedule_timeout": 30}, "explicit")]:
            with self.subTest(source=source), patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
                Environment(detached=True, **args)
                body = _FakeClient.created[-1]
                self.assertEqual(body["scheduleTimeoutSource"], source)
                self.assertEqual(body["scheduleTimeoutSeconds"], 30)
                self.assertEqual(body["createTimeoutSeconds"], 90)

    def test_schedule_timeout_minus_one_is_rejected_before_create(self):
        with patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
            with self.assertRaisesRegex(ValueError, "positive integer"):
                Environment(
                    image="ubuntu:22.04",
                    schedule_timeout=-1,
                    detached=True,
                )
        self.assertEqual(_FakeClient.created, [])

    def test_environment_constructor_keeps_backend_reverse_tunnel_boundary(self):
        signature = inspect.signature(Environment)
        self.assertEqual(signature.parameters["schedule_timeout"].default, 30)
        self.assertNotIn("reverse_tunnel", signature.parameters)
        self.assertIn("upstream", signature.parameters)
        self.assertIn("proxy_port", signature.parameters)
        self.assertIn("tunnel_connect_timeout", signature.parameters)

    def test_proxy_port_is_validated_before_create(self):
        with patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
            for invalid in (True, "9001"):
                with self.subTest(proxy_port=invalid):
                    with self.assertRaisesRegex(TypeError, "proxy_port"):
                        Environment(
                            image="ubuntu:22.04",
                            upstream="127.0.0.1:9000",
                            proxy_port=invalid,
                            detached=True,
                        )
            for invalid in (1, 65536):
                with self.subTest(proxy_port=invalid):
                    with self.assertRaisesRegex(ValueError, "between 2 and 65535"):
                        Environment(
                            image="ubuntu:22.04",
                            upstream="127.0.0.1:9000",
                            proxy_port=invalid,
                            detached=True,
                        )
        self.assertEqual(_FakeClient.created, [])

    def test_custom_reverse_tunnel_ports_conflict_with_user_forwarding(self):
        with patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
            for port in (9000, 9001):
                with self.subTest(port=port):
                    with self.assertRaisesRegex(ValueError, str(port)):
                        Environment(
                            image="ubuntu:22.04",
                            upstream="127.0.0.1:8000",
                            proxy_port=9001,
                            port_forwardings=[port],
                            detached=True,
                        )
        self.assertEqual(_FakeClient.created, [])

    def test_duplicate_forwarded_ports_are_rejected_before_create(self):
        with patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
            with self.assertRaisesRegex(ValueError, "duplicate"):
                Environment(
                    image="ubuntu:22.04",
                    port_forwardings=[8080, 8080],
                    detached=True,
                )
        self.assertEqual(_FakeClient.created, [])

    def test_port_forwarding_descriptors_remain_compatible(self):
        with patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
            Environment(
                image="ubuntu:22.04",
                port_forwardings=[PortForwarding(8080), 9090],
                detached=True,
            )

        self.assertEqual(_FakeClient.created[-1]["ports"], ["8080", "9090"])

    def test_port_forward_url_tls_and_optional_auth_header_are_explicit(self):
        with (
            patch("adx_environment.environment_api.EnvironmentClient", _FakeClient),
            patch.dict(
                "os.environ",
                {"ADX_GATEWAY_ADDRESS": "ingress.example:443", "ADX_GATEWAY_TLS": "1"},
            ),
        ):
            environment = Environment(
                image="ubuntu:22.04",
                port_forwardings=[8080],
                detached=True,
            )
            self.assertEqual(
                environment.get_port_url(8080),
                "https://ingress.example:443/environment-1/8080",
            )
            self.assertEqual(
                environment.get_port_auth_headers(),
                {"Authorization": "Bearer environment-token", "X-Auth": "environment-token"},
            )

    def test_duplicate_forwarded_ports_across_descriptor_and_integer_are_rejected(self):
        with patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
            with self.assertRaisesRegex(ValueError, "duplicate"):
                Environment(
                    image="ubuntu:22.04",
                    port_forwardings=[PortForwarding(8080), 8080],
                    detached=True,
                )
        self.assertEqual(_FakeClient.created, [])

    def test_reverse_tunnel_upstream_is_validated_before_create(self):
        with patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
            with self.assertRaisesRegex(ValueError, "upstream"):
                Environment(
                    image="ubuntu:22.04",
                    upstream="",
                    detached=True,
                )
        self.assertEqual(_FakeClient.created, [])

    def test_core_arguments_are_validated_before_create(self):
        invalid_cases = [
            ({"image": ""}, ValueError, "image"),
            ({"image": "ubuntu", "rootfs": "bad"}, TypeError, "S3Config"),
            ({"image": "ubuntu", "env": {"A": 1}}, TypeError, "env"),
            ({"image": "ubuntu", "name": ""}, ValueError, "name"),
            ({"image": "ubuntu", "cwd": 1}, TypeError, "cwd"),
            ({"image": "ubuntu", "mounts": ["bad"]}, TypeError, "Mount"),
            ({"image": "ubuntu", "detached": 1}, TypeError, "detached"),
            ({"image": "ubuntu", "node_id": 1}, TypeError, "node_id"),
        ]
        with patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
            for kwargs, error_type, message in invalid_cases:
                with self.subTest(kwargs=kwargs):
                    with self.assertRaisesRegex(error_type, message):
                        Environment(**kwargs)
        self.assertEqual(_FakeClient.created, [])

    def test_reverse_tunnel_ports_cannot_conflict_with_forwarded_ports(self):
        with patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
            with self.assertRaisesRegex(ValueError, "conflict"):
                Environment(
                    image="ubuntu:22.04",
                    port_forwardings=[8766],
                    upstream="127.0.0.1:9000",
                )
        self.assertEqual(_FakeClient.created, [])

    def test_shell_clean_output_preserves_output_without_trailing_newline(self):
        raw = "printf $SDK_E2E\r\nstateful__EXECD_PROMPT__ echo __EXECD_DONE_$?__\r\n"

        self.assertEqual(Shell._clean_output(raw), "stateful")

    def test_shell_clean_output_removes_reserved_prompt_after_newline(self):
        raw = "pwd\r\n/tmp\r\n__EXECD_PROMPT__ echo __EXECD_DONE_$?__\r\n"

        self.assertEqual(Shell._clean_output(raw), "/tmp")


if __name__ == "__main__":
    unittest.main()
