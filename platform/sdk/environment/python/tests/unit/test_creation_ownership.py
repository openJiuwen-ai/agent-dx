"""Initialization rollback must preserve reused remote Environments."""
import json
import unittest
from unittest.mock import patch

import httpx
from adx_environment import ConnectionConfig, Environment
from adx_environment._transport import EnvironmentError as SDKEnvironmentError


class CreationOwnershipTests(unittest.TestCase):
    def exercise(self, ownership, *, tunnel=False, fail=True):
        requests = []
        payload = {"environmentId": "tenant-shared", "status": "running"}
        if ownership is not None:
            payload["newlyCreated"] = ownership

        def send(_client, request, **_kwargs):
            requests.append(request.method)
            if request.method == "POST":
                return httpx.Response(
                    200, headers={"content-type": "text/event-stream"},
                    content="event: final\ndata: " + json.dumps(payload) + "\n\n", request=request,
                )
            return httpx.Response(200, json={}, request=request)

        with patch.object(httpx.Client, "send", autospec=True, side_effect=send):
            with (
                patch("adx_environment.tunnel_client.TunnelClient") as client,
                patch("adx_environment.environment_api.Pty") as pty,
            ):
                client.return_value.start.return_value = False
                if fail and not tunnel:
                    pty.side_effect = RuntimeError("local initialization failed")
                kwargs = {
                    "name": "shared", "detached": True,
                    "connection": ConnectionConfig(server_address="localhost:8888", token="test", use_tls=False),
                }
                if tunnel:
                    kwargs["upstream"] = "http://127.0.0.1:9000"
                if fail:
                    with self.assertRaises(RuntimeError):
                        Environment(**kwargs)
                else:
                    environment = Environment(**kwargs)
                    self.assertEqual(environment.newly_created, ownership is True)
                    environment.close()
        return requests

    def test_failed_initialization_only_deletes_confirmed_new_instances(self):
        for tunnel in (False, True):
            for ownership in (True, False, None, "true"):
                with self.subTest(tunnel=tunnel, ownership=ownership):
                    calls = self.exercise(ownership, tunnel=tunnel)
                    self.assertEqual(calls.count("DELETE"), int(ownership is True))

    def test_success_exposes_ownership_without_remote_cleanup_on_close(self):
        for ownership in (True, False, None):
            with self.subTest(ownership=ownership):
                self.assertEqual(self.exercise(ownership, fail=False), ["POST"])

    def test_tunnel_http_timeout_is_rejected_before_create_if_unsupported(self):
        def send(_client, request, **_kwargs):
            self.assertEqual(request.method, "GET")
            self.assertTrue(str(request.url).endswith("/capabilities"))
            return httpx.Response(200, json={"capabilities": ["workload-probes-v1"]}, request=request)

        with patch.object(httpx.Client, "send", autospec=True, side_effect=send) as transport:
            with self.assertRaisesRegex(SDKEnvironmentError, "does not support tunnel HTTP timeouts"):
                Environment(
                    upstream="http://127.0.0.1:9000",
                    tunnel_http_timeout_seconds=3600,
                    connection=ConnectionConfig(server_address="localhost:8888", token="test", use_tls=False),
                )
            self.assertEqual(transport.call_count, 1)

    def test_tunnel_http_timeout_requires_confirmation_and_preserves_ownership(self):
        for confirmed, newly_created, expected in [
            (3600, True, ["GET", "POST"]),
            (None, True, ["GET", "POST", "DELETE"]),
            (600, False, ["GET", "POST"]),
        ]:
            with self.subTest(confirmed=confirmed, newly_created=newly_created):
                calls = []
                payload = {
                    "environmentId": "tenant-shared", "status": "running",
                    "newlyCreated": newly_created, "tunnel": {},
                }
                if confirmed is not None:
                    payload["tunnel"]["httpTimeoutSeconds"] = confirmed

                def send(_client, request, payload=payload, calls=calls, **_kwargs):
                    calls.append(request.method)
                    if request.method == "GET":
                        return httpx.Response(
                            200, json={"capabilities": ["tunnel-http-timeout-v1"]}, request=request,
                        )
                    if request.method == "POST":
                        body = json.loads(request.content)
                        self.assertEqual(body["tunnel"]["httpTimeoutSeconds"], 3600)
                        self.assertNotIn("ADX_TUNNEL_HTTP_TIMEOUT", body.get("env", {}))
                        return httpx.Response(
                            200, headers={"content-type": "text/event-stream"},
                            content="event: final\ndata: " + json.dumps(payload) + "\n\n", request=request,
                        )
                    return httpx.Response(200, json={}, request=request)

                with (
                    patch.object(httpx.Client, "send", autospec=True, side_effect=send),
                    patch("adx_environment.tunnel_client.TunnelClient") as client,
                ):
                    client.return_value.start.return_value = True
                    kwargs = {
                        "name": "shared", "detached": True, "upstream": "http://127.0.0.1:9000",
                        "tunnel_http_timeout_seconds": 3600,
                        "connection": ConnectionConfig(server_address="localhost:8888", token="test", use_tls=False),
                    }
                    if confirmed == 3600:
                        environment = Environment(**kwargs)
                        self.assertEqual(client.call_args.kwargs["http_timeout_seconds"], 3600)
                        environment.close()
                    else:
                        with self.assertRaisesRegex(RuntimeError, "did not confirm"):
                            Environment(**kwargs)
                        client.assert_not_called()
                self.assertEqual(calls, expected)
