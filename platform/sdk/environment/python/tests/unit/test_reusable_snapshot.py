import base64
import dataclasses
import json
import unittest
from unittest.mock import Mock, patch

import adx_environment
from adx_environment import Environment
from adx_environment._transport import EnvironmentClient, EnvironmentError as SDKEnvironmentError


class ReusableSnapshotTests(unittest.TestCase):
    def test_snapshot_info_is_frozen_public_value(self):
        info = adx_environment.SnapshotInfo(snapshot_id="snap-1", names=("base",))
        self.assertEqual(info.snapshot_id, "snap-1")
        self.assertEqual(info.names, ("base",))
        with self.assertRaises(dataclasses.FrozenInstanceError):
            info.snapshot_id = "changed"

    def test_create_snapshot_returns_snapshot_info(self):
        environment = object.__new__(Environment)
        environment._sid = "default-source"
        environment._closed = False

        class Client:
            def __init__(self):
                self.request = None

            def create_snapshot(self, environment_id, name=None, timeout_seconds=300):
                self.request = (environment_id, name, timeout_seconds)
                return {"snapshotId": "snap-1", "names": ["base"]}

        environment._client = Client()
        result = environment.create_snapshot(name="base")
        self.assertEqual(result, adx_environment.SnapshotInfo("snap-1", ("base",)))
        self.assertEqual(environment._client.request, ("default-source", "base", 300))

    def test_filesystem_snapshot_round_trips_public_mode(self):
        client = Mock(spec=EnvironmentClient)
        client.create_info.return_value = {"environmentId": "default-source"}
        client.create_snapshot.return_value = {
            "snapshotId": "filesystem-ready",
            "names": ["base"],
            "mode": "filesystem",
        }
        with patch("adx_environment.environment_api.EnvironmentClient", return_value=client):
            environment = Environment()
        snapshot = environment.create_snapshot(name="base", mode="filesystem")
        self.assertEqual(snapshot.mode, "filesystem")
        client.create_snapshot.assert_called_once_with(
            "default-source",
            name="base",
            timeout_seconds=300,
            mode="filesystem",
        )
        with self.assertRaises(ValueError):
            environment.create_snapshot(mode=None)

    def test_create_snapshot_marks_tunnel_checkpoint_inflight_without_reconnecting(self):
        class Scope:
            def __init__(self):
                self.active = False

            def __enter__(self):
                self.active = True
                return self

            def __exit__(self, *_args):
                self.active = False

        scope = Scope()

        class Tunnel:
            @staticmethod
            def checkpoint_inflight():
                return scope

        class Client:
            def __init__(self):
                self.request = None
                self.scope_was_active = False

            def create_snapshot(self, environment_id, name=None, timeout_seconds=300):
                self.request = (environment_id, name, timeout_seconds)
                self.scope_was_active = scope.active
                return {"snapshotId": "snap-1", "names": []}

        environment = object.__new__(Environment)
        environment._sid = "default-source"
        environment._closed = False
        environment._tunnel_client = Tunnel()
        environment._client = Client()

        result = environment.create_snapshot(timeout_seconds=240)

        self.assertEqual(result.snapshot_id, "snap-1")
        self.assertTrue(environment._client.scope_was_active)
        self.assertFalse(scope.active)

    def test_create_from_snapshot_adds_only_snapshot_id(self):
        captured = {}

        class Client:
            def __init__(self):
                pass

            @staticmethod
            def create_info(body):
                captured.update(body)
                return {"environmentId": "default-clone"}

            def close(self):
                pass

        snapshot = adx_environment.SnapshotInfo("snap-ready", ("base",))
        with patch("adx_environment.environment_api.EnvironmentClient", Client):
            clone = Environment.create(snapshot, name="clone")
        self.assertEqual(clone.id, "default-clone")
        self.assertEqual(captured["snapshotId"], "snap-ready")
        self.assertNotIn("runtime", captured["rootfs"])
        for resource_field in ("cpu", "memory", "cpu_limit", "mem_limit"):
            self.assertNotIn(resource_field, captured)

    def test_regular_create_keeps_default_resources(self):
        captured = {}

        class Client:
            def __init__(self):
                pass

            @staticmethod
            def create_info(body):
                captured.update(body)
                return {"environmentId": "default-regular"}

            def close(self):
                pass

        with patch("adx_environment.environment_api.EnvironmentClient", Client):
            environment = Environment()

        self.assertEqual(environment.id, "default-regular")
        self.assertEqual(
            {key: captured[key] for key in ("cpu", "memory", "cpu_limit", "mem_limit")},
            {"cpu": 1000, "memory": 4096, "cpu_limit": 0, "mem_limit": 0},
        )

    def test_create_from_snapshot_forwards_explicit_resource_overrides(self):
        captured = {}

        class Client:
            def __init__(self):
                pass

            @staticmethod
            def create_info(body):
                captured.update(body)
                return {"environmentId": "default-clone"}

            def close(self):
                pass

        with patch("adx_environment.environment_api.EnvironmentClient", Client):
            clone = Environment.create(
                "snap-ready",
                cpu=2000,
                memory=8192,
                cpu_limit=3000,
                mem_limit=9216,
            )

        self.assertEqual(clone.id, "default-clone")
        self.assertEqual(
            {key: captured[key] for key in ("cpu", "memory", "cpu_limit", "mem_limit")},
            {"cpu": 2000, "memory": 8192, "cpu_limit": 3000, "mem_limit": 9216},
        )

    def test_snapshot_get_list_delete_delegate_to_transport(self):
        class Client:
            def __init__(self):
                self.page = None
                self.deleted = None

            @staticmethod
            def get_snapshot(snapshot_id):
                return {"snapshotId": snapshot_id, "names": ["one"]}

            def list_snapshots(
                self, name=None, environment_id=None, page_token=None, page_size=None
            ):
                self.page = (name, environment_id, page_token, page_size)
                return {
                    "items": [{"snapshotId": "snap-1", "names": []}],
                    "nextPageToken": "next",
                }

            def delete_snapshot(self, snapshot_id):
                self.deleted = snapshot_id

        client = Client()
        self.assertEqual(
            Environment._get_snapshot(client, "snap-1"),
            adx_environment.SnapshotInfo("snap-1", ("one",)),
        )
        infos, token = Environment._list_snapshots(
            client,
            name="base",
            environment_id="adx-source",
            page_token="p",
            page_size=10,
        )
        self.assertEqual(infos, [adx_environment.SnapshotInfo("snap-1", ())])
        self.assertEqual(token, "next")
        self.assertEqual(client.page, ("base", "adx-source", "p", 10))
        Environment._delete_snapshot(client, "snap-1")
        self.assertEqual(client.deleted, "snap-1")

    def test_snapshot_catalog_accepts_explicit_connection(self):
        connection = adx_environment.ConnectionConfig(
            server_address="control:8443", token="test-key", verify_tls=True
        )
        with patch("adx_environment.environment_api.EnvironmentClient") as client:
            client.return_value.get_snapshot.return_value = {"snapshotId": "saved", "names": []}
            client.return_value.list_snapshots.return_value = {"items": [], "nextPageToken": ""}
            Environment.get_snapshot("saved", connection=connection)
            Environment.list_snapshots(connection=connection)
            Environment.delete_snapshot("saved", connection=connection)
            self.assertEqual(client.call_count, 3)
            for call in client.call_args_list:
                self.assertEqual(call.kwargs, {"connection": connection})
            self.assertEqual(client.return_value.close.call_count, 3)

    def test_snapshot_resource_arguments_are_validated_before_transport(self):
        with self.assertRaisesRegex(ValueError, "snapshot_id"):
            Environment.get_snapshot(" ")
        with self.assertRaisesRegex(ValueError, "snapshot_id"):
            Environment.delete_snapshot("")
        with self.assertRaisesRegex(ValueError, "page_size"):
            Environment.list_snapshots(page_size=0)
        with self.assertRaisesRegex(ValueError, "name"):
            Environment.list_snapshots(name=" ")
        with self.assertRaisesRegex(ValueError, "environment_id"):
            Environment.list_snapshots(environment_id=" ")
        with self.assertRaisesRegex(ValueError, "environment_id"):
            Environment.list_snapshots(environment_id=1)

    def test_transport_uses_snapshot_routes_and_stable_request_id(self):
        class Response:
            def __init__(self, payload, status_code=200):
                self.status_code = status_code
                self.text = "gateway unavailable" if status_code >= 400 else ""
                encoded = base64.b64encode(json.dumps(payload).encode()).decode()
                self._payload = {"code": 200, "data": encoded}

            def json(self):
                return self._payload

        class HTTP:
            def __init__(self):
                self.calls = []

            def post(self, url, **kwargs):
                self.calls.append(("POST", url, kwargs))
                request_id = kwargs["headers"]["X-ADX-Request-ID"]
                return Response({"snapshotId": f"snap-{request_id[-8:]}", "names": []})

            def get(self, url, **kwargs):
                self.calls.append(("GET", url, kwargs))
                if url.endswith("/snapshots"):
                    return Response({"items": [], "nextPageToken": ""})
                return Response({"snapshotId": "snap-1", "names": []})

            def delete(self, url, **kwargs):
                self.calls.append(("DELETE", url, kwargs))
                return Response({"status": "deleted"})

        http = HTTP()
        with patch("adx_environment._transport.acquire_shared_http_client", return_value=http):
            client = EnvironmentClient(
                connection=adx_environment.ConnectionConfig(
                    server_address="frontend", token="test-token"
                )
            )

        created = client.create_snapshot("default-source", name="base", timeout_seconds=240)
        client.get_snapshot("snap-1")
        client.list_snapshots(
            name="base", environment_id="adx-source", page_token="next", page_size=10
        )
        client.delete_snapshot("snap-1")

        self.assertTrue(created["snapshotId"].startswith("snap-"))
        self.assertEqual(
            [call[0] for call in http.calls],
            ["POST", "GET", "GET", "DELETE"],
        )
        self.assertEqual(
            http.calls[0][1],
            "https://frontend/api/environment/v1/environments/default-source/snapshots",
        )
        self.assertEqual(
            http.calls[0][2]["json"],
            {"name": "base", "timeoutSeconds": 240},
        )
        self.assertEqual(http.calls[0][2]["timeout"], 270)
        self.assertEqual(
            http.calls[2][2]["params"],
            {
                "name": "base",
                "environmentId": "adx-source",
                "pageToken": "next",
                "pageSize": 10,
            },
        )
        self.assertTrue(
            http.calls[3][2]["headers"]["X-ADX-Request-ID"].startswith("delete-snapshot-")
        )

    def test_transport_accepts_snapshot_id_distinct_from_request_id(self):
        class Response:
            status_code = 200
            text = ""

            @staticmethod
            def json():
                payload = {"snapshotId": "snap-deterministic-id", "names": ["base"]}
                encoded = base64.b64encode(json.dumps(payload).encode()).decode()
                return {"code": 200, "data": encoded}

        class HTTP:
            @staticmethod
            def post(url, **kwargs):
                del url, kwargs
                return Response()

        http = HTTP()
        with patch("adx_environment._transport.acquire_shared_http_client", return_value=http):
            client = EnvironmentClient(
                connection=adx_environment.ConnectionConfig(
                    server_address="frontend", token="test-token"
                )
            )

        self.assertEqual(
            client.create_snapshot("default-source", name="base")["snapshotId"],
            "snap-deterministic-id",
        )

    def test_create_snapshot_does_not_blindly_retry_an_uncertain_gateway_result(self):
        class Response:
            status_code = 503
            text = "gateway unavailable"

        class HTTP:
            def __init__(self):
                self.calls = []

            def post(self, url, **kwargs):
                self.calls.append((url, kwargs))
                return Response()

        http = HTTP()
        with patch("adx_environment._transport.acquire_shared_http_client", return_value=http):
            client = EnvironmentClient(
                connection=adx_environment.ConnectionConfig(
                    server_address="frontend", token="test-token"
                )
            )

        with patch("adx_environment._transport.time.sleep") as sleep:
            with self.assertRaisesRegex(SDKEnvironmentError, "HTTP 503"):
                client.create_snapshot("default-source", name="base")

        self.assertEqual(len(http.calls), 1)
        sleep.assert_not_called()

    def test_busy_delete_reports_sandbox_ids_and_does_not_retry(self):
        import httpx
        from adx_environment._transport import EnvironmentHTTPError

        calls = []

        class HTTP:
            @staticmethod
            def delete(url, **kwargs):
                calls.append((url, kwargs))
                return httpx.Response(
                    409,
                    json={
                        "code": 409,
                        "message": "snapshot is in use",
                        "error": {
                            "code": "SNAPSHOT_IN_USE",
                            "retry": "never",
                            "outcome": "not_started",
                            "sandbox_ids": ["source", "sandbox-a"],
                            "template_ids": ["node/base"],
                        },
                    },
                )

        http = HTTP()
        with patch("adx_environment._transport.acquire_shared_http_client", return_value=http):
            client = EnvironmentClient(
                connection=adx_environment.ConnectionConfig(
                    server_address="frontend", token="test-token"
                )
            )
        with patch("adx_environment._transport.time.sleep") as sleep:
            with self.assertRaises(EnvironmentHTTPError) as caught:
                client.delete_snapshot("snapshot-1")
            sleep.assert_not_called()
        self.assertEqual(caught.exception.code, "SNAPSHOT_IN_USE")
        self.assertEqual(caught.exception.sandbox_ids, ("source", "sandbox-a"))
        self.assertEqual(caught.exception.template_ids, ("node/base",))
        self.assertEqual(len(calls), 1)

    def test_legacy_text_error_does_not_break_error_decoding(self):
        import httpx
        from adx_environment._transport import EnvironmentHTTPError

        class HTTP:
            @staticmethod
            def delete(url, **kwargs):
                return httpx.Response(500, json={"error": "failed"})

        http = HTTP()
        with patch("adx_environment._transport.acquire_shared_http_client", return_value=http):
            client = EnvironmentClient(
                connection=adx_environment.ConnectionConfig(
                    server_address="frontend", token="test-token"
                )
            )
        with patch("adx_environment._transport.time.sleep"):
            with self.assertRaises(EnvironmentHTTPError) as caught:
                client.delete_snapshot("snapshot-1")
        self.assertEqual(caught.exception.sandbox_ids, ())
