"""Inline egress access SDK contracts from the create-time design."""

import unittest
from unittest.mock import patch

import httpx

import adx_environment
from adx_environment import Access, ConnectionConfig, Environment, Rule


class _FakeClient:
    created = []
    capability_checks = 0

    def __init__(self, **_kwargs):
        pass

    def require_inline_access(self):
        type(self).capability_checks += 1

    def create_info(self, body):
        self.created.append(body)
        return {
            "environmentId": "environment-1",
            "status": "running",
            "access": {"revision": 1, "appliedRevision": 1, "state": "applied"},
        }

    def close(self):
        pass


class InlineAccessSerializationTests(unittest.TestCase):
    def setUp(self):
        _FakeClient.created.clear()
        _FakeClient.capability_checks = 0

    def test_design_example_serializes_inline_policy(self):
        secret = "real-api-key"
        access = Access(
            rules=[
                Rule.http(
                    "reports.example.test",
                    method="POST",
                    path_exact="/v1/reports",
                    set_request_headers={
                        "X-Report-Source": "build-agent",
                        "X-API-Key": secret,
                    },
                )
            ]
        )
        self.assertEqual(
            access.to_dict(),
            {
                "inlinePolicy": {
                    "rules": [
                        {
                            "match": {
                                "scheme": "http",
                                "host": "reports.example.test",
                                "port": 80,
                                "method": "POST",
                                "pathExact": "/v1/reports",
                            },
                            "setRequestHeaders": {
                                "X-Report-Source": "build-agent",
                                "X-API-Key": secret,
                            },
                        }
                    ]
                }
            },
        )
        self.assertNotIn(secret, repr(access))
        self.assertNotIn(secret, str(access))
        self.assertEqual(adx_environment.__all__.count("Access"), 1)
        self.assertEqual(adx_environment.__all__.count("Rule"), 1)
        self.assertIn("inline-access-v1", adx_environment.SDK_CAPABILITIES)

    def test_empty_access_is_invalid_and_rules_omit_empty_options(self):
        with self.assertRaises(ValueError):
            Access()
        with self.assertRaises(ValueError):
            Access(rules=[])
        rule = Rule.http("docs.example.test", path_exact="/guide")
        self.assertEqual(
            rule.to_dict(),
            {
                "match": {
                    "scheme": "http",
                    "host": "docs.example.test",
                    "port": 80,
                    "pathExact": "/guide",
                }
            },
        )

    def test_unmanaged_and_both_create_paths_share_access_serialization(self):
        access = Access(rules=[Rule.http("docs.example.test", method="GET", path_exact="/guide")])
        with patch("adx_environment.environment_api.EnvironmentClient", _FakeClient):
            with Environment(image="python:3.12-slim", detached=True):
                pass
            unmanaged = _FakeClient.created[-1]
            self.assertNotIn("access", unmanaged)

            with Environment(image="python:3.12-slim", runtime="runc", detached=True, access=access):
                pass
            image_body = _FakeClient.created[-1]

            with Environment.create(snapshot_id="snap-1", detached=True, access=access):
                pass
            snapshot_body = _FakeClient.created[-1]

        self.assertEqual(image_body["rootfs"]["runtime"], "runc")
        self.assertEqual(image_body["access"], access.to_dict())
        self.assertEqual(snapshot_body["access"], access.to_dict())
        self.assertEqual(_FakeClient.capability_checks, 2)

    def test_validation_rejects_bad_rules_without_echoing_header_values(self):
        secret = "top-secret-value"
        bad_headers = [
            ("Bad Header", secret),
            ("Host", secret),
            ("Content-Length", secret),
            ("Transfer-Encoding", secret),
            ("Connection", secret),
            ("X-Empty", ""),
            ("X-Newline", "line\r\nInjected: x"),
            ("X-Whitespace", "   "),
            ("X-Control", "a\x7fb"),
            ("X-NonAscii", "café"),
            ("X-Café", secret),
            ("A" * 129, secret),
            ("X-Large", "v" * 8193),
        ]
        for name, value in bad_headers:
            with self.subTest(name=name):
                with self.assertRaises(ValueError) as raised:
                    Rule.http("api.example.test", set_request_headers={name: value})
                if value:
                    self.assertNotIn(value, str(raised.exception))

        with self.assertRaises(ValueError):
            Rule.http(
                "api.example.test",
                set_request_headers={"X-API-Key": secret, "x-api-key": "other-secret"},
            )

        for kwargs in (
            {"host": "*.example.test"},
            {"host": "127.0.0.1"},
            {"host": "1.2.3.4"},
            {"host": "01.02.03.04"},
            {"host": "api_1.example.test"},
            {"host": "-api.example.test"},
            {"host": "api-.example.test"},
            {"host": "api..example.test"},
            {"host": "api.example.test."},
            {"host": f"{'a' * 64}.example.test"},
            {"host": "api.example.test", "port": 0},
            {"host": "api.example.test", "port": 65536},
            {"host": "api.example.test", "method": "get"},
            {"host": "api.example.test", "path_exact": "v1/items"},
            {"host": "api.example.test", "path_exact": "/v1?q=1"},
            {"host": "api.example.test", "path_exact": "/café"},
            {"host": "api.example.test", "path_exact": "/has space"},
            {"host": "api.example.test", "path_exact": "/" + "x" * 1024},
        ):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                Rule.http(**kwargs)

        with self.assertRaises(ValueError):
            Access(
                rules=[
                    Rule.http("api.example.test", set_request_headers={"X-A": "one"}),
                    Rule.http("api.example.test", method="GET", set_request_headers={"X-A": "two"}),
                ]
            )
        with self.assertRaises(ValueError):
            Access(rules=[Rule.http(f"h{i}.example.test") for i in range(101)])

    def test_ascii_limits_allow_exact_boundary_values(self):
        host = ".".join(["a" * 63] * 3 + ["a" * 61])
        headers = {"X" * 128: "a\t" + "b" * 8190}
        rule = Rule.http(host, path_exact="/" + "x" * 1023, set_request_headers=headers)
        self.assertEqual(rule.set_request_headers, headers)
        with self.assertRaises(ValueError):
            Rule.http(host + "a")

    def test_overlapping_rules_with_same_headers_are_allowed(self):
        access = Access(
            rules=[
                Rule.http("api.example.test", set_request_headers={"X-Api-Key": "same"}),
                Rule.http("API.example.test", method="GET", set_request_headers={"x-api-key": "same"}),
            ]
        )
        self.assertEqual(len(access.to_dict()["inlinePolicy"]["rules"]), 2)

    def test_unsupported_server_rejects_managed_create_before_post(self):
        requests = []

        def answer(request):
            requests.append(request)
            if request.method == "GET":
                return httpx.Response(200, json={"capabilities": []})
            raise AssertionError("create must not be sent")

        http = httpx.Client(transport=httpx.MockTransport(answer))
        self.addCleanup(http.close)
        with patch("adx_environment._transport.acquire_shared_http_client", return_value=http):
            with self.assertRaises(adx_environment.EnvironmentError) as raised:
                Environment(
                    image="python:3.12-slim",
                    access=Access(rules=[Rule.http("api.example.test")]),
                    connection=ConnectionConfig(server_address="inline.adx.test:7443", token="token"),
                )
        self.assertEqual(raised.exception.code, "UNSUPPORTED")
        self.assertEqual(raised.exception.outcome, "not_started")
        self.assertEqual(
            [(request.method, request.url.path) for request in requests],
            [("GET", "/api/environment/v1/capabilities")],
        )


if __name__ == "__main__":
    unittest.main()
