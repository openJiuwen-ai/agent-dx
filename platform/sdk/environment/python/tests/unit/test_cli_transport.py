"""End-to-end CLI parsing and transport semantics with controlled HTTP responses."""

import io
import os
import ssl
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest.mock import patch
from urllib.parse import urljoin

import httpx

from adx_environment import cli


class HttpTests(unittest.TestCase):
    def setUp(self):
        env = patch.dict(os.environ, {"ADX_SERVER_ADDRESS": "server", "ADX_TOKEN": "private-token"}, clear=True)
        env.start()
        self.addCleanup(env.stop)
        self.calls = []

    def invoke(self, responses, *args):
        def handle(request):
            self.calls.append(request)
            result = responses.pop(0)
            if isinstance(result, Exception):
                raise result
            return result

        client = httpx.Client(transport=httpx.MockTransport(handle))
        with patch("adx_environment._transport.acquire_shared_http_client", return_value=client), \
                patch("adx_environment._transport.time.sleep"), \
                redirect_stdout(io.StringIO()) as out, redirect_stderr(io.StringIO()) as err:
            code = cli.main(list(args))
        self.assertFalse(responses)
        return code, out.getvalue(), err.getvalue()

    def test_c02_scheme_and_origin(self):
        for address, target in (("server", "https://server"), ("server:8888", "https://server:8888"),
                                ("https://host/", "https://host"), ("http://host", "http://host")):
            os.environ["ADX_SERVER_ADDRESS"] = address
            self.assertEqual(self.invoke([httpx.Response(200, json=[])], "list", "-q"), (0, "", ""))
            self.assertEqual(str(self.calls[-1].url), urljoin(target, "/api/instances?pageSize=1000"))

    def test_c03_rejected_certificate_is_not_retried(self):
        failure = httpx.ConnectError("certificate verify failed")
        failure.__cause__ = ssl.SSLCertVerificationError("hostname mismatch")
        code, out, err = self.invoke([failure], "--verify-tls", "resources")
        self.assertEqual((code, out), (1, ""))
        self.assertIn("certificate verify failed", err)
        self.assertEqual(len(self.calls), 1)

    def test_l02_null_cursor_finishes_after_all_pages(self):
        for terminal in (None, ""):
            first = httpx.Response(200, json={"items": [{"id": "a", "status": "running"}], "nextPageToken": "next"})
            last = httpx.Response(200, json={"items": [{"id": "b", "status": "running"}], "nextPageToken": terminal})
            self.assertEqual(self.invoke([first, last], "list", "-q"), (0, "a\nb\n", ""))

    def test_l02_falsey_non_string_cursors_are_invalid(self):
        for token in (0, False, [], {}):
            page = httpx.Response(200, json={"items": [{"id": "a", "status": "running"}], "nextPageToken": token})
            code, out, err = self.invoke([page], "list", "--quiet")
            self.assertEqual((code, out), (1, ""))
            self.assertIn("page token", err)

    def test_l02_cursor_encoded_legacy_page(self):
        first = httpx.Response(200, json={"items": [], "nextPageToken": "one+/=&"})
        last = httpx.Response(200, json=[{"id": "example", "status": "running"}])
        code, out, err = self.invoke([first, last], "list")
        self.assertEqual((code, err, out.splitlines()[-1].split()), (0, "", ["example", "-", "running"]))
        self.assertIn(b"pageToken=one%2B%2F%3D%26", self.calls[-1].url.query)

    def test_r02_invalid_resource_response(self):
        for response in (httpx.Response(403), httpx.Response(200, content=b"{"), httpx.Response(200, json=[])):
            self.assertEqual(self.invoke([response], "resources", "--debug")[:2], (1, ""))

    def test_d01_d02_statuses_and_retries(self):
        responses = [httpx.Response(code) for code in (200, 403, 202, 204, 404)]
        code, out, err = self.invoke(responses, "delete", "a", "b", "c", "d", "a")
        self.assertEqual((code, out.splitlines()), (1, ["deleted: " + item for item in "acda"]))
        self.assertIn("failed to delete b", err)
        self.assertEqual(len({r.headers["x-request-id"] for r in self.calls}), 5)
        self.calls.clear()
        responses = [httpx.ReadError("private-token") for _ in range(3)]
        code, out, err = self.invoke(responses, "delete", "uncertain")
        self.assertEqual((code, out), (1, ""))
        self.assertEqual(len({r.headers["x-request-id"] for r in self.calls}), 1)
        self.assertIn("outcome=unknown", err)
        self.assertNotIn("private-token", err)
