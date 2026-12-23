"""End-to-end CLI parsing and transport semantics with controlled HTTP responses."""

import io
import os
import ssl
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest.mock import Mock, patch
from urllib.parse import quote, urljoin, urlsplit

import certifi
import httpx

from adx_environment import cli
from adx_environment._transport import EnvironmentError as SDKEnvironmentError
from adx_environment._pty_transport import _build_pty_uri
from adx_environment.pty import _ssl_context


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

    def test_c03_certificate_stops_mutations_without_forgetting_prior_attempts(self):
        operations = {
            "create": lambda c: c.create({}),
            "delete": lambda c: c.delete("id"),
            "exec": lambda c: c.invoke("id", "process.exec", {"cmd": "true"}),
            "ls": lambda c: c.invoke("id", "file.list", {"path": "/"}),
        }
        for name, operation in operations.items():
            for history, uncertain in (([], False), ([httpx.ConnectTimeout("offline")], False),
                                       ([httpx.ReadError("lost")], True),
                                       ([httpx.ReadError("lost"), httpx.ConnectTimeout("offline")], True)):
                with self.subTest(name=name, uncertain=uncertain, attempts=len(history) + 1):
                    failure = httpx.ConnectError("certificate verify failed")
                    failure.__cause__ = ssl.SSLCertVerificationError("hostname mismatch")
                    post = Mock(side_effect=[*history, failure])
                    with httpx.Client(transport=httpx.MockTransport(post)) as http, \
                            patch("adx_environment._transport.acquire_shared_http_client", return_value=http), \
                            patch("adx_environment._transport.time.sleep"), \
                            self.assertRaises(SDKEnvironmentError) as caught:
                        operation(cli.EnvironmentClient(verify_tls=True))
                    error = caught.exception
                    self.assertIn("certificate verify failed", str(error))
                    self.assertIs(error.__cause__, failure)
                    self.assertIs(error.first_error, history[0] if history else failure)
                    self.assertEqual(error.outcome, "unknown" if uncertain else "not_started")
                    self.assertEqual(error.retry, "same_operation" if uncertain else "never")
                    self.assertIs(error.request_forwarded, None if uncertain else False)
                    self.assertTrue(error.request_id)
                    self.assertEqual(post.call_count, len(history) + 1)
                    for call in post.call_args_list:
                        request = call.args[0]
                        self.assertNotEqual(request.method, "GET")
                        self.assertEqual(request.headers.get("x-request-id") or request.headers["x-adx-request-id"],
                                         error.request_id)

    def test_c03_short_token_keeps_certificate_diagnostic(self):
        os.environ["ADX_TOKEN"] = "t"
        for args in (("resources",), ("list",), ("delete", "id"), ("create",),
                     ("exec", "id", "true"), ("ls", "id", "/")):
            with self.subTest(args=args):
                failure = httpx.ConnectError("certificate verify failed")
                failure.__cause__ = ssl.SSLCertVerificationError("hostname mismatch")
                code, out, err = self.invoke([failure], "--verify-tls", *args)
                self.assertEqual((code, out), (1, ""))
                self.assertIn("certificate verify failed", err)
                self.assertNotIn("unknown", err)

    def test_c03_pty_context_observes_ca_and_restores_environment_on_error(self):
        ca = certifi.where()
        os.environ["SSL_CERT_FILE"] = "previous.pem"

        def check_trust(config, env_id, command):
            self.assertEqual((env_id, command), ("id", ["true"]))
            self.assertEqual(os.environ["SSL_CERT_FILE"], ca)
            trusted = _ssl_context(config.use_tls, config.verify_tls)
            self.assertEqual(trusted.verify_mode, ssl.CERT_REQUIRED)
            self.assertTrue(trusted.check_hostname)
            expected = ssl.create_default_context(cafile=ca).get_ca_certs(binary_form=True)
            self.assertTrue(expected)
            self.assertTrue(set(expected).issubset(trusted.get_ca_certs(binary_form=True)))
            raise RuntimeError("stop")

        with patch.object(cli, "interactive", side_effect=check_trust) as terminal, \
                redirect_stderr(io.StringIO()) as err:
            self.assertEqual(cli.main(["--ca-file", ca, "exec", "-it", "id", "true"]), 1)
            terminal.assert_called_once()
            self.assertIn("stop", err.getvalue())
        self.assertEqual(os.environ["SSL_CERT_FILE"], "previous.pem")
        del os.environ["SSL_CERT_FILE"]
        with patch.object(cli, "interactive", return_value=0) as terminal:
            self.assertEqual(cli.main(["--ca-file", ca, "exec", "-it", "id"]), 0)
            self.assertNotIn("SSL_CERT_FILE", os.environ)
            self.assertEqual(cli.main(["--no-verify-tls", "exec", "-it", "id"]), 0)
            config = terminal.call_args.args[0]
            self.assertEqual(_ssl_context(config.use_tls, config.verify_tls).verify_mode, ssl.CERT_NONE)

    def test_l01_d03_exact_id_round_trip(self):
        ids = ["default-a", "default-a?part", "default-a#part", "default-a%2Fb", "default-my env", "default-测试",
               "default-a.b_1@v+2", "default-a-b-1-at-v+2"]
        first = httpx.Response(200, json={"items": [{"id": ids[0], "status": "running"}], "nextPageToken": "next"})
        last = httpx.Response(200, json={"items": [{"id": item, "status": "running"} for item in ids[1:]]})
        code, out, err = self.invoke([first, last], "list", "-q")
        self.assertEqual((code, out.splitlines(), err), (0, ids, ""))
        self.calls.clear()
        self.assertEqual(self.invoke([httpx.Response(204) for _ in ids], "delete", *out.splitlines()),
                         (0, "".join(f"deleted: {item}\n" for item in ids), ""))
        self.assertEqual(len(ids), len(self.calls))
        for item, req in zip(ids, self.calls[:]):
            segment = quote(item, safe="")
            self.assertEqual(req.url.raw_path, f"/api/environment/v1/environments/{segment}".encode())
            for args, result in [(("exec", item, "true"), {"exit_code": 0}), (("ls", item, "/"), {"entries": []})]:
                self.assertEqual(self.invoke([httpx.Response(200, json=result)], *args), (0, "", ""))
                self.assertEqual(self.calls[-1].url.raw_path, f"/direct/{segment}/invoke".encode())
            uri = _build_pty_uri(server="host", use_tls=True, environment_id=item, command=["cat"], rows=24, cols=80)
            self.assertEqual(urlsplit(uri).path, f"/direct/{segment}/pty")
