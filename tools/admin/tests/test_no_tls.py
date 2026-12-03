import io
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import httpx

sys.path.append(str(Path(__file__).resolve().parents[1] / "src"))

from adxadmin.cli import run
from adxadmin.client import AdminClient, ClientOptions
from adxadmin.credentials import read_token
from adxadmin.errors import ApiError, InvalidInput


class NoTlsTests(unittest.TestCase):
    def test_invalid_header_characters_are_rejected_without_echoing_the_key(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "key"
            for separator in ("\n", "\r", "\x00", "\x7f", " ", "\u00e9"):
                token = f"private{separator}credential"
                path.write_text(token, encoding="utf-8")
                path.chmod(0o600)
                with self.subTest(separator=repr(separator)):
                    with self.assertRaises(InvalidInput) as error:
                        read_token(path)
                    self.assertNotIn("private", str(error.exception))
                    with self.assertRaises(InvalidInput) as error:
                        AdminClient(ClientOptions(endpoint="https://adx.internal", token=token))
                    self.assertNotIn("private", str(error.exception))

    def test_omitted_token_sends_no_credentials_and_needs_no_key_file(self):
        def handler(request):
            self.assertNotIn("Authorization", request.headers)
            return httpx.Response(200, json={"items": [], "nextPageToken": ""})

        options = ClientOptions(endpoint="http://adx.internal:8080")
        with AdminClient(options, transport=httpx.MockTransport(handler)) as client:
            self.assertEqual(client.list_keys()["items"], [])
        with mock.patch("adxadmin.cli.AdminClient") as constructor:
            constructor.return_value.__enter__.return_value.list_keys.return_value = {
                "items": [], "nextPageToken": "",
            }
            self.assertEqual(run([
                "--endpoint", "http://adx.internal:8080", "key", "list",
            ], environ={}, stdout=io.StringIO()), 0)
            self.assertEqual(constructor.call_args.args[0].token, "")

    def test_provided_token_is_sent_and_server_decides_authentication(self):
        def handler(request):
            self.assertEqual(request.headers["Authorization"], "Bearer short-key")
            return httpx.Response(401, json={"message": "authentication failed"})

        options = ClientOptions(endpoint="https://adx.internal", token="short-key")
        with AdminClient(options, transport=httpx.MockTransport(handler)) as client:
            with self.assertRaises(ApiError) as error:
                client.list_keys()
            self.assertEqual(error.exception.status, 401)
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "key"
            path.write_text("short-key\n")
            path.chmod(0o600)
            self.assertEqual(read_token(path), "short-key")

    def test_remote_http_requires_opt_in_and_keeps_authentication(self):
        token = "a" * 40

        def handler(request):
            self.assertEqual(request.url.scheme, "http")
            self.assertEqual(request.url.host, "adx.internal")
            self.assertEqual(request.headers["Authorization"], f"Bearer {token}")
            return httpx.Response(200, json={"items": [], "nextPageToken": ""})

        options = ClientOptions(endpoint="http://adx.internal:8080", token=token)
        with self.assertRaises(InvalidInput):
            AdminClient(options)
        options.allow_http_credentials = True
        with AdminClient(options, transport=httpx.MockTransport(handler)) as client:
            self.assertEqual(client.list_keys()["items"], [])
        for endpoint in ("http://adx.internal/path", "http://user@adx.internal", "ftp://adx.internal"):
            options.endpoint = endpoint
            with self.assertRaises(InvalidInput):
                AdminClient(options)

    def test_cli_passes_the_explicit_http_choice(self):
        with tempfile.TemporaryDirectory() as root:
            token_file = Path(root) / "admin.token"
            token_file.write_text("a" * 40)
            os.chmod(token_file, 0o600)
            with mock.patch("adxadmin.cli.AdminClient") as constructor:
                constructor.return_value.__enter__.return_value.list_keys.return_value = {
                    "items": [], "nextPageToken": "",
                }
                self.assertEqual(run([
                    "--endpoint", "http://adx.internal:8080", "--token-file", str(token_file),
                    "--allow-http-credentials", "key", "list",
                ], environ={}, stdout=io.StringIO()), 0)
                self.assertTrue(constructor.call_args.args[0].allow_http_credentials)
