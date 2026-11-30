import json
import os
import threading
import unittest
from unittest.mock import patch
from wsgiref.simple_server import make_server

from adx_environment import ConnectionConfig
from adx_environment._http_pool import acquire_shared_http_client
from adx_environment.pty import Pty


class OptionalTokenTests(unittest.TestCase):
    def test_requests_send_credentials_only_when_provided(self):
        def echo_headers(environ, start_response):
            body = json.dumps({name: environ.get(name) for name in ("HTTP_AUTHORIZATION", "HTTP_X_AUTH")}).encode()
            start_response("200 OK", [("Content-Type", "application/json"), ("Content-Length", str(len(body)))])
            return [body]

        with make_server("127.0.0.1", 0, echo_headers) as server:
            thread = threading.Thread(target=server.serve_forever)
            thread.start()
            current = {"token": ""}
            config = ConnectionConfig(
                server_address=f"127.0.0.1:{server.server_port}", token="initial",
                token_provider=lambda: current["token"],
            )
            lease = acquire_shared_http_client("http", config.server_address, False, config.resolved_token)
            try:
                for token in ("", "short-key", ""):
                    current["token"] = token
                    for path in ("/api/environment/v1/capabilities", "/direct/env/files"):
                        headers = {"X-Auth": "initial"}
                        if path.startswith("/direct/"):
                            headers["Authorization"] = "Bearer initial"
                        response = lease.get("http://" + config.server_address + path, headers=headers)
                        expected = f"Bearer {token}" if token and path.startswith("/direct/") else None
                        self.assertEqual(response.json(), {
                            "HTTP_AUTHORIZATION": expected, "HTTP_X_AUTH": token or None,
                        })
            finally:
                lease.close()
                server.shutdown()
                thread.join()

    def test_environment_mode_needs_no_token_and_applies_to_pty(self):
        with patch.dict(os.environ, {"ADX_SERVER_ADDRESS": "adx.internal:8080"}, clear=True):
            config = ConnectionConfig.from_env()
            self.assertEqual(config.resolved_token(), "")
            with patch("adx_environment.pty._PtyConnection") as connection:
                Pty("env").create("echo ok").close()
                self.assertEqual(connection.call_args.kwargs["token"], "")

    def test_token_can_be_omitted_or_explicitly_empty(self):
        self.assertEqual(ConnectionConfig(server_address="adx.internal:8080").resolved_token(), "")
        with patch.dict(os.environ, {"ADX_SERVER_ADDRESS": "adx.internal:8080", "ADX_TOKEN": "provided"}, clear=True):
            self.assertEqual(ConnectionConfig.from_env().resolved_token(), "provided")
            self.assertEqual(ConnectionConfig.from_env(token="").resolved_token(), "")
        config = ConnectionConfig(server_address="adx.internal:8080", token_provider=lambda: "")
        self.assertEqual(config.resolved_token(), "")
