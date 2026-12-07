"""Existing SDK credential requirements across HTTP and TLS transports."""

import os
import unittest
from unittest.mock import patch

from adx_environment import ConnectionConfig, Environment
from adx_environment._transport import EnvironmentClient
from adx_environment.pty import Pty


class CredentialContractTests(unittest.TestCase):
    def test_connection_requires_a_nonempty_token(self):
        with self.assertRaises(TypeError):
            ConnectionConfig(server_address="adx.internal:8080")
        for token in ("", " "):
            with self.subTest(token=token), self.assertRaises(ValueError):
                ConnectionConfig(server_address="adx.internal:8080", token=token)

    def test_token_provider_requires_a_nonempty_token(self):
        for token in ("", " "):
            config = ConnectionConfig(
                server_address="adx.internal:8080", token="initial", token_provider=lambda value=token: value,
            )
            with self.subTest(token=token), self.assertRaises(ValueError):
                config.resolved_token()

    def test_environment_requires_token_and_empty_override_uses_environment(self):
        with patch.dict(os.environ, {"ADX_SERVER_ADDRESS": "adx.internal:8080"}, clear=True):
            with self.assertRaisesRegex(RuntimeError, "ADX_TOKEN is not set"):
                ConnectionConfig.from_env()
            with self.assertRaisesRegex(RuntimeError, "ADX_TOKEN is not set"):
                Pty("env").create("echo ok")
            os.environ["ADX_TOKEN"] = "environment-key"
            self.assertEqual(ConnectionConfig.from_env(token="").token, "environment-key")

    def test_tunnel_preserves_configured_token_for_tls_only(self):
        for tls in (False, True):
            config = ConnectionConfig(
                server_address="adx.internal:8080", use_tls=tls,
                token="initial", token_provider=lambda: "fresh",
            )
            with (
                self.subTest(tls=tls),
                patch("adx_environment.environment_api.EnvironmentClient.create_info", return_value={
                    "environmentId": "env-1", "status": "running",
                }),
                patch("adx_environment.tunnel_client.TunnelClient") as tunnel,
            ):
                environment = Environment(image="app:1", upstream="127.0.0.1:9000",
                                          connection=config, detached=True)
                self.assertEqual(environment.get_port_auth_headers(), {
                    "Authorization": "Bearer initial", "X-Auth": "initial",
                })
                environment.close()
                self.assertEqual(tunnel.call_args.kwargs["token"], "initial" if tls else None)

    def test_client_token_keeps_configured_value(self):
        config = ConnectionConfig(
            server_address="adx.internal:8080", token="initial", token_provider=lambda: "fresh",
        )
        client = EnvironmentClient(connection=config)
        try:
            self.assertEqual(client.token, "initial")
            self.assertEqual(config.resolved_token(), "fresh")
        finally:
            client.close()
