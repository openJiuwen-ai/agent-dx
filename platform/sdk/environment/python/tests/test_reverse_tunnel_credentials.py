"""Credential compatibility against real plaintext WebSocket listeners."""

import asyncio
import os
import unittest
from http import HTTPStatus
from unittest.mock import patch

from websockets.asyncio.server import serve

from adx_environment import ConnectionConfig, Environment


class ReverseTunnelCredentialTests(unittest.IsolatedAsyncioTestCase):
    async def test_https_control_plane_keeps_plaintext_tunnel_anonymous(self):
        for from_env in (False, True):
            with self.subTest(from_env=from_env):
                await self._check_handshake(control_tls=True, from_env=from_env)

    async def test_http_control_plane_keeps_plaintext_tunnel_anonymous(self):
        for from_env in (False, True):
            with self.subTest(from_env=from_env):
                await self._check_handshake(control_tls=False, from_env=from_env)

    async def _check_handshake(self, *, control_tls, from_env, token="control-key"):
        requests = []

        def check_credentials(connection, request):
            headers = request.headers
            requests.append((headers.get("Authorization"), headers.get("X-Auth")))
            if any(requests[-1]):
                return connection.respond(
                    HTTPStatus.BAD_REQUEST,
                    "credentials are not accepted on the plaintext listener",
                )
            return None

        async def peer(connection):
            await connection.wait_closed()

        async with serve(peer, "127.0.0.1", 0, process_request=check_credentials) as server:
            gateway = f"127.0.0.1:{server.sockets[0].getsockname()[1]}"
            config = ConnectionConfig(
                server_address="control.invalid:443" if control_tls else gateway,
                use_tls=control_tls,
                gateway_address=gateway if control_tls else None,
                token=token,
            )
            variables = {
                "ADX_SERVER_ADDRESS": config.server_address,
                "ADX_TOKEN": token,
            }
            if control_tls:
                variables["ADX_GATEWAY_ADDRESS"] = gateway
            else:
                variables["ADX_TLS"] = "0"

            def create_and_close():
                with Environment(
                    image="app:1", upstream="127.0.0.1:9000", detached=True,
                    connection=None if from_env else config, tunnel_connect_timeout=2,
                ) as environment:
                    self.assertEqual(environment.id, "env-1")
                    self.assertEqual(
                        environment.get_port_auth_headers(),
                        {"Authorization": f"Bearer {token}", "X-Auth": token},
                    )

            with (
                patch.dict(os.environ, variables, clear=True),
                patch("adx_environment.environment_api.EnvironmentClient.create_info", return_value={
                    "environmentId": "env-1", "status": "running",
                }),
            ):
                await asyncio.to_thread(create_and_close)

        self.assertEqual(requests, [(None, None)])
