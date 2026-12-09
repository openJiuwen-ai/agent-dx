"""Data-plane transport tests: identity guardrail, first flight, deadline."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import datetime
import hashlib
import json
import os
import pathlib
import secrets
import ssl
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(1, str(Path(__file__).resolve().parents[1] / "src"))

import certifi  # noqa: E402
import httpx  # noqa: E402

from adx_run.config import ConnectionConfig  # noqa: E402
from adx_run.encoding import decode_percent  # noqa: E402
from adx_run.errors import (  # noqa: E402
    ConfigError,
    InvalidError,
    OutcomeUnknownError,
    PlanValidationError,
    ResponseLimitExceededError,
    TransportError,
)
from adx_run.transport import (  # noqa: E402
    BindingGuardrail,
    DataPlaneTransport,
    ParameterFirstFlight,
)

TOKEN = "tenant-token-abcdef0123456789"
ENDPOINT = "https://gateway.example:8443"


def make_http_client(handler) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        base_url=ENDPOINT, transport=httpx.MockTransport(handler), follow_redirects=False
    )


def make_transport(handler, *, parameters=None, binding_id=None, timeout=30.0, token=TOKEN, ws_connector=None):
    client = make_http_client(handler)
    guardrail = BindingGuardrail(binding_id) if binding_id else None
    transport = DataPlaneTransport(
        client,
        template="assistant",
        reference="1",
        timeout_seconds=timeout,
        token=token,
        guardrail=guardrail,
        parameters=parameters,
        ws_connector=ws_connector,
    )
    return transport, client


class BindingGuardrailTests(unittest.TestCase):
    def test_first_capture_wins_and_is_never_cleared(self):
        guardrail = BindingGuardrail()
        self.assertIsNone(guardrail.binding_id)
        guardrail.capture("demo")
        guardrail.capture("other")
        self.assertEqual(guardrail.binding_id, "demo")
        guardrail.capture(None)
        self.assertEqual(guardrail.binding_id, "demo")

    def test_malformed_notice_is_ignored(self):
        guardrail = BindingGuardrail()
        guardrail.capture("%zz")
        guardrail.capture("a b")
        guardrail.capture("%01")
        self.assertIsNone(guardrail.binding_id)

    def test_encoded_id_round_trips(self):
        guardrail = BindingGuardrail()
        guardrail.capture("%E5%8A%A9%E6%89%8B")
        self.assertEqual(guardrail.binding_id, "助手")
        self.assertEqual(guardrail.header_value(), "%E5%8A%A9%E6%89%8B")

    def test_initial_id_is_validated(self):
        self.assertRaises(PlanValidationError, BindingGuardrail, "bad id\n")


class ParameterFirstFlightTests(unittest.TestCase):
    def test_header_disappears_once_pinned(self):
        flight = ParameterFirstFlight({"workspace": "w-user"})
        self.assertEqual(flight.header_value(), "workspace=w-user")
        flight.pin()
        self.assertIsNone(flight.header_value())
        self.assertTrue(flight.pinned)

    def test_no_parameters_yields_no_header(self):
        self.assertIsNone(ParameterFirstFlight(None).header_value())
        self.assertIsNone(ParameterFirstFlight({}).header_value())


class RequestShapeTests(unittest.IsolatedAsyncioTestCase):
    async def test_full_url_and_headers(self):
        captured: list[httpx.Request] = []

        async def handler(request: httpx.Request) -> httpx.Response:
            captured.append(request)
            return httpx.Response(
                200,
                json={"ok": True},
                headers={"x-adx-binding-id": "demo", "x-trace-id": "trace-1"},
            )

        transport, client = make_transport(handler, parameters={"workspace": "w-user"})
        transport.guardrail.capture("demo")
        transport.parameters_flight.pin()
        response = await transport.business_request(
            "POST", "/chat", content=b'{"q":1}', query=[("x", "1")], headers={"Authorization": "Bearer biz"}
        )
        await client.aclose()
        request = captured[0]
        self.assertEqual(request.method, "POST")
        self.assertTrue(str(request.url).startswith(f"{ENDPOINT}/agent/http/chat?"))
        self.assertIn("target=urn%3Aadx%3Atemplate%3Aassistant%3A1", str(request.url))
        self.assertIn("x=1", str(request.url))
        self.assertEqual(request.headers["x-adx-auth"], f"Bearer {TOKEN}")
        self.assertEqual(request.headers["x-adx-binding-id"], "demo")
        self.assertEqual(request.headers["authorization"], "Bearer biz")
        self.assertNotIn("x-adx-parameters", request.headers)
        self.assertEqual(response.binding_id, "demo")
        self.assertEqual(response.trace_id, "trace-1")
        self.assertEqual(json.loads(await response.read_all(1024)), {"ok": True})

    async def test_first_flight_sends_parameters_header(self):
        captured: list[httpx.Request] = []

        async def handler(request: httpx.Request) -> httpx.Response:
            captured.append(request)
            return httpx.Response(200, json={}, headers={"x-adx-binding-id": "demo"})

        transport, client = make_transport(handler, parameters={"workspace": "w-user"})
        await transport.business_request("GET", "/")
        await client.aclose()
        self.assertEqual(captured[0].headers["x-adx-parameters"], "workspace=w-user")

    async def test_unicode_target_is_double_encoded_in_query(self):
        captured: list[httpx.Request] = []

        async def handler(request: httpx.Request) -> httpx.Response:
            captured.append(request)
            return httpx.Response(200, json={})

        client = make_http_client(handler)
        transport = DataPlaneTransport(client, template="助手", reference="prod", timeout_seconds=30.0)
        await transport.business_request("GET", "/")
        await client.aclose()
        url = str(captured[0].url)
        self.assertIn("target=urn%3Aadx%3Atemplate%3A%25E5%258A%25A9%25E6%2589%258B%3Aprod", url)

    async def test_reserved_headers_are_rejected_locally(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={})

        transport, client = make_transport(handler)
        for header in ("X-ADX-Binding-Id", "x-adx-parameters", "X-ADX-AUTH", "Host", "content-length"):
            with self.subTest(header=header):
                with self.assertRaises(PlanValidationError):
                    await transport.business_request("GET", "/", headers={header: "x"})
        await client.aclose()

    async def test_business_query_and_path_are_validated_locally(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={})

        transport, client = make_transport(handler)
        with self.assertRaises(PlanValidationError):
            await transport.business_request("GET", "chat")
        with self.assertRaises(PlanValidationError):
            await transport.business_request("GET", "/a/../b")
        with self.assertRaises(PlanValidationError):
            await transport.business_request("GET", "/", query=[("target", "urn:adx:template:a:1")])
        with self.assertRaises(PlanValidationError):
            await transport.business_request("CONNECT", "/")
        await client.aclose()

    async def test_path_query_is_merged_with_the_explicit_query(self):
        captured: list[httpx.Request] = []

        async def handler(request: httpx.Request) -> httpx.Response:
            captured.append(request)
            return httpx.Response(200, json={})

        transport, client = make_transport(handler)
        await transport.business_request("POST", "/chat?lang=zh", query=[("lang", "en"), ("x", "1")])
        with self.assertRaises(PlanValidationError):
            await transport.business_request("POST", "/chat?target=urn:adx:template:a:1")
        await client.aclose()
        self.assertEqual(captured[0].url.path, "/agent/http/chat")
        self.assertEqual(captured[0].url.params.get_list("lang"), ["zh", "en"])
        self.assertEqual(captured[0].url.params["x"], "1")
        self.assertEqual(captured[0].url.params["target"], "urn:adx:template:assistant:1")


class ParameterFirstFlightMatrixTests(unittest.IsolatedAsyncioTestCase):
    """The §8.2 matrix: when does the parameters header stop being sent?"""

    async def one_request(self, handler, parameters):
        transport, client = make_transport(handler, parameters=parameters)
        with contextlib.suppress(Exception):  # the matrix only checks the pinning side effect
            await transport.business_request("GET", "/")
        await client.aclose()
        return transport

    async def test_success_pins_parameters(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={}, headers={"x-adx-binding-id": "demo"})

        transport = await self.one_request(handler, {"workspace": "w-user"})
        self.assertTrue(transport.parameters_flight.pinned)

    async def test_platform_error_with_identity_pins_parameters(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            body = {"code": 503, "message": "outer", "error": {"kind": "not_ready", "message": "creating"}}
            return httpx.Response(503, json=body, headers={"x-adx-binding-id": "demo"})

        transport = await self.one_request(handler, {"workspace": "w-user"})
        self.assertTrue(transport.parameters_flight.pinned)
        self.assertEqual(transport.guardrail.binding_id, "demo")

    async def test_platform_error_without_identity_keeps_parameters(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            body = {"code": 400, "message": "outer", "error": {"kind": "invalid", "message": "bad target"}}
            return httpx.Response(400, json=body)

        transport = await self.one_request(handler, {"workspace": "w-user"})
        self.assertFalse(transport.parameters_flight.pinned)
        self.assertIsNone(transport.guardrail.binding_id)

    async def test_platform_error_without_identity_keeps_parameters_for_a_preset_id(self):
        captured: list[httpx.Request] = []

        async def handler(request: httpx.Request) -> httpx.Response:
            captured.append(request)
            if len(captured) == 1:
                body = {"code": 503, "message": "outer", "error": {"kind": "not_ready", "message": "creating"}}
                return httpx.Response(503, json=body)
            return httpx.Response(200, json={})

        transport, client = make_transport(handler, parameters={"workspace": "alice"}, binding_id="demo")
        with contextlib.suppress(Exception):
            await transport.business_request("GET", "/")
        await transport.business_request("GET", "/")
        await client.aclose()
        self.assertEqual([r.headers["x-adx-binding-id"] for r in captured], ["demo", "demo"])
        self.assertEqual([r.headers["x-adx-parameters"] for r in captured], ["workspace=alice"] * 2)

    async def test_transport_error_keeps_parameters(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("refused")

        transport = await self.one_request(handler, {"workspace": "w-user"})
        self.assertFalse(transport.parameters_flight.pinned)
        self.assertIsNone(transport.guardrail.binding_id)

    async def test_timeout_keeps_parameters_and_identity_unknown(self):
        async def slow(request: httpx.Request) -> httpx.Response:
            await asyncio.sleep(0.5)
            return httpx.Response(200, json={})

        transport, client = make_transport(slow, parameters={"workspace": "w-user"}, timeout=0.05)
        with self.assertRaises(OutcomeUnknownError):
            await transport.business_request("GET", "/")
        await client.aclose()
        self.assertFalse(transport.parameters_flight.pinned)
        self.assertIsNone(transport.guardrail.binding_id)
        self.assertIn("original identity", str(OutcomeUnknownError("")))


class DeadlineTests(unittest.IsolatedAsyncioTestCase):
    async def test_timeout_during_send_is_outcome_unknown(self):
        async def slow(request: httpx.Request) -> httpx.Response:
            await asyncio.sleep(0.5)
            return httpx.Response(200, json={})

        transport, client = make_transport(slow, timeout=0.05)
        with self.assertRaises(OutcomeUnknownError):
            await transport.business_request("GET", "/")
        await client.aclose()

    async def test_connection_failure_is_transport_error(self):
        async def refused(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("refused")

        transport, client = make_transport(refused)
        with self.assertRaises(TransportError):
            await transport.business_request("GET", "/")
        await client.aclose()

    async def test_pool_timeout_is_transport_error(self):
        async def exhausted(request: httpx.Request) -> httpx.Response:
            raise httpx.PoolTimeout("pool exhausted")

        transport, client = make_transport(exhausted)
        with self.assertRaises(TransportError) as context:
            await transport.business_request("GET", "/")
        self.assertNotIsInstance(context.exception, OutcomeUnknownError)
        await client.aclose()

    async def test_established_stream_is_not_cut_by_the_deadline(self):
        async def slow_body():
            await asyncio.sleep(0.3)
            yield b"payload"

        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, content=slow_body())

        transport, client = make_transport(handler, timeout=0.05)
        response = await transport.business_request("GET", "/")
        body = await response.read_all(1024)
        await client.aclose()
        self.assertEqual(body, b"payload")

    async def test_stream_failure_is_outcome_unknown(self):
        async def broken_body():
            yield b"partial"
            raise httpx.ReadError("reset")

        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, content=broken_body())

        transport, client = make_transport(handler)
        response = await transport.business_request("GET", "/")
        with self.assertRaises(OutcomeUnknownError):
            await response.read_all(1024)
        await client.aclose()


class ResponseBudgetTests(unittest.IsolatedAsyncioTestCase):
    async def test_read_all_enforces_the_budget(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, content=b"0123456789")

        transport, client = make_transport(handler)
        response = await transport.business_request("GET", "/")
        self.assertEqual(await response.read_all(10), b"0123456789")
        response = await transport.business_request("GET", "/")
        with self.assertRaises(ResponseLimitExceededError):
            await response.read_all(9)
        await client.aclose()


class PlatformErrorClassificationTests(unittest.IsolatedAsyncioTestCase):
    async def test_envelope_body_maps_to_typed_platform_error(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            body = {"code": 400, "message": "outer", "error": {"kind": "invalid", "message": "bad target"}}
            return httpx.Response(400, json=body, headers={"x-trace-id": "trace-9"})

        transport, client = make_transport(handler)
        response = await transport.business_request("GET", "/")
        error = await response.platform_error(token=TOKEN)
        await client.aclose()
        self.assertIsInstance(error, InvalidError)
        self.assertEqual(error.trace_id, "trace-9")

    async def test_business_body_is_not_a_platform_error(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(404, json={"business": "not found"})

        transport, client = make_transport(handler)
        response = await transport.business_request("GET", "/")
        self.assertIsNone(await response.platform_error(token=TOKEN))
        await client.aclose()

    async def test_success_has_no_platform_error(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"ok": True})

        transport, client = make_transport(handler)
        response = await transport.business_request("GET", "/")
        self.assertIsNone(await response.platform_error(token=TOKEN))
        await client.aclose()


class FakeWsConnection:
    def __init__(self, headers: dict[str, str], script: list[str] = ("server-hello",)):
        class Response:
            pass

        self.response = Response()
        self.response.headers = headers
        self.script = list(script)
        self.sent: list[str | bytes] = []
        self.closed = False

    async def send(self, data):
        self.sent.append(data)

    async def recv(self):
        if not self.script:
            raise AssertionError("no scripted message left")
        return self.script.pop(0)

    async def close(self):
        self.closed = True


class WsConnectTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        # The default connector honors the proxy environment variables: its
        # tests must reach the local server directly, whatever proxy the
        # machine running them declares.
        names = ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy")
        patcher = mock.patch.dict(os.environ, {name: "" for name in names})
        patcher.start()
        self.addCleanup(patcher.stop)

    async def test_url_headers_and_identity_capture(self):
        captured: dict[str, object] = {}

        async def connector(url: str, headers: dict[str, str]):
            captured["url"] = url
            captured["headers"] = headers
            return FakeWsConnection({"x-adx-binding-id": "demo", "x-trace-id": "trace-ws"})

        transport, client = make_transport(
            _unused_ws_handler(), parameters={"workspace": "w-user"}, ws_connector=connector
        )
        connection = await transport.ws_connect("/room", extra_headers={"Authorization": "Bearer biz"})
        await client.aclose()
        self.assertEqual(
            str(captured["url"]),
            "wss://gateway.example:8443/agent/ws/room?target=urn%3Aadx%3Atemplate%3Aassistant%3A1",
        )
        headers = captured["headers"]
        self.assertEqual(headers["x-adx-auth"], f"Bearer {TOKEN}")
        self.assertEqual(headers["x-adx-parameters"], "workspace=w-user")
        self.assertEqual(headers["Authorization"], "Bearer biz")
        self.assertEqual(connection.binding_id, "demo")
        self.assertEqual(connection.trace_id, "trace-ws")

    async def test_ws_path_query_is_kept_and_routing_keys_are_rejected(self):
        captured: dict[str, object] = {}

        async def connector(url: str, headers: dict[str, str]):
            captured["url"] = url
            return FakeWsConnection({})

        transport, client = make_transport(_unused_ws_handler(), ws_connector=connector)
        await transport.ws_connect("/room?lang=zh")
        with self.assertRaises(PlanValidationError):
            await transport.ws_connect("/room?target=urn:adx:template:a:1")
        await client.aclose()
        self.assertEqual(
            str(captured["url"]),
            "wss://gateway.example:8443/agent/ws/room?target=urn%3Aadx%3Atemplate%3Aassistant%3A1&lang=zh",
        )

    async def test_ws_and_http_encode_the_same_target_and_business_query(self):
        captured: list[httpx.URL] = []

        async def handler(request: httpx.Request) -> httpx.Response:
            captured.append(request.url)
            return httpx.Response(200, json={})

        async def connector(url: str, headers: dict[str, str]):
            captured.append(httpx.URL(url))
            return FakeWsConnection({})

        # Colons, a percent sign and non-ASCII in the template name, a colon in
        # the business path, and a business query carried by that path.
        client = make_http_client(handler)
        transport = DataPlaneTransport(
            client,
            template="team:demo%中文",
            reference="1",
            port=8080,
            timeout_seconds=30.0,
            ws_connector=connector,
        )
        path = "/chat:v2?lang=zh&q=a+b"
        await transport.business_request("POST", path)
        await transport.ws_connect(path)
        await client.aclose()
        http_url, ws_url = captured
        self.assertEqual((http_url.path, ws_url.path), ("/agent/http/chat:v2", "/agent/ws/chat:v2"))
        self.assertEqual((ws_url.scheme, ws_url.host, ws_url.port), ("wss", http_url.host, http_url.port))
        # Same query, same order, same encoding on both transports.
        self.assertEqual(ws_url.params, http_url.params)
        # The target is one query value. The gateway form-decodes the query
        # once (the value below), splits the URN on ":" and decodes each
        # segment: the colon inside the template name is still %3A at that
        # point, so the URN has exactly the five parts the parser expects.
        target = ws_url.params["target"]
        self.assertEqual(target, "urn:adx:template:team%3Ademo%25%E4%B8%AD%E6%96%87:1")
        parts = target.split(":")
        self.assertEqual(len(parts), 5)
        self.assertEqual(decode_percent(parts[3], "template"), "team:demo%中文")
        self.assertEqual(decode_percent(parts[4], "reference"), "1")
        self.assertEqual(ws_url.params["port"], "8080")
        self.assertEqual(ws_url.params.get_list("lang"), ["zh"])
        self.assertEqual(ws_url.params["q"], "a b")

    async def test_connection_delegates_and_closes(self):
        fake = FakeWsConnection({"x-adx-binding-id": "demo"}, script=["hello"])

        async def connector(url: str, headers: dict[str, str]):
            return fake

        transport, client = make_transport(_unused_ws_handler(), ws_connector=connector)
        connection = await transport.ws_connect()
        await client.aclose()
        await connection.send_text("ping")
        await connection.send_bytes(b"\x01")
        self.assertEqual(await connection.receive(), "hello")
        await connection.close()
        self.assertEqual(fake.sent, ["ping", b"\x01"])
        self.assertTrue(fake.closed)

    async def test_ws_failure_is_transport_error(self):
        async def connector(url: str, headers: dict[str, str]):
            raise OSError("refused")

        transport, client = make_transport(_unused_ws_handler(), ws_connector=connector)
        with self.assertRaises(TransportError):
            await transport.ws_connect()
        await client.aclose()

    async def test_reserved_extra_headers_are_rejected(self):
        async def connector(url: str, headers: dict[str, str]):
            return FakeWsConnection({})

        transport, client = make_transport(_unused_ws_handler(), ws_connector=connector)
        with self.assertRaises(PlanValidationError):
            await transport.ws_connect("/", extra_headers={"X-ADX-Binding-Id": "x"})
        await client.aclose()

    async def test_default_connector_rejects_an_untrusted_certificate_by_default(self):
        # Without a private CA the handshake is verified against the system
        # trust store, which does not know the throwaway certificate.
        endpoint, _ca_file = await self.start_tls_server()
        client = ConnectionConfig(endpoint=endpoint).build_client()
        transport = DataPlaneTransport(client, template="assistant", reference="1", timeout_seconds=30.0)
        try:
            with self.assertRaises(TransportError) as caught:
                await asyncio.wait_for(transport.ws_connect("/"), 10)
        finally:
            await client.aclose()
        self.assertIn("CERTIFICATE_VERIFY_FAILED", str(caught.exception))

    async def test_default_connector_completes_wss_with_the_private_ca(self):
        endpoint, ca_file = await self.start_tls_server()
        client = ConnectionConfig(endpoint=endpoint, ca=ca_file).build_client()
        transport = DataPlaneTransport(
            client, template="assistant", reference="1", timeout_seconds=30.0, ca=ca_file
        )
        try:
            connection = await asyncio.wait_for(transport.ws_connect("/"), 10)
            await connection.send_text("hello over TLS")
            self.assertEqual(await asyncio.wait_for(connection.receive(), 10), "hello over TLS")
            await connection.close()
        finally:
            await client.aclose()

    async def start_tls_server(self) -> tuple[str, str]:
        """A local ``wss://`` echo server with a throwaway certificate: (endpoint, CA file)."""
        from websockets.asyncio.server import serve

        async def echo(websocket):
            async for message in websocket:
                await websocket.send(message)

        async def close(server):
            server.close()
            await server.wait_closed()

        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        certificate, private_key = self_signed_pair()
        cert_file, key_file = (f"{directory.name}/{name}" for name in ("cert.pem", "key.pem"))
        pathlib.Path(cert_file).write_text(certificate, encoding="ascii")
        pathlib.Path(key_file).write_text(private_key, encoding="ascii")
        server_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server_tls.load_cert_chain(cert_file, key_file)
        server = await serve(echo, "127.0.0.1", 0, ssl=server_tls)
        self.addAsyncCleanup(close, server)
        port = server.sockets[0].getsockname()[1]
        return f"https://127.0.0.1:{port}", cert_file

    async def test_default_connector_allows_plaintext_ws_only_when_explicitly_enabled(self):
        from websockets.asyncio.server import serve

        async def echo(websocket):
            async for message in websocket:
                await websocket.send(message)

        server = await serve(echo, "127.0.0.1", 0)
        try:
            port = server.sockets[0].getsockname()[1]
            with self.assertRaises(ConfigError):
                ConnectionConfig(endpoint=f"http://127.0.0.1:{port}")
            client = ConnectionConfig(endpoint=f"http://127.0.0.1:{port}", allow_http=True).build_client()
            try:
                # A configured CA changes nothing without TLS: ``ssl`` is never
                # passed for ws:// (the library rejects that too).
                transport = DataPlaneTransport(
                    client, template="assistant", reference="1", timeout_seconds=30.0, ca=certifi.where()
                )
                connection = await transport.ws_connect("/")
                await connection.send_text("hello")
                self.assertEqual(await asyncio.wait_for(connection.receive(), 2), "hello")
                await connection.close()
            finally:
                await client.aclose()
        finally:
            server.close()
            await server.wait_closed()

    async def test_refused_handshake_is_a_transport_error(self):
        from websockets.exceptions import WebSocketException

        class Refused(WebSocketException):
            pass

        async def refusing_connect(url: str, **kwargs):
            raise Refused("the service rejected the upgrade")

        with mock.patch("websockets.asyncio.client.connect", refusing_connect):
            transport, client = make_transport(_unused_ws_handler())
            with self.assertRaises(TransportError):
                await transport.ws_connect("/")
            await client.aclose()


def _unused_ws_handler():
    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={})

    return handler


# ------------------------------------------------------ TLS helper (stdlib only)

_P256 = 0xFFFFFFFF00000001000000000000000000000000FFFFFFFFFFFFFFFFFFFFFFFF
_N256 = 0xFFFFFFFF00000000FFFFFFFFFFFFFFFFBCE6FAADA7179E84F3B9CAC2FC632551
_G256 = (
    0x6B17D1F2E12C4247F8BCE6E563A440F277037D812DEB33A0F4A13945D898C296,
    0x4FE342E2FE1A7F9B8EE7EB4A7C0F9E162BCE33576B315ECECBB6406837BF51F5,
)
# DER-encoded object identifiers used by the certificate below.
_CN = bytes.fromhex("0603550403")  # 2.5.4.3 commonName
_EC_PUBLIC_KEY = bytes.fromhex("06072a8648ce3d0201")  # 1.2.840.10045.2.1
_PRIME256V1 = bytes.fromhex("06082a8648ce3d030107")  # 1.2.840.10045.3.1.7
_ECDSA_SHA256 = bytes.fromhex("06082a8648ce3d040302")  # 1.2.840.10045.4.3.2
_SUBJECT_ALT_NAME = bytes.fromhex("0603551d11")  # 2.5.29.17


def _tlv(tag: int, body: bytes) -> bytes:
    """One DER tag-length-value; long-form lengths are used above 127 bytes."""
    if len(body) < 0x80:
        return bytes((tag, len(body))) + body
    length = len(body).to_bytes((len(body).bit_length() + 7) // 8, "big")
    return bytes((tag, 0x80 | len(length))) + length + body


def _seq(*parts: bytes) -> bytes:
    return _tlv(0x30, b"".join(parts))


def _int(value: int) -> bytes:
    """A DER INTEGER (a leading zero byte only when the sign bit would be set)."""
    return _tlv(0x02, value.to_bytes((value.bit_length() + 8) // 8, "big"))


def _point_add(p: tuple[int, int], q: tuple[int, int]) -> tuple[int, int]:
    if p == q:
        slope = (3 * p[0] * p[0] - 3) * pow(2 * p[1], -1, _P256) % _P256  # a = -3
    else:
        slope = (q[1] - p[1]) * pow(q[0] - p[0], -1, _P256) % _P256
    x = (slope * slope - p[0] - q[0]) % _P256
    return x, (slope * (p[0] - x) - p[1]) % _P256


def _point_mul(scalar: int, point: tuple[int, int]) -> tuple[int, int]:
    result = None
    while scalar:
        if scalar & 1:
            result = point if result is None else _point_add(result, point)
        point = _point_add(point, point)
        scalar >>= 1
    return result


def _sign(private: int, data: bytes) -> bytes:
    """ECDSA over P-256 with SHA-256 (not constant-time: a throwaway test key)."""
    digest = int.from_bytes(hashlib.sha256(data).digest(), "big")
    while True:
        nonce = 1 + secrets.randbelow(_N256 - 1)
        r = _point_mul(nonce, _G256)[0] % _N256
        s = pow(nonce, -1, _N256) * (digest + r * private) % _N256
        if r and s:
            return _seq(_int(r), _int(s))


def self_signed_pair() -> tuple[str, str]:
    """A throwaway self-signed certificate and key for 127.0.0.1, as PEM text.

    Built with the standard library only, so the tests need no crypto
    dependency and the repository carries no key material.
    """
    private = 1 + secrets.randbelow(_N256 - 1)
    public = b"\x04" + b"".join(
        coordinate.to_bytes(32, "big") for coordinate in _point_mul(private, _G256)
    )
    now = datetime.datetime.now(datetime.timezone.utc)

    def moment(when):
        return _tlv(0x17, when.strftime("%y%m%d%H%M%SZ").encode("ascii"))  # UTCTime

    name = _seq(_tlv(0x31, _seq(_CN, _tlv(0x0C, b"localhost"))))  # issuer = subject: self-signed

    def bit_string(data):
        return _tlv(0x03, b"\x00" + data)

    tbs = _seq(
        _tlv(0xA0, _int(2)),  # version 3
        _int(secrets.randbelow(2**63)),
        _seq(_ECDSA_SHA256),
        name,
        _seq(moment(now - datetime.timedelta(days=1)), moment(now + datetime.timedelta(days=1))),
        name,
        _seq(_seq(_EC_PUBLIC_KEY, _PRIME256V1), bit_string(public)),
        # subjectAltName: DNS localhost and IP 127.0.0.1, for hostname verification.
        _tlv(0xA3, _seq(_seq(_SUBJECT_ALT_NAME, _tlv(0x04, _seq(
            _tlv(0x82, b"localhost"), _tlv(0x87, b"\x7f\x00\x00\x01")
        ))))),
    )
    certificate = _seq(tbs, _seq(_ECDSA_SHA256), bit_string(_sign(private, tbs)))
    key = _seq(
        _int(1),
        _tlv(0x04, private.to_bytes(32, "big")),
        _tlv(0xA0, _PRIME256V1),
        _tlv(0xA1, bit_string(public)),
    )

    def pem(label, der):
        body = base64.encodebytes(der).decode("ascii")
        return f"-----BEGIN {label}-----\n{body}-----END {label}-----\n"

    return pem("CERTIFICATE", certificate), pem("EC PRIVATE KEY", key)


class PartialBodyCacheTests(unittest.IsolatedAsyncioTestCase):
    async def test_read_all_never_returns_a_cached_prefix_after_a_failure(self):
        # A stream that fails mid-body, or one closed early: what the cache
        # holds is a prefix, and a later read_all reports the unknown outcome
        # instead of presenting the prefix as the full body.
        from adx_run.errors import OutcomeUnknownError as Unknown

        class BrokenStream(httpx.ByteStream):
            def __init__(self):
                super().__init__(b"partial-")

            async def __aiter__(self):
                yield b"partial-"
                raise httpx.ReadError("stream broke mid-body")

        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, stream=BrokenStream())

        transport, client = make_transport(handler)
        business = await transport.business_request("POST", "/")
        with self.assertRaises(Unknown):
            await business.read_all(1024)
        # The second call does not silently succeed with the cached prefix.
        with self.assertRaises(Unknown):
            await business.read_all(1024)
        await client.aclose()


class RequestDeadlineTests(unittest.IsolatedAsyncioTestCase):
    async def test_the_request_carries_no_read_timeout(self):
        # The deadline ends at the response headers (enforced by the
        # transport around the send); an established body is never cut by
        # whatever read timeout the client was built with.
        captured: list[httpx.Request] = []

        async def handler(request: httpx.Request) -> httpx.Response:
            captured.append(request)
            return httpx.Response(200, stream=httpx.ByteStream(b"{}"))

        transport, client = make_transport(handler)
        await transport.business_request("POST", "/")
        await client.aclose()
        self.assertEqual(captured[0].extensions["timeout"]["read"], None)

    async def test_a_refused_upgrade_still_captures_the_binding_identity(self):
        # A rejected upgrade answered with the identity header keeps it: a
        # retry of the same operation reuses the server's binding. The header
        # rides on the classified error exactly as the default connector
        # attaches it from the refused HTTP response.
        from adx_run.errors import NotReadyError

        async def connector(url: str, headers: dict[str, str]):
            error = NotReadyError("creating", status=503)
            error.raw_binding_header = "server-bound"  # type: ignore[attr-defined]
            raise error

        transport, client = make_transport(
            _unused_ws_handler(), ws_connector=connector, parameters={"a": "1"}
        )
        with self.assertRaises(NotReadyError):
            await transport.ws_connect("/room")
        await client.aclose()
        self.assertEqual(transport.guardrail.binding_id, "server-bound")
        self.assertTrue(transport.guardrail.confirmed)

    async def test_a_typed_upgrade_rejection_pins_the_parameter_first_flight(self):
        # The refused upgrade's typed envelope confirmed the binding identity:
        # exactly like the HTTP data plane, the parameters stop flying — the
        # next request no longer carries X-ADX-Parameters.
        from adx_run.errors import NotReadyError

        async def connector(url: str, headers: dict[str, str]):
            error = NotReadyError("creating", status=503)
            error.raw_binding_header = "server-bound"  # type: ignore[attr-defined]
            raise error

        captured: list[httpx.Request] = []

        async def handler(request: httpx.Request) -> httpx.Response:
            captured.append(request)
            return httpx.Response(200, json={}, headers={"x-adx-binding-id": "server-bound"})

        transport, client = make_transport(
            handler, ws_connector=connector, parameters={"workspace": "w-user"}
        )
        with self.assertRaises(NotReadyError):
            await transport.ws_connect("/room")
        await transport.business_request("GET", "/")
        await client.aclose()
        self.assertTrue(transport.parameters_flight.pinned)
        self.assertNotIn("x-adx-parameters", captured[0].headers)

    async def test_a_plain_upgrade_rejection_keeps_identity_and_pins_parameters(self):
        # A plain-text rejection (no platform envelope) whose HTTP answer
        # carries the binding header: the identity is captured and the
        # parameters pinned, as the default connector attaches it.
        async def connector(url: str, headers: dict[str, str]):
            error = OSError("WebSocket handshake rejected with HTTP 503")
            error.raw_binding_header = "server-bound"  # type: ignore[attr-defined]
            raise error

        transport, client = make_transport(
            _unused_ws_handler(), ws_connector=connector, parameters={"workspace": "w-user"}
        )
        with self.assertRaises(TransportError):
            await transport.ws_connect("/room")
        await client.aclose()
        self.assertEqual(transport.guardrail.binding_id, "server-bound")
        self.assertTrue(transport.guardrail.confirmed)
        self.assertTrue(transport.parameters_flight.pinned)
        self.assertIsNone(transport.parameters_flight.header_value())

    async def test_a_rejection_without_identity_keeps_the_parameters_in_flight(self):
        # A rejection that names no binding confirms nothing: the parameters
        # still fly on the next request.
        async def connector(url: str, headers: dict[str, str]):
            raise OSError("WebSocket handshake rejected with HTTP 500")

        transport, client = make_transport(
            _unused_ws_handler(), ws_connector=connector, parameters={"workspace": "w-user"}
        )
        with self.assertRaises(TransportError):
            await transport.ws_connect("/room")
        await client.aclose()
        self.assertFalse(transport.guardrail.confirmed)
        self.assertFalse(transport.parameters_flight.pinned)
        self.assertEqual(transport.parameters_flight.header_value(), "workspace=w-user")

    async def test_the_default_connector_plain_rejection_still_names_the_binding(self):
        # The production connector meets a plain (non-envelope) HTTP rejection
        # whose answer carries the identity header: ws_connect() raises a
        # TransportError with the binding captured and the parameters pinned.

        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await reader.readuntil(b"\r\n\r\n")
            writer.write(
                b"HTTP/1.1 503 Service Unavailable\r\n"
                b"X-ADX-Binding-Id: server-bound\r\nContent-Length: 0\r\n\r\n"
            )
            await writer.drain()
            writer.close()

        server = await asyncio.start_server(handle, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        client = httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", trust_env=False)
        transport = DataPlaneTransport(
            client,
            template="assistant",
            reference="1",
            timeout_seconds=5.0,
            parameters={"workspace": "w-user"},
        )
        # The WebSocket client honors the proxy variables; this test connects
        # to a local server and must not be routed by whatever the machine
        # running it declares.
        names = (
            "HTTP_PROXY",
            "HTTPS_PROXY",
            "ALL_PROXY",
            "NO_PROXY",
            "http_proxy",
            "https_proxy",
            "all_proxy",
            "no_proxy",
        )
        try:
            with mock.patch.dict(os.environ, {name: "" for name in names}):
                with self.assertRaises(TransportError):
                    await transport.ws_connect("/")
        finally:
            await client.aclose()
            server.close()
            await server.wait_closed()
        self.assertEqual(transport.guardrail.binding_id, "server-bound")
        self.assertTrue(transport.guardrail.confirmed)
        self.assertTrue(transport.parameters_flight.pinned)


if __name__ == "__main__":
    unittest.main()
