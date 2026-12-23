"""Focused reverse-tunnel client protocol tests."""

import asyncio
import base64
import gzip
import json
import logging
import os
import ssl
import threading
import unittest
from socketserver import ThreadingMixIn
from typing import ClassVar
from wsgiref.simple_server import WSGIRequestHandler, WSGIServer, make_server
from unittest import mock

from adx_environment import tunnel_client
from adx_environment.tunnel_client import TunnelClient
from adx_environment.tunnel_protocol import BinaryEnvelope, BinaryKind, hello_frame
from websockets.asyncio.server import serve
from websockets.protocol import State

# Protocol tests assert on the client's negotiated internals directly.
# pylint: disable=protected-access


class RecordingUpstream:
    requests: ClassVar[list] = []
    block_started: ClassVar[threading.Event] = threading.Event()
    block_release: ClassVar[threading.Event] = threading.Event()

    @classmethod
    def handle(cls, environ, start_response):
        method, path = environ["REQUEST_METHOD"], environ["PATH_INFO"]
        if method == "HEAD":
            start_response("200 OK", [("Content-Length", "100000")])
            return []
        headers = environ["test.request_headers"]
        body = environ["wsgi.input"].read(int(environ.get("CONTENT_LENGTH") or 0))
        cls.requests.append((path, headers, body))
        response_headers = []
        if path == "/block":
            cls.block_started.set()
            cls.block_release.wait(timeout=5)
            response = b"released"
        elif method == "GET":
            start_response("200 OK", [("Content-Type", "text/event-stream")])
            return [b"data: first\n\n", b"data: second\n\n"]
        elif path == "/gzip":
            response = gzip.compress(b"compressed-response")
            response_headers.extend([
                ("Content-Encoding", "gzip"), ("Content-Length", str(len(response))),
                ("Set-Cookie", "session=one; Path=/"), ("Set-Cookie", "theme=dark; Path=/"),
            ])
        else:
            response = b"ok"
            if path == "/set-cookie":
                response_headers.append(("Set-Cookie", "session=leaked; Path=/"))
        start_response("200 OK", response_headers)
        return [response]


class ThreadedWSGIServer(ThreadingMixIn, WSGIServer):
    daemon_threads = True


class QuietWSGIHandler(WSGIRequestHandler):
    def get_environ(self):
        environ = super().get_environ()
        environ["test.request_headers"] = self.headers
        return environ

    def log_message(self, *_args):
        return


class ProtocolClientFixture(TunnelClient):
    """Drive one connection directly for protocol-level fault injection."""

    async def relay(self, websocket):
        await self._proxy_loop(websocket)

    def finish(self):
        self._stopping.set()

    @property
    def configured_limit(self):
        return self._max_inflight


class _FrameWebSocket:
    def __init__(self):
        self._incoming = asyncio.Queue()
        self.sent = asyncio.Queue()
        self.closed = asyncio.Event()

    def __aiter__(self):
        return self

    async def __anext__(self):
        message = await self._incoming.get()
        if message is None:
            raise StopAsyncIteration
        return message if isinstance(message, bytes) else json.dumps(message)

    async def send(self, message):
        await self.sent.put(
            message if isinstance(message, bytes) else json.loads(message)
        )

    async def close(self):
        self.closed.set()
        self.close_input()

    def feed(self, frame):
        self._incoming.put_nowait(frame)

    def close_input(self):
        self._incoming.put_nowait(None)


class TunnelConcurrencyConfigTests(unittest.TestCase):
    def test_rejects_out_of_range_limits(self):
        for value in (0, -1, 65, 1024, True, 1.5, "32"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                TunnelClient("localhost:9000", max_inflight=value)
        for value in ("0", "-1", "65", "1024", "invalid"):
            with self.subTest(env=value), mock.patch.dict(os.environ, {"ADX_TUNNEL_MAX_INFLIGHT": value}):
                with self.assertRaises(ValueError):
                    TunnelClient("localhost:9000")


class TunnelClientRequestTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        RecordingUpstream.requests = []
        RecordingUpstream.block_started = threading.Event()
        RecordingUpstream.block_release = threading.Event()
        self.server = make_server(
            "127.0.0.1", 0, RecordingUpstream.handle,
            server_class=ThreadedWSGIServer, handler_class=QuietWSGIHandler,
        )
        self.server_thread = threading.Thread(
            target=self.server.serve_forever,
            daemon=True,
        )
        self.server_thread.start()

    async def asyncTearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.server_thread.join(timeout=2)

    async def test_pair_headers_preserve_duplicates_and_strip_hop_by_hop(self):
        payload = b"request-body"
        frame = {
            "type": "http_req",
            "id": "request-1",
            "method": "POST",
            "path": "/headers",
            "headers": [
                ["Connection", "close, X-First-Hop"],
                ["Connection", "X-Second-Hop"],
                ["X-First-Hop", "drop-one"],
                ["X-Second-Hop", "drop-two"],
                ["Transfer-Encoding", "chunked"],
                ["Content-Length", "999"],
                ["X-Tag", "first"],
                ["X-Tag", "second"],
                ["Authorization", "Bearer test"],
                ["Content-Type", "application/octet-stream"],
            ],
            "body": base64.b64encode(payload).decode("ascii"),
        }
        websocket = _FrameWebSocket()
        websocket.feed(frame)
        client = TunnelClient(
            upstream=f"127.0.0.1:{self.server.server_port}",
        )

        proxy_task = asyncio.create_task(client._proxy_loop(websocket))
        try:
            response = await asyncio.wait_for(websocket.sent.get(), timeout=2)
        finally:
            websocket.close_input()
            await asyncio.wait_for(proxy_task, timeout=2)

        self.assertEqual(response["type"], "http_resp")
        self.assertEqual(len(RecordingUpstream.requests), 1)
        _, headers, body = RecordingUpstream.requests[0]
        self.assertEqual(body, payload)
        self.assertEqual(headers.get_all("X-Tag"), ["first", "second"])
        self.assertIsNone(headers.get("X-First-Hop"))
        self.assertIsNone(headers.get("X-Second-Hop"))
        self.assertIsNone(headers.get("Transfer-Encoding"))
        self.assertEqual(headers.get("Content-Length"), str(len(payload)))
        self.assertEqual(headers.get("Authorization"), "Bearer test")
        self.assertEqual(
            headers.get("Content-Type"),
            "application/octet-stream",
        )

    async def test_legacy_headers_round_trip_and_cached_response(self):
        frame = {
            "type": "http_req", "id": "legacy-request", "method": "POST",
            "path": "/headers", "headers": {
                "Connection": "X-Local", "X-Local": "drop",
                "Authorization": "Bearer legacy", "Content-Length": "999",
            }, "body": base64.b64encode(b"legacy-body").decode("ascii"),
        }
        websocket = _FrameWebSocket()
        client = TunnelClient(upstream=f"127.0.0.1:{self.server.server_port}")
        task = asyncio.create_task(client._proxy_loop(websocket))
        try:
            websocket.feed(frame)
            first = await asyncio.wait_for(websocket.sent.get(), timeout=2)
            self.assertEqual(first["type"], "http_resp")
            self.assertIsInstance(first["headers"], dict)
            self.assertEqual(base64.b64decode(first["body"]), b"ok")
            websocket.feed(frame)
            cached = await asyncio.wait_for(websocket.sent.get(), timeout=2)
            self.assertEqual(cached, first)
            self.assertEqual(len(RecordingUpstream.requests), 1)
            _, headers, body = RecordingUpstream.requests[0]
            self.assertEqual(body, b"legacy-body")
            self.assertEqual(headers["Authorization"], "Bearer legacy")
            self.assertIsNone(headers.get("X-Local"))
            self.assertEqual(headers["Content-Length"], str(len(body)))
        finally:
            websocket.close_input()
            await asyncio.wait_for(task, timeout=2)

    async def test_v2_streams_request_and_response_with_binary_chunks(self):
        request_id = "00112233-4455-6677-8899-aabbccddeeff"
        payload = b"a" * 100_000
        websocket = _FrameWebSocket()
        websocket.feed(hello_frame(max_inflight=16))
        websocket.feed(
            {
                "type": "http_req_begin",
                "id": request_id,
                "method": "POST",
                "path": "/stream",
                "headers": [["Content-Type", "application/octet-stream"]],
                "content_length": len(payload),
            }
        )
        websocket._incoming.put_nowait(
            BinaryEnvelope(
                request_id=request_id,
                kind=BinaryKind.HTTP_REQUEST_DATA,
                payload=payload[:65536],
                offset=0,
            ).encode()
        )
        websocket._incoming.put_nowait(
            BinaryEnvelope(
                request_id=request_id,
                kind=BinaryKind.HTTP_REQUEST_DATA,
                payload=payload[65536:],
                offset=65536,
            ).encode()
        )
        websocket.feed({"type": "http_req_end", "id": request_id})
        client = TunnelClient(
            upstream=f"127.0.0.1:{self.server.server_port}",
        )

        proxy_task = asyncio.create_task(client._proxy_loop(websocket))
        initial_window = await asyncio.wait_for(websocket.sent.get(), timeout=2)
        self.assertEqual(
            initial_window,
            {
                "type": "window",
                "id": request_id,
                "credits": 16,
                "ack_offset": 0,
            },
        )
        returned_credits = 0
        while True:
            response_begin = await asyncio.wait_for(websocket.sent.get(), timeout=2)
            if response_begin["type"] == "http_resp_begin":
                break
            self.assertEqual(response_begin["type"], "window")
            returned_credits += response_begin["credits"]
        self.assertEqual(returned_credits, 2)
        self.assertEqual(response_begin["type"], "http_resp_begin")
        self.assertEqual(response_begin["status"], 200)
        websocket.feed(
            {
                "type": "window",
                "id": request_id,
                "credits": 16,
                "ack_offset": 0,
            }
        )
        response_data = await asyncio.wait_for(websocket.sent.get(), timeout=2)
        self.assertIsInstance(response_data, bytes)
        response_envelope = BinaryEnvelope.decode(response_data)
        self.assertEqual(response_envelope.kind, BinaryKind.HTTP_RESPONSE_DATA)
        self.assertEqual(response_envelope.payload, b"ok")
        self.assertEqual(response_envelope.offset, 0)
        response_end = await asyncio.wait_for(websocket.sent.get(), timeout=2)
        self.assertEqual(response_end, {"type": "http_resp_end", "id": request_id})

        websocket.close_input()
        await asyncio.wait_for(proxy_task, timeout=2)
        self.assertEqual(len(RecordingUpstream.requests), 1)
        _, headers, body = RecordingUpstream.requests[0]
        self.assertEqual(body, payload)
        self.assertEqual(headers.get("Content-Length"), str(len(payload)))

    async def test_failed_stream_absorbs_late_window_data_without_reconnect(self):
        request_id = "00112233-4455-6677-8899-aabbccddeeff"
        websocket = _FrameWebSocket()
        websocket.feed(hello_frame())
        websocket.feed(
            {
                "type": "http_req_begin",
                "id": request_id,
                "method": "POST",
                "path": "/unreachable",
                "headers": [],
                "content_length": 1,
            }
        )
        client = TunnelClient(upstream="127.0.0.1:1")
        proxy_task = asyncio.create_task(client._proxy_loop(websocket))

        window = await asyncio.wait_for(websocket.sent.get(), timeout=2)
        self.assertEqual(window["type"], "window")
        error = await asyncio.wait_for(websocket.sent.get(), timeout=2)
        self.assertEqual(error["type"], "error")
        self.assertEqual(error["id"], request_id)

        websocket._incoming.put_nowait(
            BinaryEnvelope(
                request_id=request_id,
                kind=BinaryKind.HTTP_REQUEST_DATA,
                payload=b"x",
            ).encode()
        )
        websocket.feed({"type": "http_req_end", "id": request_id})
        websocket.feed({"type": "ping", "id": "still-alive", "timestamp": 1})
        pong = await asyncio.wait_for(websocket.sent.get(), timeout=2)
        self.assertEqual(pong["type"], "pong")
        self.assertEqual(pong["id"], "still-alive")

        websocket.close_input()
        await asyncio.wait_for(proxy_task, timeout=2)

    async def test_negotiated_peer_body_limit_rejects_larger_stream(self):
        request_id = "00112233-4455-6677-8899-aabbccddeeff"
        websocket = _FrameWebSocket()
        websocket.feed(hello_frame(max_body_size=1))
        websocket.feed(
            {
                "type": "http_req_begin",
                "id": request_id,
                "method": "POST",
                "path": "/too-large",
                "headers": [],
                "content_length": 2,
            }
        )
        websocket.feed({"type": "ping", "id": "still-alive", "timestamp": 1})
        client = TunnelClient(upstream=f"127.0.0.1:{self.server.server_port}")
        proxy_task = asyncio.create_task(client._proxy_loop(websocket))

        error = await asyncio.wait_for(websocket.sent.get(), timeout=2)
        self.assertEqual(error["type"], "error")
        self.assertIn("exceeds", error["message"])
        pong = await asyncio.wait_for(websocket.sent.get(), timeout=2)
        self.assertEqual(pong["type"], "pong")

        websocket.close_input()
        await asyncio.wait_for(proxy_task, timeout=2)

    async def test_peer_error_cancels_only_its_stream(self):
        request_id = "00112233-4455-6677-8899-aabbccddeeff"
        websocket = _FrameWebSocket()
        websocket.feed(hello_frame())
        websocket.feed(
            {
                "type": "http_req_begin",
                "id": request_id,
                "method": "POST",
                "path": "/stream",
                "headers": [],
                "content_length": 1,
            }
        )
        client = TunnelClient(upstream=f"127.0.0.1:{self.server.server_port}")
        proxy_task = asyncio.create_task(client._proxy_loop(websocket))
        window = await asyncio.wait_for(websocket.sent.get(), timeout=2)
        self.assertEqual(window["type"], "window")

        websocket.feed(
            {"type": "error", "id": request_id, "message": "downstream closed"}
        )
        websocket.feed({"type": "ping", "id": "still-alive", "timestamp": 2})
        pong = await asyncio.wait_for(websocket.sent.get(), timeout=2)
        self.assertEqual(pong["type"], "pong")
        self.assertEqual(pong["id"], "still-alive")

        websocket.close_input()
        await asyncio.wait_for(proxy_task, timeout=2)

    async def test_v2_small_request_streams_unknown_length_response(self):
        request_id = "00112233-4455-6677-8899-aabbccddeeff"
        websocket = _FrameWebSocket()
        websocket.feed(hello_frame())
        websocket.feed(
            {
                "type": "http_req",
                "id": request_id,
                "method": "GET",
                "path": "/events",
                "headers": [],
                "body": "",
            }
        )
        client = TunnelClient(
            upstream=f"127.0.0.1:{self.server.server_port}",
        )

        proxy_task = asyncio.create_task(client._proxy_loop(websocket))
        response_begin = await asyncio.wait_for(websocket.sent.get(), timeout=2)
        self.assertEqual(response_begin["type"], "http_resp_begin")
        self.assertEqual(response_begin["id"], request_id)
        self.assertIsNone(response_begin["content_length"])
        websocket.feed({"type": "window", "id": request_id, "credits": 16})

        streamed = bytearray()
        while True:
            message = await asyncio.wait_for(websocket.sent.get(), timeout=2)
            if isinstance(message, dict):
                self.assertEqual(
                    message,
                    {"type": "http_resp_end", "id": request_id},
                )
                break
            envelope = BinaryEnvelope.decode(message)
            self.assertEqual(envelope.kind, BinaryKind.HTTP_RESPONSE_DATA)
            streamed.extend(envelope.payload)

        websocket.close_input()
        await asyncio.wait_for(proxy_task, timeout=2)
        self.assertEqual(streamed, b"data: first\n\ndata: second\n\n")

    async def test_v2_head_preserves_content_length_without_waiting_for_body(self):
        request_id = "00112233-4455-6677-8899-aabbccddeeff"
        websocket = _FrameWebSocket()
        websocket.feed(hello_frame())
        websocket.feed(
            {
                "type": "http_req",
                "id": request_id,
                "method": "HEAD",
                "path": "/large-metadata",
                "headers": [],
                "body": "",
            }
        )
        client = TunnelClient(upstream=f"127.0.0.1:{self.server.server_port}")
        proxy_task = asyncio.create_task(client._proxy_loop(websocket))
        response_begin = await asyncio.wait_for(websocket.sent.get(), timeout=2)
        self.assertEqual(response_begin["type"], "http_resp_begin")
        self.assertEqual(response_begin["content_length"], 100000)
        response_end = await asyncio.wait_for(websocket.sent.get(), timeout=2)
        self.assertEqual(
            response_end,
            {"type": "http_resp_end", "id": request_id},
        )
        websocket.close_input()
        await asyncio.wait_for(proxy_task, timeout=2)

    async def test_v2_websocket_binary_roundtrip_uses_raw_chunks(self):
        request_id = "00112233-4455-6677-8899-aabbccddeeff"
        payload = b"z" * 100_000

        async def echo(upstream_websocket):
            message = await upstream_websocket.recv()
            self.assertEqual(message, payload)
            await upstream_websocket.send(message)

        async with serve(echo, "127.0.0.1", 0) as upstream_server:
            upstream_port = upstream_server.sockets[0].getsockname()[1]
            websocket = _FrameWebSocket()
            websocket.feed(hello_frame())
            websocket.feed(
                {
                    "type": "ws_connect",
                    "id": request_id,
                    "path": "/binary",
                    "headers": {},
                }
            )
            client = TunnelClient(upstream=f"127.0.0.1:{upstream_port}")
            proxy_task = asyncio.create_task(client._proxy_loop(websocket))
            connected = await asyncio.wait_for(websocket.sent.get(), timeout=2)
            self.assertEqual(
                connected,
                {"type": "ws_connected", "id": request_id},
            )
            websocket._incoming.put_nowait(
                BinaryEnvelope(
                    request_id=request_id,
                    kind=BinaryKind.WS_BINARY_DATA,
                    payload=payload[:65536],
                ).encode()
            )
            websocket._incoming.put_nowait(
                BinaryEnvelope(
                    request_id=request_id,
                    kind=BinaryKind.WS_BINARY_DATA,
                    payload=payload[65536:],
                    end_of_body=True,
                ).encode()
            )

            echoed = bytearray()
            while True:
                message = await asyncio.wait_for(websocket.sent.get(), timeout=2)
                self.assertIsInstance(message, bytes)
                envelope = BinaryEnvelope.decode(message)
                self.assertEqual(envelope.kind, BinaryKind.WS_BINARY_DATA)
                echoed.extend(envelope.payload)
                if envelope.end_of_body:
                    break
            self.assertEqual(echoed, payload)

            websocket.close_input()
            await asyncio.wait_for(proxy_task, timeout=2)

    async def test_v2_websocket_message_limit_is_independent_and_channel_scoped(self):
        request_id = "00112233-4455-6677-8899-aabbccddeeff"

        async def wait_for_close(upstream_websocket):
            await upstream_websocket.wait_closed()

        async with serve(wait_for_close, "127.0.0.1", 0) as upstream_server:
            upstream_port = upstream_server.sockets[0].getsockname()[1]
            websocket = _FrameWebSocket()
            websocket.feed(hello_frame(max_ws_message_size=1))
            websocket.feed(
                {
                    "type": "ws_connect",
                    "id": request_id,
                    "path": "/oversized",
                    "headers": {},
                }
            )
            client = TunnelClient(upstream=f"127.0.0.1:{upstream_port}")
            proxy_task = asyncio.create_task(client._proxy_loop(websocket))
            self.assertEqual(
                await asyncio.wait_for(websocket.sent.get(), timeout=2),
                {"type": "ws_connected", "id": request_id},
            )
            websocket._incoming.put_nowait(
                BinaryEnvelope(
                    request_id=request_id,
                    kind=BinaryKind.WS_BINARY_DATA,
                    payload=b"ab",
                    end_of_body=True,
                ).encode()
            )
            error = await asyncio.wait_for(websocket.sent.get(), timeout=2)
            self.assertEqual(error["type"], "error")
            self.assertEqual(error["id"], request_id)
            self.assertIn("exceeds tunnel limit", error["message"])

            websocket.feed({"type": "ping", "id": "healthy", "timestamp": 1})
            pong = await asyncio.wait_for(websocket.sent.get(), timeout=2)
            self.assertEqual(pong["type"], "pong")
            self.assertEqual(pong["id"], "healthy")
            websocket.close_input()
            await asyncio.wait_for(proxy_task, timeout=2)

    async def test_empty_timeout_errors_preserve_the_exception_type(self):
        for streaming in (False, True):
            with self.subTest(streaming=streaming):
                websocket = _FrameWebSocket()
                websocket.feed(hello_frame())
                frame = {
                    "type": "http_req_begin" if streaming else "http_req",
                    "id": "00112233-4455-6677-8899-aabbccddeeff",
                    "method": "GET", "path": "/timeout", "headers": [],
                    "content_length": 0, "body": "",
                }
                websocket.feed(frame)
                client = ProtocolClientFixture(upstream="127.0.0.1:1")
                with mock.patch.object(tunnel_client.httpx.AsyncClient, "stream",
                                       side_effect=tunnel_client.httpx.PoolTimeout("")):
                    task = asyncio.create_task(client.relay(websocket))
                    try:
                        response = await asyncio.wait_for(websocket.sent.get(), 2)
                        if response["type"] == "window":
                            response = await asyncio.wait_for(websocket.sent.get(), 2)
                        self.assertEqual(response["type"], "error")
                        self.assertIn("PoolTimeout", response["message"])
                    finally:
                        client.finish()
                        websocket.close_input()
                        await asyncio.wait_for(task, 2)

    async def test_max_inflight_rejects_burst_without_spawning_unbounded_tasks(self):
        websocket = _FrameWebSocket()
        websocket.feed(hello_frame(max_inflight=1))
        websocket.feed(
            {
                "type": "http_req",
                "id": "request-1",
                "method": "GET",
                "path": "/block",
                "headers": [],
                "body": "",
            }
        )
        client = TunnelClient(
            upstream=f"127.0.0.1:{self.server.server_port}",
        )
        client._max_inflight = 16
        proxy_task = asyncio.create_task(client._proxy_loop(websocket))
        started = await asyncio.to_thread(RecordingUpstream.block_started.wait, 2)
        self.assertTrue(started)
        websocket.feed(hello_frame(max_inflight=16))
        websocket.feed(
            {
                "type": "http_req",
                "id": "request-2",
                "method": "GET",
                "path": "/block",
                "headers": [],
                "body": "",
            }
        )
        rejected = await asyncio.wait_for(websocket.sent.get(), timeout=2)
        self.assertEqual(rejected["type"], "error")
        self.assertEqual(rejected["id"], "request-2")
        self.assertIn("max_inflight", rejected["message"])

        RecordingUpstream.block_release.set()
        response = await asyncio.wait_for(websocket.sent.get(), timeout=2)
        self.assertEqual(response["type"], "http_resp")
        self.assertEqual(response["id"], "request-1")
        websocket.close_input()
        await asyncio.wait_for(proxy_task, timeout=2)

    async def test_v2_reconnect_keeps_one_upstream_request_for_stable_id(self):
        request_id = "00112233-4455-6677-8899-aabbccddeeff"
        client = TunnelClient(upstream=f"127.0.0.1:{self.server.server_port}")
        client._http_client = tunnel_client.httpx.AsyncClient(
            timeout=tunnel_client._http_timeout_for_tunnel(),
            trust_env=False,
        )

        first = _FrameWebSocket()
        first.feed(hello_frame())
        first.feed(
            {
                "type": "http_req",
                "id": request_id,
                "method": "GET",
                "path": "/block",
                "headers": [],
                "body": "",
            }
        )
        first_task = asyncio.create_task(client._proxy_loop(first))
        self.assertTrue(
            await asyncio.to_thread(RecordingUpstream.block_started.wait, 2)
        )
        first.close_input()
        await asyncio.wait_for(first_task, timeout=2)
        client._resume_state["ws_ready"].clear()

        second = _FrameWebSocket()
        second.feed(hello_frame())
        second.feed(
            {
                "type": "http_req",
                "id": request_id,
                "method": "GET",
                "path": "/block",
                "headers": [],
                "body": "",
            }
        )
        client._ws = second
        client._resume_state["ws_ready"].set()
        second_task = asyncio.create_task(client._proxy_loop(second))
        RecordingUpstream.block_release.set()
        response = await asyncio.wait_for(second.sent.get(), timeout=2)
        self.assertEqual(response["type"], "http_resp")
        self.assertEqual(response["id"], request_id)
        self.assertEqual(len(RecordingUpstream.requests), 1)

        client._stopping.set()
        second.close_input()
        await asyncio.wait_for(second_task, timeout=2)
        await client._close_shared_http_client()

    async def test_response_keeps_raw_gzip_and_duplicate_set_cookie(self):
        websocket = _FrameWebSocket()
        websocket.feed(
            {
                "type": "http_req",
                "id": "gzip-1",
                "method": "POST",
                "path": "/gzip",
                "headers": [],
                "body": "",
            }
        )
        client = TunnelClient(
            upstream=f"127.0.0.1:{self.server.server_port}",
        )

        proxy_task = asyncio.create_task(client._proxy_loop(websocket))
        try:
            response = await asyncio.wait_for(websocket.sent.get(), timeout=2)
        finally:
            websocket.close_input()
            await asyncio.wait_for(proxy_task, timeout=2)

        raw_body = base64.b64decode(response["body"])
        self.assertEqual(gzip.decompress(raw_body), b"compressed-response")
        set_cookies = [
            value for name, value in response["headers"] if name.lower() == "set-cookie"
        ]
        self.assertEqual(
            set_cookies,
            ["session=one; Path=/", "theme=dark; Path=/"],
        )

    async def test_shared_pool_does_not_replay_response_cookies(self):
        websocket = _FrameWebSocket()
        client = TunnelClient(
            upstream=f"127.0.0.1:{self.server.server_port}",
        )
        proxy_task = asyncio.create_task(client._proxy_loop(websocket))
        try:
            websocket.feed(
                {
                    "type": "http_req",
                    "id": "cookie-1",
                    "method": "POST",
                    "path": "/set-cookie",
                    "headers": [],
                    "body": "",
                }
            )
            await asyncio.wait_for(websocket.sent.get(), timeout=2)
            websocket.feed(
                {
                    "type": "http_req",
                    "id": "cookie-2",
                    "method": "POST",
                    "path": "/check-cookie",
                    "headers": [],
                    "body": "",
                }
            )
            await asyncio.wait_for(websocket.sent.get(), timeout=2)
        finally:
            websocket.close_input()
            await asyncio.wait_for(proxy_task, timeout=2)

        self.assertEqual(len(RecordingUpstream.requests), 2)
        _, second_headers, _ = RecordingUpstream.requests[1]
        self.assertIsNone(second_headers.get("Cookie"))

    async def test_explicit_cookie_header_is_forwarded(self):
        websocket = _FrameWebSocket()
        websocket.feed(
            {
                "type": "http_req",
                "id": "cookie-explicit",
                "method": "POST",
                "path": "/check-cookie",
                "headers": [["Cookie", "caller=explicit"]],
                "body": "",
            }
        )
        client = TunnelClient(
            upstream=f"127.0.0.1:{self.server.server_port}",
        )

        proxy_task = asyncio.create_task(client._proxy_loop(websocket))
        try:
            await asyncio.wait_for(websocket.sent.get(), timeout=2)
        finally:
            websocket.close_input()
            await asyncio.wait_for(proxy_task, timeout=2)

        _, headers, _ = RecordingUpstream.requests[0]
        self.assertEqual(headers.get("Cookie"), "caller=explicit")


class TunnelClientRelayCleanupTests(unittest.IsolatedAsyncioTestCase):
    async def _check_relay_cleanup(self, cancel_proxy):
        async def upstream_handler(websocket):
            await websocket.wait_closed()

        async with serve(upstream_handler, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            websocket = _FrameWebSocket()
            websocket.feed(hello_frame())
            websocket.feed({
                "type": "ws_connect",
                "id": "00112233-4455-6677-8899-aabbccddeeff",
                "path": "/cleanup",
                "headers": {},
            })
            client = TunnelClient(upstream=f"127.0.0.1:{port}")
            proxy_task = asyncio.create_task(client._proxy_loop(websocket))
            relays = set()
            try:
                connected = await asyncio.wait_for(websocket.sent.get(), timeout=2)
                self.assertEqual(connected["type"], "ws_connected")
                # Keep strong references so an orphan cannot disappear through GC
                # before its lifecycle is checked.
                relays = {
                    task for task in asyncio.all_tasks()
                    if task.get_coro().__qualname__.endswith((
                        "handle_ws_connect.<locals>.from_upstream",
                        "handle_ws_connect.<locals>.from_environment",
                    ))
                }
                self.assertEqual(len(relays), 2)
                if cancel_proxy:
                    proxy_task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await asyncio.wait_for(proxy_task, timeout=2)
                else:
                    websocket.close_input()
                    await asyncio.wait_for(proxy_task, timeout=2)
                self.assertTrue(
                    all(task.done() for task in relays),
                    "outer tunnel ended with a live WebSocket relay task",
                )
            finally:
                proxy_task.cancel()
                for task in relays:
                    task.cancel()
                await asyncio.gather(proxy_task, *relays, return_exceptions=True)

    async def test_outer_eof_joins_websocket_relays(self):
        await self._check_relay_cleanup(cancel_proxy=False)

    async def test_proxy_cancellation_joins_websocket_relays(self):
        await self._check_relay_cleanup(cancel_proxy=True)


class TunnelPolicyReconnectTests(unittest.IsolatedAsyncioTestCase, TunnelClient):
    async def reconnect_delays(self, events):
        """Drive the real reconnect loop and record backoff before each dial."""
        TunnelClient.__init__(self, "127.0.0.1:1")
        self._loop = asyncio.get_running_loop()
        yield_once = asyncio.sleep
        attempts = iter(events)
        delays = []

        async def backoff(seconds):
            delays.append(seconds)

        async def finish_update():
            delays.append("idle")
            self._change_policy_depth(-1)

        async def pending_upgrade(*_args):
            self.reconnect()
            self.reconnect()
            await asyncio.Future()

        def connect(*_args, **_kwargs):
            event = next(attempts, "stop")
            delays.append("dial")
            if event == "failed":
                raise OSError("dial failed")
            ws = mock.MagicMock()
            ws.event = event
            ws.state = State.OPEN
            ws.send = mock.AsyncMock()
            ws.transport.is_closing.return_value = False
            context = mock.MagicMock()
            if event == "pending":
                context.__aenter__.side_effect = pending_upgrade
            else:
                context.__aenter__.return_value = ws
            return context

        async def proxy(ws, _context):
            if ws.event == "stop":
                self._stopping.set()
                return
            if ws.event in ("busy_peer", "busy_policy"):
                self._change_policy_depth(1)
            if ws.event in ("peer", "busy_peer"):
                return
            if ws.event == "lost":
                raise ConnectionResetError("connection lost")
            self.reconnect()
            if ws.event == "duplicate":
                self.reconnect()
            if ws.event == "timeout":
                self._connected.clear()
            if ws.event == "closing":
                ws.transport.is_closing.return_value = True
            if ws.event == "close_frame":
                ws.state = State.CLOSING
            if ws.event == "shutdown":
                self._stopping.set()
            await yield_once(0)
            if ws.event in ("timeout", "timeout_after_abort"):
                raise asyncio.TimeoutError("heartbeat")
            if ws.event == "cancel":
                raise asyncio.CancelledError()
            if ws.event == "duplicate":
                ws.transport.abort.assert_called_once_with()

        with (
            mock.patch.object(tunnel_client.ws_client, "connect", connect),
            mock.patch.object(self._policy_idle, "wait", finish_update),
            mock.patch.object(self, "_proxy_loop", proxy),
            mock.patch.object(tunnel_client.asyncio, "sleep", backoff),
        ):
            try:
                await self._connect_loop("ws://localhost/tunnel")
            finally:
                await self._close_shared_http_client()
        return delays

    async def test_policy_reconnect_skips_only_the_first_backoff(self):
        self.assertEqual(
            await self.reconnect_delays(["policy", "failed", "failed", "peer"]),
            ["dial", "dial", 1, "dial", 2, "dial", 3, "dial"],
        )

    async def test_consecutive_policy_updates_do_not_affect_the_next_disconnect(self):
        self.assertEqual(
            await self.reconnect_delays(["policy", "policy", "lost"]),
            ["dial", "dial", "dial", 1, "dial"],
        )
        self.assertEqual(await self.reconnect_delays(["duplicate", "peer"]), ["dial", "dial", 1, "dial"])

    async def test_only_policy_redials_wait_before_constructing_the_connection(self):
        self.assertEqual(await self.reconnect_delays(["busy_peer"]), ["dial", 1, "dial"])
        self.assertEqual(await self.reconnect_delays(["busy_policy"]), ["dial", "idle", "dial"])

    async def test_policy_redial_coalesces_back_to_back_updates(self):
        TunnelClient.__init__(self, "127.0.0.1:1")
        loop = asyncio.get_running_loop()
        self._loop = mock.Mock(wraps=loop)
        releases = asyncio.Queue()

        def schedule(delay, callback, delta):
            releases.put_nowait((delay, callback, delta))

        self._loop.call_later.side_effect = schedule

        async def release_update():
            delay, callback, delta = await asyncio.wait_for(releases.get(), 2)
            self.assertEqual(delay, 0.005)
            callback(delta)

        with self.policy_update():
            task = asyncio.create_task(self._wait_for_policy_idle())
        with self.policy_update():
            await release_update()
            self.assertFalse(task.done())
        await release_update()
        await asyncio.wait_for(task, 2)
        self.assertEqual(self._policy_depth, 0)

    async def test_stalled_policy_cannot_block_a_policy_redial(self):
        with mock.patch.object(tunnel_client, "_POLICY_WAIT_LIMIT", 0):
            self.assertEqual(await self.reconnect_delays(["busy_policy"]), ["dial", "dial"])

    async def test_duplicate_updates_during_upgrade_preserve_dial_backoff(self):
        delays = await asyncio.wait_for(self.reconnect_delays(["failed", "pending", "failed"]), 2)
        self.assertEqual(delays, ["dial", 1, "dial", "dial", 2, "dial"])

    async def test_stop_and_cancellation_during_upgrade_do_not_redial(self):
        for action in ("stop", "cancel"):
            with self.subTest(action=action):
                await self.check_pending_shutdown(action)

    async def check_pending_shutdown(self, action):
        TunnelClient.__init__(self, "127.0.0.1:1")
        self._loop = asyncio.get_running_loop()
        started = asyncio.Event()
        closed = asyncio.Event()

        async def upgrade(*_args):
            started.set()
            try:
                await asyncio.Future()
            finally:
                closed.set()

        with mock.patch.object(tunnel_client.ws_client, "connect") as connect:
            connect.return_value.__aenter__.side_effect = upgrade
            task = asyncio.create_task(self._connect_loop("ws://localhost/tunnel"))
            try:
                await asyncio.wait_for(started.wait(), 2)
                if action == "stop":
                    self.stop()
                    await asyncio.wait_for(task, 2)
                else:
                    task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await task
                self.assertTrue(closed.is_set())
                self.assertIsNone(self._opening)
                connect.assert_called_once()
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                await self._close_shared_http_client()

    async def test_policy_notification_during_close_does_not_bypass_backoff(self):
        for event in ("timeout", "closing", "close_frame", "timeout_after_abort"):
            with self.subTest(event=event):
                self.assertEqual(await self.reconnect_delays([event]), ["dial", 1, "dial"])
        self.assertEqual(await self.reconnect_delays(["shutdown"]), ["dial"])

    async def test_cancel_during_policy_reconnect_drops_the_retired_socket(self):
        with self.assertRaises(asyncio.CancelledError):
            await self.reconnect_delays(["cancel"])
        self.assertIsNone(self._policy_reconnect_ws)

    async def test_delayed_reconnect_only_retires_the_captured_connection(self):
        TunnelClient.__init__(self, "127.0.0.1:1")
        loop = mock.Mock()
        loop.is_running.return_value = True
        old, replacement = mock.Mock(), mock.Mock()
        self._loop, self._ws = loop, old
        old.state = State.OPEN
        old.transport.is_closing.return_value = False
        self._connected.set()
        self.reconnect()
        self._ws = replacement
        callback = loop.call_soon_threadsafe.call_args.args[0]
        callback()
        old.transport.abort.assert_called_once_with()
        replacement.transport.abort.assert_not_called()
        self.assertIsNone(self._policy_reconnect_ws)
        loop.call_soon_threadsafe.side_effect = RuntimeError("event loop is closed")
        self.reconnect()  # Concurrent shutdown must not fail an applied policy.


class TunnelClientReconnectTests(unittest.IsolatedAsyncioTestCase):
    async def test_reconnect_is_safe_without_an_active_running_tunnel(self):
        for state in ("not-started", "disconnected", "loop-stopped", "stopping"):
            with self.subTest(state=state):
                client = TunnelClient("127.0.0.1:1")
                loop, ws = mock.Mock(), mock.Mock()
                loop.is_running.return_value = state != "loop-stopped"
                client._loop = None if state == "not-started" else loop
                client._ws = None if state == "disconnected" else ws
                if state == "stopping":
                    client._stopping.set()
                client.reconnect()
                loop.call_soon_threadsafe.assert_not_called()
                ws.transport.abort.assert_not_called()

    async def test_policy_update_replaces_in_progress_handshake(self):
        connected = asyncio.Queue()
        opening = asyncio.Event()
        release = asyncio.Event()
        attempts = 0

        async def hold_second_handshake(_ws, _request):
            nonlocal attempts
            attempts += 1
            if attempts == 2:
                opening.set()
                await release.wait()
                raise asyncio.CancelledError()

        async def peer(ws):
            await connected.put(json.loads(await ws.recv()))
            await ws.wait_closed()

        client = TunnelClient("127.0.0.1:1")
        async with serve(peer, "127.0.0.1", 0, process_request=hold_second_handshake) as server:
            url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
            try:
                self.assertTrue(await asyncio.to_thread(client.start, url, 2))
                first = await asyncio.wait_for(connected.get(), 2)
                client.reconnect()
                await asyncio.wait_for(opening.wait(), 2)
                client.reconnect()
                replacement = await asyncio.wait_for(connected.get(), 2)
                self.assertEqual(replacement["session_id"], first["session_id"])
                self.assertEqual(attempts, 3)
            finally:
                release.set()
                await asyncio.to_thread(client.stop)

    async def test_reconnect_replaces_unresponsive_ws_without_restarting_session(self):
        connected = asyncio.Queue()
        peers = []

        async def peer(ws):
            hello = json.loads(await ws.recv())
            peers.append(ws)
            if len(peers) == 1:
                # An invalidated return path cannot acknowledge a WS close.
                ws.transport.pause_reading()
            await connected.put(hello)
            await ws.wait_closed()

        client = TunnelClient("127.0.0.1:1", ping_interval=3600, ping_timeout=3600)
        with mock.patch.object(tunnel_client.httpx, "AsyncClient", wraps=tunnel_client.httpx.AsyncClient) as pool:
            await self.check_reconnect_pool(client, peer, peers, connected, pool)

    async def check_reconnect_pool(self, client, peer, peers, connected, pool):
        async with serve(peer, "127.0.0.1", 0, ping_interval=None) as server:
            url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
            try:
                self.assertTrue(await asyncio.to_thread(client.start, url, 2))
                first = await asyncio.wait_for(connected.get(), 2)
                state, saved_http = client._resume_state, client._http_client
                client.reconnect()
                second = await asyncio.wait_for(connected.get(), 4)
                self.assertEqual(second["session_id"], first["session_id"])
                self.assertIs(client._resume_state, state)
                self.assertIs(client._http_client, saved_http)
                self.assertFalse(client._stopping.is_set())
                self.assertEqual(pool.call_count, 1)
            finally:
                for ws in peers:
                    ws.transport.resume_reading()
                await asyncio.to_thread(client.stop)


class TunnelClientHeartbeatTests(unittest.IsolatedAsyncioTestCase):
    async def test_sends_application_ping_and_accepts_matching_pong(self):
        websocket = _FrameWebSocket()
        client = TunnelClient(
            upstream="127.0.0.1:1",
            ping_interval=0.01,
            ping_timeout=0.5,
        )

        proxy_task = asyncio.create_task(client._proxy_loop(websocket))
        ping = await asyncio.wait_for(websocket.sent.get(), timeout=1)
        self.assertEqual(ping["type"], "ping")
        self.assertTrue(ping["id"])
        self.assertIsInstance(ping["timestamp"], int)

        websocket.feed(
            {
                "type": "pong",
                "id": ping["id"],
                "timestamp": ping["timestamp"],
            }
        )
        client._stopping.set()
        websocket.close_input()
        await asyncio.wait_for(proxy_task, timeout=1)
        self.assertFalse(websocket.closed.is_set())

    async def test_missing_application_pong_closes_connection(self):
        websocket = _FrameWebSocket()
        client = TunnelClient(
            upstream="127.0.0.1:1",
            ping_interval=0.01,
            ping_timeout=0.02,
        )

        proxy_task = asyncio.create_task(client._proxy_loop(websocket))
        ping = await asyncio.wait_for(websocket.sent.get(), timeout=1)
        self.assertEqual(ping["type"], "ping")
        websocket.feed(
            {
                "type": "pong",
                "id": "different-ping",
                "timestamp": ping["timestamp"],
            }
        )
        await asyncio.wait_for(websocket.closed.wait(), timeout=1)
        with self.assertRaisesRegex(asyncio.TimeoutError, "heartbeat"):
            await asyncio.wait_for(proxy_task, timeout=1)


class TunnelClientConfigurationTests(unittest.TestCase):
    @staticmethod
    def _capture_http_timeout():
        captured = []

        class RecordingAsyncClient:
            def __init__(self, **kwargs):
                captured.append(kwargs["timeout"])

            async def aclose(self):
                return None

        with mock.patch.object(
            tunnel_client.httpx,
            "AsyncClient",
            RecordingAsyncClient,
        ):
            client = TunnelClient(upstream="127.0.0.1:1")
            client.start("ws://127.0.0.1:1", timeout=0.05)
            client.stop()
        if not captured:
            raise AssertionError("TunnelClient did not construct its HTTP client")
        return captured[0]

    def test_tunnel_limits_are_capped_and_internally_consistent(self):
        with mock.patch.dict(
            os.environ,
            {
                "ADX_TUNNEL_PROTOCOL_VERSION": "99",
                "ADX_TUNNEL_MAX_BODY_SIZE": str(2 * 1024 * 1024 * 1024),
                "ADX_TUNNEL_MAX_WS_MESSAGE_SIZE": str(64 * 1024 * 1024),
                "ADX_TUNNEL_STREAM_CHUNK_BYTES": str(2 * 1024 * 1024),
                "ADX_TUNNEL_MAX_INFLIGHT": "64",
                "ADX_TUNNEL_STREAM_WINDOW_FRAMES": "2048",
                "ADX_TUNNEL_FAST_PATH_BODY_BYTES": str(2 * 1024 * 1024 * 1024),
            },
            clear=False,
        ):
            client = ProtocolClientFixture(upstream="127.0.0.1:1")
        self.assertEqual(client._protocol_version, 3)
        self.assertEqual(client._max_body_size, 1024 * 1024 * 1024)
        self.assertEqual(client._max_ws_message_size, 8 * 1024 * 1024)
        self.assertEqual(client._max_stream_chunk, 64 * 1024)
        self.assertEqual(client.configured_limit, 64)
        self.assertEqual(client._stream_window_frames, 1024)
        self.assertEqual(client._fast_path_body_bytes, 5 * 1024 * 1024)

    def test_http_timeout_preserves_legacy_environment_contract(self):
        cases = ((None, 600.0), ("7200", 7200.0), ("invalid", 600.0))
        for raw, expected in cases:
            env = {} if raw is None else {"ADX_TUNNEL_HTTP_TIMEOUT": raw}
            with self.subTest(raw=raw), mock.patch.dict(os.environ, env, clear=True):
                timeout = self._capture_http_timeout()
            self.assertEqual(timeout.connect, expected)
            self.assertEqual(timeout.read, expected)
            self.assertEqual(timeout.write, expected)
            self.assertEqual(timeout.pool, expected)

    def test_invalid_tunnel_limit_is_rejected_at_construction(self):
        with mock.patch.dict(
            os.environ,
            {"ADX_TUNNEL_MAX_BODY_SIZE": "not-an-integer"},
            clear=False,
        ):
            with self.assertRaisesRegex(ValueError, "positive integer"):
                TunnelClient(upstream="127.0.0.1:1")


class TunnelClientTlsTests(unittest.IsolatedAsyncioTestCase):
    @staticmethod
    def _rejected_connection(client, status_code):
        from websockets.datastructures import Headers
        from websockets.http11 import Response

        error = tunnel_client.ws_exc.InvalidStatus(
            Response(status_code, "Rejected", Headers(), b"")
        )

        class _RejectedConnection:
            async def __aenter__(self):
                client._stopping.set()
                raise error

            async def __aexit__(self, *_args):
                return False

        return _RejectedConnection()

    async def test_route_not_ready_404_is_debug_only(self):
        client = TunnelClient(upstream="127.0.0.1:1")

        with (
            mock.patch.object(
                tunnel_client.ws_client,
                "connect",
                return_value=self._rejected_connection(client, 404),
            ),
            self.assertLogs(tunnel_client.logger, level="DEBUG") as logs,
        ):
            await client._connect_loop("ws://router.test/tunnel/environment")

        output = "\n".join(logs.output)
        self.assertIn("route unavailable", output)
        self.assertNotIn("unexpected error", output)

    async def test_repeated_route_404_emits_bounded_warnings(self):
        client = TunnelClient(upstream="127.0.0.1:1")
        attempts = 0

        class _RepeatedRejection:
            async def __aenter__(self):
                nonlocal attempts
                attempts += 1
                if attempts == 10:
                    client._stopping.set()
                from websockets.datastructures import Headers
                from websockets.http11 import Response

                raise tunnel_client.ws_exc.InvalidStatus(
                    Response(404, "Not Found", Headers(), b"")
                )

            async def __aexit__(self, *_args):
                return False

        with (
            mock.patch.object(
                tunnel_client.ws_client,
                "connect",
                side_effect=lambda *_args, **_kwargs: _RepeatedRejection(),
            ),
            mock.patch.object(
                tunnel_client.asyncio,
                "sleep",
                new=mock.AsyncMock(),
            ),
            self.assertLogs(tunnel_client.logger, level="DEBUG") as logs,
        ):
            await client._connect_loop("ws://router.test/tunnel/environment")

        warnings = [
            record for record in logs.records if record.levelno >= logging.WARNING
        ]
        self.assertEqual(attempts, 10)
        self.assertEqual(len(warnings), 2)
        self.assertIn("attempt 5", warnings[0].getMessage())
        self.assertIn("attempt 10", warnings[1].getMessage())

    async def test_non_404_handshake_rejection_stays_visible(self):
        client = TunnelClient(upstream="127.0.0.1:1")

        with (
            mock.patch.object(
                tunnel_client.ws_client,
                "connect",
                return_value=self._rejected_connection(client, 403),
            ),
            self.assertLogs(tunnel_client.logger, level="WARNING") as logs,
        ):
            await client._connect_loop("ws://router.test/tunnel/environment")

        output = "\n".join(logs.output)
        self.assertIn("handshake rejected", output)
        self.assertIn("HTTP 403", output)

    async def test_checkpoint_inflight_reconnect_is_quiet_and_nonfatal(self):
        client = TunnelClient(upstream="127.0.0.1:1")
        attempts = 0
        from websockets.datastructures import Headers
        from websockets.http11 import Response

        error = tunnel_client.ws_exc.InvalidStatus(
            Response(503, "Rejected", Headers(), b"")
        )

        class _RepeatedRejection:
            async def __aenter__(self):
                nonlocal attempts
                attempts += 1
                if attempts == 3:
                    client._stopping.set()
                raise error

            async def __aexit__(self, *_args):
                return False

        with (
            mock.patch.object(
                tunnel_client.ws_client,
                "connect",
                side_effect=lambda *_args, **_kwargs: _RepeatedRejection(),
            ),
            mock.patch.object(
                tunnel_client.asyncio,
                "sleep",
                new=mock.AsyncMock(),
            ),
            self.assertLogs(tunnel_client.logger, level="DEBUG") as logs,
            client.checkpoint_inflight(),
        ):
            await client._connect_loop("ws://router.test/tunnel/environment")

        reconnect_logs = [
            record
            for record in logs.records
            if "handshake rejected" in record.getMessage()
        ]
        self.assertEqual(attempts, 3)
        self.assertTrue(reconnect_logs)
        self.assertTrue(all(record.levelno < logging.WARNING for record in reconnect_logs))

    async def test_wss_preserves_legacy_auth_and_default_tls_verification(self):
        client = TunnelClient(upstream="127.0.0.1:1", token="environment-token", environment_id="environment-1")
        captured = {}

        class _FailingConnection:
            async def __aenter__(self):
                client._stopping.set()
                raise OSError("stop after inspecting connection arguments")

            async def __aexit__(self, *_args):
                return False

        def fake_connect(_url, **kwargs):
            captured.update(kwargs)
            return _FailingConnection()

        with mock.patch.object(
            tunnel_client.ws_client,
            "connect",
            side_effect=fake_connect,
        ):
            await client._connect_loop("wss://tunnel.example.test/path")

        self.assertEqual(
            captured["additional_headers"],
            {
                "Authorization": "Bearer environment-token",
                "X-Auth": "environment-token",
                "X-Environment-ID": "environment-1",
            },
        )
        context = captured["ssl"]
        self.assertIsInstance(context, ssl.SSLContext)
        self.assertTrue(context.check_hostname)
        self.assertEqual(context.verify_mode, ssl.CERT_REQUIRED)
        self.assertIsNone(captured["ping_interval"])
        self.assertIsNone(captured["ping_timeout"])

    async def test_reconnect_reuses_ssl_contexts_across_http_clients(self):
        heartbeat_interval = 20
        client = TunnelClient(upstream="127.0.0.1:1", ping_interval=heartbeat_interval)
        connection_count = 0
        http_client_count = 0
        http_client_close_count = 0
        ssl_contexts = []
        http_verify_values = []
        http_trust_env_values = []

        class _EmptyWebSocket:
            transport = mock.Mock()

            async def send(self, _message):
                return None

            def __aiter__(self):
                async def messages():
                    if False:
                        yield None

                return messages()

        class _Connected:
            async def __aenter__(self):
                if connection_count == 3:
                    client._stopping.set()
                return _EmptyWebSocket()

            async def __aexit__(self, *_args):
                return False

        def fake_connect(_url, **kwargs):
            nonlocal connection_count
            connection_count += 1
            ssl_contexts.append(kwargs["ssl"])
            return _Connected()

        class FakeHttpClient:
            def __init__(self, **kwargs):
                nonlocal http_client_count
                http_client_count += 1
                http_verify_values.append(kwargs["verify"])
                http_trust_env_values.append(kwargs["trust_env"])

            async def __aenter__(self):
                return self

            async def __aexit__(self, *_args):
                nonlocal http_client_close_count
                http_client_close_count += 1
                return False

        expected_context = ssl.create_default_context()
        expected_http_context = object()
        with (
            mock.patch.object(
                tunnel_client.ssl,
                "create_default_context",
                return_value=expected_context,
            ) as create_context,
            mock.patch.object(
                tunnel_client.ws_client,
                "connect",
                side_effect=fake_connect,
            ),
            mock.patch.object(
                tunnel_client.httpx,
                "create_ssl_context",
                return_value=expected_http_context,
            ) as create_http_context,
            mock.patch.object(
                tunnel_client.httpx,
                "AsyncClient",
                FakeHttpClient,
            ),
            mock.patch.object(
                tunnel_client.asyncio,
                "sleep",
                new=mock.AsyncMock(),
            ) as reconnect_sleep,
        ):
            await client._connect_loop("wss://tunnel.example.test/path")

        self.assertEqual(connection_count, 3)
        _EmptyWebSocket.transport.abort.assert_called_once_with()
        create_context.assert_called_once_with(cafile=None)
        create_http_context.assert_called_once_with(verify=True, trust_env=False)
        self.assertEqual(http_client_count, 1)
        self.assertEqual(http_client_close_count, 1)
        backoffs = [call.args[0] for call in reconnect_sleep.await_args_list if call.args[0] != heartbeat_interval]
        self.assertEqual(backoffs, [1.0, 2.0])
        self.assertTrue(all(context is expected_context for context in ssl_contexts))
        self.assertTrue(
            all(context is expected_http_context for context in http_verify_values)
        )
        self.assertTrue(http_trust_env_values)
        self.assertTrue(all(value is False for value in http_trust_env_values))
        self.assertFalse(client._connected.is_set())

    def test_wss_uses_explicit_ca_bundle(self):
        expected = ssl.create_default_context()
        with (
            mock.patch.dict(
                os.environ,
                {"ADX_TUNNEL_CA_BUNDLE": "/tmp/tunnel-ca.pem"},
                clear=False,
            ),
            mock.patch.object(
                tunnel_client.ssl,
                "create_default_context",
                return_value=expected,
            ) as create_context,
        ):
            context = tunnel_client._ssl_context_for_tunnel(
                "wss://tunnel.example.test/path"
            )

        self.assertIs(context, expected)
        create_context.assert_called_once_with(cafile="/tmp/tunnel-ca.pem")

    def test_wss_insecure_mode_requires_explicit_development_switch(self):
        with (
            mock.patch.dict(
                os.environ,
                {"ADX_TUNNEL_SSL_VERIFY": "0"},
                clear=False,
            ),
            self.assertLogs(tunnel_client.logger, level="WARNING") as logs,
        ):
            context = tunnel_client._ssl_context_for_tunnel(
                "wss://tunnel.example.test/path"
            )

        self.assertFalse(context.check_hostname)
        self.assertEqual(context.verify_mode, ssl.CERT_NONE)
        self.assertIn("explicitly disabled", "\n".join(logs.output))


if __name__ == "__main__":
    unittest.main()
