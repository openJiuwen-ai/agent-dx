import asyncio
import base64
import json
import unittest

import httpx
import websockets
from adx_environment.tunnel_client import TunnelClient

_STOP = object()


class _OuterTunnel:
    def __init__(self):
        self._incoming = asyncio.Queue()
        self.outgoing = asyncio.Queue()

    def __aiter__(self):
        return self

    async def __anext__(self):
        message = await self._incoming.get()
        if message is _STOP:
            raise StopAsyncIteration
        return json.dumps(message)

    async def send(self, message):
        if isinstance(message, bytes):
            await self.outgoing.put(message)
        else:
            await self.outgoing.put(json.loads(message))

    async def feed(self, frame):
        await self._incoming.put(frame)

    async def finish(self):
        await self._incoming.put(_STOP)


class TunnelClientWebSocketTests(unittest.IsolatedAsyncioTestCase):
    async def test_empty_close_frame_remains_empty(self):
        received = asyncio.Future()

        async def peer(ws):
            await ws.wait_closed()
            received.set_result((ws.close_code, ws.close_reason))

        async with websockets.serve(peer, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            outer = _OuterTunnel()
            proxy = asyncio.create_task(TunnelClient(f"http://127.0.0.1:{port}")._proxy_loop(outer))
            try:
                await outer.feed({"type": "ws_connect", "id": "empty", "path": "/", "headers": {}})
                while (await asyncio.wait_for(outer.outgoing.get(), 2)).get("type") != "ws_connected":
                    pass
                await outer.feed({"type": "ws_close", "id": "empty", "code": 1005, "reason": ""})
                self.assertEqual(await asyncio.wait_for(received, 2), (1005, ""))
            finally:
                await outer.finish()
                await asyncio.wait_for(proxy, 2)

    async def test_reverse_websocket_text_binary_and_close_round_trip(self):
        seen = {}

        async def echo(websocket):
            seen["path"] = websocket.request.path
            seen["header"] = websocket.request.headers["x-test"]
            seen["origin"] = websocket.request.headers["origin"]
            seen["subprotocol"] = websocket.subprotocol
            async for message in websocket:
                await websocket.send(message)

        server = await websockets.serve(
            echo,
            "127.0.0.1",
            0,
            subprotocols=["chat.v1"],
        )
        port = server.sockets[0].getsockname()[1]
        outer = _OuterTunnel()
        client = TunnelClient(f"http://127.0.0.1:{port}")
        proxy = asyncio.create_task(client._proxy_loop(outer))

        async def next_frame(frame_type):
            try:
                while True:
                    frame = await asyncio.wait_for(outer.outgoing.get(), timeout=1)
                    if frame.get("type") == frame_type:
                        return frame
            except asyncio.TimeoutError:
                self.fail(f"TunnelClient did not send {frame_type}")

        try:
            await outer.feed(
                {
                    "type": "ws_connect",
                    "id": "channel-1",
                    "path": "/chat?room=one",
                    "headers": {
                        "Origin": "https://environment.example",
                        "Sec-WebSocket-Protocol": "chat.v1",
                        "X-Test": "forwarded",
                    },
                }
            )
            connected = await next_frame("ws_connected")
            self.assertEqual(connected["id"], "channel-1")
            self.assertEqual(
                seen,
                {
                    "path": "/chat?room=one",
                    "header": "forwarded",
                    "origin": "https://environment.example",
                    "subprotocol": "chat.v1",
                },
            )

            await outer.feed(
                {
                    "type": "ws_message",
                    "id": "channel-1",
                    "data": "hello",
                    "binary": False,
                }
            )
            text = await next_frame("ws_message")
            self.assertEqual(
                text,
                {
                    "type": "ws_message",
                    "id": "channel-1",
                    "data": "hello",
                    "binary": False,
                },
            )

            binary_payload = b"\x00\x01\xff"
            await outer.feed(
                {
                    "type": "ws_message",
                    "id": "channel-1",
                    "data": base64.b64encode(binary_payload).decode("ascii"),
                    "binary": True,
                }
            )
            binary = await next_frame("ws_message")
            self.assertTrue(binary["binary"])
            self.assertEqual(base64.b64decode(binary["data"]), binary_payload)

            await outer.feed(
                {
                    "type": "ws_close",
                    "id": "channel-1",
                    "code": 1000,
                    "reason": "done",
                }
            )
            closed = await next_frame("ws_close")
            self.assertEqual(
                closed,
                {
                    "type": "ws_close",
                    "id": "channel-1",
                    "code": 1000,
                    "reason": "done",
                },
            )
        finally:
            await outer.finish()
            await asyncio.wait_for(proxy, timeout=2)
            server.close()
            await server.wait_closed()


class _ControllableStream(httpx.AsyncByteStream):
    def __init__(self, chunks, closed_event):
        self.chunks = chunks
        self.closed_event = closed_event

    async def __aiter__(self):
        for chunk in self.chunks:
            yield chunk

    async def aclose(self):
        self.closed_event.set()


class _GatedStreamingTransport(httpx.AsyncBaseTransport):
    def __init__(self):
        self.calls = 0
        self.first_started = asyncio.Event()
        self.first_header_gate = asyncio.Event()
        self.first_stream_closed = asyncio.Event()
        self.first_upload_cancelled = asyncio.Event()

    async def handle_async_request(self, request):
        self.calls += 1
        call_num = self.calls
        if call_num == 1:
            self.first_started.set()
            try:
                await request.aread()
                await self.first_header_gate.wait()
            except asyncio.CancelledError:
                self.first_upload_cancelled.set()
                raise
            return httpx.Response(
                200,
                headers={"Content-Type": "text/event-stream"},
                stream=_ControllableStream(
                    [b"event: message_start\ndata: {}\n\n"],
                    self.first_stream_closed,
                ),
            )
        await request.aread()
        return httpx.Response(
            200,
            headers={"Content-Type": "text/event-stream"},
            stream=_ControllableStream(
                [b"event: ok\ndata: {}\n\n"],
                asyncio.Event(),
            ),
        )


class TunnelClientCancellationTests(unittest.IsolatedAsyncioTestCase, TunnelClient):
    async def _next_frame(self, outer, frame_type, rid=None, timeout=2.0):
        deadline = asyncio.get_running_loop().time() + timeout
        while True:
            rem = deadline - asyncio.get_running_loop().time()
            if rem <= 0:
                self.fail(f"Timed out waiting for {frame_type} rid={rid}")
            frame = await asyncio.wait_for(outer.outgoing.get(), timeout=rem)
            if not isinstance(frame, dict):
                continue
            type_matches = frame.get("type") == frame_type
            id_matches = rid is None or frame.get("id") == rid
            if type_matches and id_matches:
                return frame
            if frame.get("type") == "error":
                self.fail(f"Unexpected error frame while waiting for {frame_type}: {frame}")

    async def test_downstream_cancel_with_late_response_frees_max_inflight_slot(self):
        hello = {
            "type": "hello",
            "protocol_version": 2,
            "max_stream_chunk": 16384,
            "max_inflight": 1,
            "stream_window_frames": 4,
            "max_body_size": 1024 * 1024,
            "max_ws_message_size": 1024 * 1024,
            "resume": True,
        }
        for mode in ("http_req_begin", "http_req"):
            with self.subTest(mode=mode):
                TunnelClient.__init__(self, "http://127.0.0.1:1", max_inflight=1)
                transport = _GatedStreamingTransport()
                self._http_client = httpx.AsyncClient(
                    transport=transport,
                    limits=httpx.Limits(max_connections=1, max_keepalive_connections=1),
                )
                outer = _OuterTunnel()
                proxy = asyncio.create_task(self._proxy_loop(outer))
                try:
                    await outer.feed(hello)
                    rid1 = "11111111-1111-1111-1111-111111111111"
                    if mode == "http_req_begin":
                        await outer.feed(
                            {
                                "type": "http_req_begin",
                                "id": rid1,
                                "method": "POST",
                                "path": "/v1/messages",
                                "headers": [],
                                "content_length": 0,
                            }
                        )
                        await self._next_frame(outer, "window", rid=rid1)
                        await outer.feed({"type": "http_req_end", "id": rid1})
                    else:
                        await outer.feed(
                            {
                                "type": "http_req",
                                "id": rid1,
                                "method": "POST",
                                "path": "/v1/messages",
                                "headers": [],
                                "body": "",
                            }
                        )

                    # Downstream cancels while upstream is still generating headers.
                    await asyncio.wait_for(transport.first_started.wait(), timeout=2.0)
                    transport.first_header_gate.set()
                    await self._next_frame(outer, "http_resp_begin", rid=rid1)

                    # Peer rejects the late HttpRespBegin with Frame::Error (no credits),
                    # and immediately submits the next request under max_inflight=1.
                    await outer.feed(
                        {
                            "type": "error",
                            "id": rid1,
                            "message": "downstream request closed",
                        }
                    )
                    rid2 = "22222222-2222-2222-2222-222222222222"
                    if mode == "http_req_begin":
                        await outer.feed(
                            {
                                "type": "http_req_begin",
                                "id": rid2,
                                "method": "POST",
                                "path": "/v1/messages",
                                "headers": [],
                                "content_length": 0,
                            }
                        )
                        win2 = await self._next_frame(outer, "window", rid=rid2)
                        self.assertGreater(win2["credits"], 0)
                        await outer.feed({"type": "http_req_end", "id": rid2})
                    else:
                        await outer.feed(
                            {
                                "type": "http_req",
                                "id": rid2,
                                "method": "POST",
                                "path": "/v1/messages",
                                "headers": [],
                                "body": "",
                            }
                        )

                    await asyncio.wait_for(transport.first_stream_closed.wait(), timeout=2.0)
                    await self._next_frame(outer, "http_resp_begin", rid=rid2)
                    await outer.feed({"type": "window", "id": rid2, "credits": 4, "ack_offset": 0})
                    await self._next_frame(outer, "http_resp_end", rid=rid2)
                    await outer.feed(
                        {"type": "window", "id": rid2, "credits": 0, "ack_offset": 20, "complete": True}
                    )
                    await asyncio.sleep(0)
                    self.assertNotIn(rid1, self._resume_state["response_credits"])
                    self.assertNotIn(rid1, self._resume_state["stream_requests"])
                    self.assertNotIn(rid1, self._resume_state["inflight"])
                    self.assertEqual(len(self._resume_state["http_tasks"]), 0)
                finally:
                    self._stopping.set()
                    await outer.finish()
                    await asyncio.wait_for(proxy, timeout=2.0)
                    await self._close_shared_http_client()

    async def test_downstream_cancel_during_upload_frees_max_inflight_slot(self):
        TunnelClient.__init__(self, "http://127.0.0.1:1", max_inflight=1)
        transport = _GatedStreamingTransport()
        self._http_client = httpx.AsyncClient(
            transport=transport,
            limits=httpx.Limits(max_connections=1, max_keepalive_connections=1),
        )
        outer = _OuterTunnel()
        proxy = asyncio.create_task(self._proxy_loop(outer))
        try:
            await outer.feed(
                {
                    "type": "hello",
                    "protocol_version": 2,
                    "max_stream_chunk": 16384,
                    "max_inflight": 1,
                    "stream_window_frames": 4,
                    "max_body_size": 1024 * 1024,
                    "max_ws_message_size": 1024 * 1024,
                    "resume": True,
                }
            )
            rid1 = "33333333-3333-3333-3333-333333333333"
            await outer.feed(
                {
                    "type": "http_req_begin",
                    "id": rid1,
                    "method": "POST",
                    "path": "/v1/messages",
                    "headers": [],
                    "content_length": 1024,
                }
            )
            await self._next_frame(outer, "window", rid=rid1)
            await asyncio.wait_for(transport.first_started.wait(), timeout=2.0)

            # Downstream closes before sending any body chunks for rid1.
            await outer.feed(
                {
                    "type": "error",
                    "id": rid1,
                    "message": "downstream request closed",
                }
            )
            rid2 = "44444444-4444-4444-4444-444444444444"
            await outer.feed(
                {
                    "type": "http_req_begin",
                    "id": rid2,
                    "method": "POST",
                    "path": "/v1/messages",
                    "headers": [],
                    "content_length": 0,
                }
            )
            await asyncio.wait_for(transport.first_upload_cancelled.wait(), timeout=2.0)
            win2 = await self._next_frame(outer, "window", rid=rid2)
            self.assertGreater(win2["credits"], 0)
            await outer.feed({"type": "http_req_end", "id": rid2})
            await self._next_frame(outer, "http_resp_begin", rid=rid2)
            await outer.feed({"type": "window", "id": rid2, "credits": 4, "ack_offset": 0})
            await self._next_frame(outer, "http_resp_end", rid=rid2)
            await outer.feed(
                {"type": "window", "id": rid2, "credits": 0, "ack_offset": 20, "complete": True}
            )
            await asyncio.sleep(0)
            self.assertNotIn(rid1, self._resume_state["stream_requests"])
            self.assertEqual(len(self._resume_state["http_tasks"]), 0)
        finally:
            self._stopping.set()
            await outer.finish()
            await asyncio.wait_for(proxy, timeout=2.0)
            await self._close_shared_http_client()


if __name__ == "__main__":
    unittest.main()
