import asyncio
import base64
import json
import unittest

import websockets
from adx_environment.parking import ParkingRegistry
from adx_environment.tunnel_client import TunnelClient, _wake_if_already_settled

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


class CoalesceLostWakeGuardTests(unittest.IsolatedAsyncioTestCase):
    """Lost-wake guard for late-registered coalesce waiters (review).

    A coalesce waiter registers on its task's first step, but the
    collection may have finished between the scheduling-time state check
    and that step — the solidify-time wake only resolves futures that
    were registered by then.  A late waiter must self-wake with the
    terminal response (None on the oversize flip) instead of hanging on
    a wake that already happened.
    """

    def _entry(self):
        return ParkingRegistry().create(b"fingerprint", "env-1")

    async def test_late_waiter_self_wakes_with_solidified_response(self):
        entry = self._entry()
        entry.solidify(200, (("content-type", "text/event-stream"),), b"final")
        fut = asyncio.get_running_loop().create_future()
        self.assertTrue(_wake_if_already_settled(entry, fut))
        self.assertTrue(fut.done())
        self.assertIs(fut.result(), entry.response)

    async def test_late_waiter_self_wakes_with_none_on_oversize_flip(self):
        entry = self._entry()
        entry.over_size = True  # terminal without a cache: retryable error
        fut = asyncio.get_running_loop().create_future()
        self.assertTrue(_wake_if_already_settled(entry, fut))
        self.assertTrue(fut.done())
        self.assertIsNone(fut.result())

    async def test_in_progress_entry_leaves_waiter_pending(self):
        entry = self._entry()
        fut = asyncio.get_running_loop().create_future()
        self.assertFalse(_wake_if_already_settled(entry, fut))
        self.assertFalse(fut.done())

    async def test_done_future_is_not_set_twice(self):
        entry = self._entry()
        entry.solidify(200, (), b"body")
        fut = asyncio.get_running_loop().create_future()
        fut.set_result("earlier-wake")
        self.assertTrue(_wake_if_already_settled(entry, fut))
        self.assertEqual(fut.result(), "earlier-wake")


if __name__ == "__main__":
    unittest.main()
