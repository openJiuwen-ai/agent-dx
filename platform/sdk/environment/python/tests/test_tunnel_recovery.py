"""Reverse-tunnel receive-loop progress and response-state lifetime contracts."""

import asyncio
import json
import unittest
import uuid

import httpx

from adx_environment.tunnel_client import TunnelClient
from adx_environment.tunnel_protocol import BinaryEnvelope, hello_frame


class Peer:
    def __init__(self):
        self.incoming = asyncio.Queue()
        self.outgoing = asyncio.Queue()
        self.closed = asyncio.Event()

    def __aiter__(self):
        return self

    async def __anext__(self):
        message = await self.incoming.get()
        if message is None:
            raise StopAsyncIteration
        return json.dumps(message)

    async def send(self, message):
        frame = message if isinstance(message, bytes) else json.loads(message)
        await self.outgoing.put(frame)
        if not isinstance(frame, bytes) and frame["type"] == "ping":
            self.feed({"type": "pong", "id": frame["id"]})

    def feed(self, frame):
        self.incoming.put_nowait(frame)

    async def close(self):
        self.closed.set()
        self.incoming.put_nowait(None)


class BrokenStream(httpx.AsyncByteStream):
    async def __aiter__(self):
        yield b"data: first\n\n"
        raise httpx.RemoteProtocolError("upstream interrupted SSE")


class TunnelRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.client = TunnelClient("127.0.0.1:1", ping_interval=0.05, ping_timeout=0.1)
        self.peer = Peer()
        self.peer.feed(hello_frame())
        self.task = asyncio.create_task(self.client._proxy_loop(self.peer))
        await asyncio.sleep(0)

    async def asyncTearDown(self):
        self.client._stopping.set()
        await self.peer.close()
        self.task.cancel()
        await asyncio.gather(self.task, return_exceptions=True)
        await self.client._close_shared_http_client()

    def seed_response(self, count, retained_credits=0):
        request_id = str(uuid.uuid4())
        credits = asyncio.Queue(maxsize=16)
        for _ in range(retained_credits):
            credits.put_nowait(None)
        state = {
            "credits": credits, "ready": asyncio.Event(), "changed": asyncio.Event(),
            "connection": None, "resume_task": None,
            "unacked": [(index, bytes([65 + index])) for index in range(count)],
            "next_offset": count, "send_lock": asyncio.Lock(), "ended": False,
            "begin_frame": {"type": "http_resp_begin", "id": request_id, "status": 200, "headers": []},
        }
        self.client._resume_state["response_credits"][request_id] = state
        return request_id, state

    async def next_data(self):
        while True:
            frame = await asyncio.wait_for(self.peer.outgoing.get(), 1)
            if isinstance(frame, bytes):
                return BinaryEnvelope.decode(frame)

    async def test_replay_consumes_later_windows_without_blocking_heartbeats(self):
        request_id, state = self.seed_response(2)
        self.peer.feed({"type": "window", "id": request_id, "credits": 1, "ack_offset": 0})
        first = await self.next_data()
        self.assertEqual((first.offset, first.payload), (0, b"A"))
        self.peer.feed({"type": "window", "id": request_id, "credits": 1, "ack_offset": 1})
        second = await self.next_data()
        self.assertEqual((second.offset, second.payload), (1, b"B"))
        await asyncio.sleep(0.2)
        self.assertTrue(state["ready"].is_set())
        self.assertFalse(self.peer.closed.is_set())

    async def test_resume_replaces_retained_credits(self):
        request_id, state = self.seed_response(8, retained_credits=8)
        self.peer.feed({"type": "window", "id": request_id, "credits": 8, "ack_offset": 8})
        await asyncio.wait_for(state["ready"].wait(), 1)
        self.assertEqual(state["credits"].qsize(), 8)

    async def test_disconnect_cancels_replay_and_next_connection_resumes(self):
        request_id, state = self.seed_response(2)
        self.peer.feed({"type": "window", "id": request_id, "credits": 1, "ack_offset": 0})
        await self.next_data()
        await self.peer.close()
        await asyncio.wait_for(asyncio.shield(self.task), 0.5)
        self.assertFalse(state["ready"].is_set())
        self.assertIsNone(state["resume_task"])
        self.peer = Peer()
        self.peer.feed(hello_frame())
        self.client._resume_state["ws_ready"].set()
        self.task = asyncio.create_task(self.client._proxy_loop(self.peer))
        self.peer.feed({"type": "window", "id": request_id, "credits": 1, "ack_offset": 1})
        second = await self.next_data()
        self.assertEqual((second.offset, second.payload), (1, b"B"))
        await asyncio.wait_for(state["ready"].wait(), 1)

    async def test_waiting_replay_does_not_block_another_stream(self):
        blocked_id, blocked = self.seed_response(2)
        active_id, _ = self.seed_response(1)
        self.peer.feed({"type": "window", "id": blocked_id, "credits": 0, "ack_offset": 0})
        self.peer.feed({"type": "window", "id": active_id, "credits": 1, "ack_offset": 0})
        frame = await self.next_data()
        self.assertEqual(frame.request_id, active_id)
        replay = blocked["resume_task"]
        self.assertIsNotNone(replay)
        self.peer.feed({"type": "window", "id": blocked_id, "credits": 0, "ack_offset": 0})
        await asyncio.sleep(0.05)
        self.assertIs(blocked["resume_task"], replay)
        self.peer.feed({"type": "error", "id": blocked_id, "message": "downstream cancelled"})
        await asyncio.wait_for(asyncio.gather(replay, return_exceptions=True), 1)
        self.assertNotIn(blocked_id, self.client._resume_state["response_credits"])

    async def test_heartbeat_timeout_cancels_a_blocked_receiver(self):
        request_id = str(uuid.uuid4())
        full_queue = asyncio.Queue(maxsize=1)
        full_queue.put_nowait(b"pending")
        self.client._resume_state["stream_requests"][request_id] = {
            "queue": full_queue, "ended": False, "content_length": 0, "received": 0,
        }
        self.client._connected.set()
        self.peer.feed({"type": "http_req_end", "id": request_id})
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(asyncio.shield(self.task), 1)
        self.assertTrue(self.task.done())
        self.assertFalse(self.client._connected.is_set())

    async def test_failed_stream_releases_response_state(self):
        await self.peer.close()
        await asyncio.wait_for(self.task, 1)
        self.peer = Peer()
        self.peer.feed(hello_frame())
        self.client._http_client = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _request: httpx.Response(200, stream=BrokenStream())),
        )
        self.client._resume_state["ws_ready"].set()
        self.task = asyncio.create_task(self.client._proxy_loop(self.peer))
        for _ in range(3):
            request_id = str(uuid.uuid4())
            self.peer.feed({"type": "http_req", "id": request_id, "method": "GET",
                            "path": "/sse", "headers": [], "body": ""})
            while True:
                frame = await asyncio.wait_for(self.peer.outgoing.get(), 1)
                if isinstance(frame, bytes):
                    continue
                if frame["type"] == "http_resp_begin":
                    self.peer.feed({"type": "window", "id": request_id, "credits": 16, "ack_offset": 0})
                elif frame["type"] == "error":
                    break
            self.assertNotIn(request_id, self.client._resume_state["response_credits"])


if __name__ == "__main__":
    unittest.main()
