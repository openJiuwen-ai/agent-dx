"""Reverse-tunnel receive-loop progress and response-state lifetime contracts."""

import asyncio
import json
import threading
import time
import unittest
import uuid
from types import SimpleNamespace
from unittest import mock

import httpx

from adx_environment import tunnel_client
from adx_environment.tunnel_client import TunnelClient
from adx_environment.tunnel_protocol import BinaryEnvelope, BinaryKind, hello_frame


class Peer:
    def __init__(self):
        self.incoming = asyncio.Queue()
        self.outgoing = asyncio.Queue()
        self.closed = asyncio.Event()
        self.block_pong = asyncio.Event()
        self.block_pong.set()

    def __aiter__(self):
        return self

    async def __anext__(self):
        message = await self.incoming.get()
        if message is None:
            raise StopAsyncIteration
        return message if isinstance(message, bytes) else json.dumps(message)

    async def send(self, message):
        frame = message if isinstance(message, bytes) else json.loads(message)
        if isinstance(frame, dict) and frame["type"] == "pong":
            await self.block_pong.wait()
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


class GatedUpload(httpx.AsyncBaseTransport):
    def __init__(self):
        self.release = asyncio.Event()
        self.body = None
        self.calls = 0

    async def handle_async_request(self, request):
        self.calls += 1
        await self.release.wait()
        self.body = await request.aread()
        return httpx.Response(200, stream=httpx.ByteStream(b"ok"))


class FakeClock:
    def __init__(self, start=1000.0):
        self.now = start

    def advance(self, seconds):
        self.now += seconds

    def monotonic(self):
        return self.now

    def wall(self):
        return self.now


class ChunkedStream(httpx.AsyncByteStream):
    def __init__(self, chunks):
        self.chunks = chunks

    async def __aiter__(self):
        for chunk in self.chunks:
            yield chunk


class StreamingUploadTransport(httpx.AsyncBaseTransport):
    def __init__(self):
        self.received = bytearray()

    async def handle_async_request(self, request):
        async for chunk in request.stream:
            self.received.extend(chunk)
        return httpx.Response(200, stream=ChunkedStream([b"ok"]))


class TunnelRecoveryTests(unittest.IsolatedAsyncioTestCase, TunnelClient):
    async def asyncSetUp(self):
        TunnelClient.__init__(self, "127.0.0.1:1", ping_interval=0.05, ping_timeout=0.1)
        self.peer = Peer()
        self.peer.feed(hello_frame(max_inflight=16))
        self.task = asyncio.create_task(self._proxy_loop(self.peer))
        await asyncio.sleep(0)

    async def asyncTearDown(self):
        self._stopping.set()
        await self.peer.close()
        self.task.cancel()
        await asyncio.gather(self.task, return_exceptions=True)
        await self._close_shared_http_client()

    def seed_response(self, count, retained_credits=0):
        request_id = str(uuid.uuid4())
        credit_queue = asyncio.Queue(maxsize=16)
        for _ in range(retained_credits):
            credit_queue.put_nowait(None)
        state = {
            "credits": credit_queue, "ready": asyncio.Event(), "changed": asyncio.Event(),
            "connection": None, "resume_task": None,
            "unacked": [(index, bytes([65 + index])) for index in range(count)],
            "next_offset": count, "send_lock": asyncio.Lock(), "ended": False,
            "begin_frame": {"type": "http_resp_begin", "id": request_id, "status": 200, "headers": []},
        }
        self._resume_state["response_credits"][request_id] = state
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
        self.peer.feed(hello_frame(max_inflight=16))
        self._resume_state["ws_ready"].set()
        self.task = asyncio.create_task(self._proxy_loop(self.peer))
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
        self.assertNotIn(blocked_id, self._resume_state["response_credits"])

    async def test_heartbeat_timeout_cancels_a_blocked_receiver(self):
        self._connected.set()
        self.peer.block_pong.clear()
        self.peer.feed({"type": "ping", "id": "blocked-send"})
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(asyncio.shield(self.task), 1)
        self.assertTrue(self.task.done())
        self.assertFalse(self._connected.is_set())

    async def test_full_upload_queue_preserves_end_across_reconnect(self):
        for binary_end in (False, True):
            with self.subTest(binary_end=binary_end):
                await self.peer.close()
                await asyncio.wait_for(self.task, 1)
                await self._close_shared_http_client()
                transport = GatedUpload()
                self._http_client = httpx.AsyncClient(transport=transport)
                self.peer = Peer()
                self._ws = self.peer
                self.peer.feed(hello_frame(max_inflight=16))
                self._resume_state["ws_ready"].set()
                self.task = asyncio.create_task(self._proxy_loop(self.peer))
                request_id = str(uuid.uuid4())
                begin = {"type": "http_req_begin", "id": request_id, "method": "POST",
                         "path": "/upload", "headers": [], "content_length": 16}
                self.peer.feed(begin)
                window = await asyncio.wait_for(self.peer.outgoing.get(), 1)
                self.assertEqual(window["type"], "window")
                for offset in range(16):
                    data = BinaryEnvelope(
                        request_id=request_id, kind=BinaryKind.HTTP_REQUEST_DATA,
                        payload=bytes([offset]), offset=offset, end_of_body=binary_end and offset == 15,
                    ).encode()
                    self.peer.feed(data)
                end = data if binary_end else {"type": "http_req_end", "id": request_id}
                if not binary_end:
                    self.peer.feed(end)
                await asyncio.sleep(0.03)
                await self.peer.close()
                try:
                    await asyncio.wait_for(asyncio.shield(self.task), 1)
                except asyncio.TimeoutError:
                    self.assertTrue(self.task.done())
                self.peer = Peer()
                self._ws = self.peer
                self.peer.feed(hello_frame(max_inflight=16))
                self._resume_state["ws_ready"].set()
                self.task = asyncio.create_task(self._proxy_loop(self.peer))
                self.peer.feed(begin)
                self.peer.feed(end)
                transport.release.set()
                deadline = asyncio.get_running_loop().time() + 1
                while True:
                    self.assertLess(asyncio.get_running_loop().time(), deadline, "upload did not finish")
                    frame = await asyncio.wait_for(self.peer.outgoing.get(), 1)
                    if isinstance(frame, bytes):
                        continue
                    if frame["type"] == "http_resp_begin":
                        self.peer.feed({"type": "window", "id": request_id, "credits": 16, "ack_offset": 0})
                    elif frame["type"] == "http_resp_end":
                        self.peer.feed({"type": "window", "id": request_id,
                                        "credits": 0, "ack_offset": 2, "complete": True})
                        break
                self.assertEqual(transport.body, bytes(range(16)))
                self.assertEqual(transport.calls, 1)

    async def test_failed_stream_releases_response_state(self):
        await self.peer.close()
        await asyncio.wait_for(self.task, 1)
        self.peer = Peer()
        self.peer.feed(hello_frame(max_inflight=16))
        self._http_client = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _request: httpx.Response(200, stream=BrokenStream())),
        )
        self._resume_state["ws_ready"].set()
        self.task = asyncio.create_task(self._proxy_loop(self.peer))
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
            self.assertNotIn(request_id, self._resume_state["response_credits"])

    async def test_heartbeat_shares_single_ping_timeout_budget_for_send_and_pong(self):
        """Ping send and Pong wait must share one ping_timeout budget when no Pong arrives."""
        await self.peer.close()
        await asyncio.wait_for(self.task, 1)

        class SlowPingPeer(Peer):
            def __init__(self):
                super().__init__()
                self.ping_started_at = None

            async def send(self, message):
                frame = message if isinstance(message, bytes) else json.loads(message)
                if isinstance(frame, dict) and frame["type"] == "ping":
                    self.ping_started_at = time.monotonic()
                    await asyncio.sleep(0.07)
                    await self.outgoing.put(frame)
                    return
                await self.outgoing.put(frame)

        self.peer = SlowPingPeer()
        self._ws = self.peer
        self._ping_interval = 0.02
        self._ping_timeout = 0.1
        self.peer.feed(hello_frame(max_inflight=16))
        self._resume_state["ws_ready"].set()
        self.task = asyncio.create_task(self._proxy_loop(self.peer))

        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(asyncio.shield(self.task), 1)
        elapsed = time.monotonic() - self.peer.ping_started_at
        self.assertTrue(self.peer.closed.is_set())
        self.assertGreaterEqual(elapsed, 0.08)
        self.assertLess(elapsed, 0.14, f"heartbeat exceeded single ping_timeout budget: {elapsed:.3f}s")

    async def test_disconnect_cancel_replayed_error_unblocks_first_new_request_under_max_inflight_one(self):
        """After window exhaustion, disconnect, and replayed Error on resume, the first new request succeeds."""
        await self.peer.close()
        await asyncio.wait_for(self.task, 1)
        await self._close_shared_http_client()

        first_closed = asyncio.Event()

        class MultiChunkStream(httpx.AsyncByteStream):
            def __init__(self, chunk_total, closed_event):
                self.chunk_total = chunk_total
                self.closed_event = closed_event

            async def __aiter__(self):
                for idx in range(self.chunk_total):
                    yield f"chunk-{idx:02d}\n".encode()

            async def aclose(self):
                self.closed_event.set()

        def handle_request(request):
            if request.url.path == "/first-stream":
                return httpx.Response(
                    200,
                    headers={"Content-Type": "text/event-stream"},
                    stream=MultiChunkStream(20, first_closed),
                )
            return httpx.Response(
                200,
                headers={"Content-Type": "text/event-stream"},
                stream=ChunkedStream([b"fresh-ok"]),
            )

        TunnelClient.__init__(self, "127.0.0.1:1", max_inflight=1, ping_interval=1000.0, ping_timeout=0.1)
        self._http_client = httpx.AsyncClient(
            transport=httpx.MockTransport(handle_request),
            limits=httpx.Limits(max_connections=1, max_keepalive_connections=1),
        )
        self.peer = Peer()
        self._ws = self.peer
        self.peer.feed(hello_frame(max_inflight=1, stream_window_frames=16))
        self.task = asyncio.create_task(self._proxy_loop(self.peer))

        first_rid = str(uuid.uuid4())
        self.peer.feed(
            {
                "type": "http_req",
                "id": first_rid,
                "method": "GET",
                "path": "/first-stream",
                "headers": [],
                "body": "",
            }
        )
        first_begin = await asyncio.wait_for(self.peer.outgoing.get(), 1)
        self.assertEqual(first_begin["type"], "http_resp_begin")
        self.assertEqual(first_begin["id"], first_rid)

        # Grant initial 16 credits and drain all 16 chunks so chunk 17 blocks waiting for credits.
        self.peer.feed({"type": "window", "id": first_rid, "credits": 16, "ack_offset": 0})
        for _ in range(16):
            envelope = await self.next_data()
            self.assertEqual(envelope.request_id, first_rid)
        await asyncio.sleep(0.02)

        # Disconnect WS while more chunks are still pending upstream.
        await self.peer.close()
        await asyncio.wait_for(self.task, 1)
        self.assertIn(first_rid, self._resume_state["response_credits"])
        self.assertEqual(len(self._resume_state["http_tasks"]), 1)

        # Reconnect same session: Execd replays Frame::Error for the cancelled stream
        # immediately before the very first new request arrives under max_inflight=1.
        self.peer = Peer()
        self._ws = self.peer
        self._resume_state["ws_ready"].set()
        self.peer.feed(hello_frame(max_inflight=1, stream_window_frames=16))
        self.peer.feed({"type": "error", "id": first_rid, "message": "downstream response closed"})
        second_rid = str(uuid.uuid4())
        self.peer.feed(
            {
                "type": "http_req",
                "id": second_rid,
                "method": "GET",
                "path": "/next",
                "headers": [],
                "body": "",
            }
        )
        self.task = asyncio.create_task(self._proxy_loop(self.peer))

        await asyncio.wait_for(first_closed.wait(), 1)
        second_begin = await asyncio.wait_for(self.peer.outgoing.get(), 1)
        self.assertEqual(second_begin["type"], "http_resp_begin", f"expected http_resp_begin, got {second_begin}")
        self.assertEqual(second_begin["id"], second_rid)
        self.assertEqual(second_begin["status"], 200)

        self.peer.feed({"type": "window", "id": second_rid, "credits": 4, "ack_offset": 0})
        second_data = await self.next_data()
        self.assertEqual((second_data.request_id, second_data.payload), (second_rid, b"fresh-ok"))
        second_end = await asyncio.wait_for(self.peer.outgoing.get(), 1)
        self.assertEqual(second_end, {"type": "http_resp_end", "id": second_rid})
        self.peer.feed({"type": "window", "id": second_rid, "credits": 0, "ack_offset": 8, "complete": True})
        await asyncio.sleep(0)
        self.assertNotIn(first_rid, self._resume_state["response_credits"])
        self.assertNotIn(first_rid, self._resume_state["inflight"])
        self.assertEqual(len(self._resume_state["http_tasks"]), 0)

    async def test_slow_continuous_upload_beyond_360s_succeeds(self):
        """Continuous 1 KiB/s uploads lasting >360s must not hit an artificial deadline."""
        await self.peer.close()
        await asyncio.wait_for(self.task, 1)
        await self._close_shared_http_client()

        clock = FakeClock(start=1000.0)
        fake_time = SimpleNamespace(monotonic=clock.monotonic, time=clock.wall)
        transport = StreamingUploadTransport()
        self._http_client = httpx.AsyncClient(transport=transport)
        self._ping_interval = 1000.0
        self.peer = Peer()
        self._ws = self.peer
        self._resume_state["ws_ready"].set()
        self.peer.feed(hello_frame(max_inflight=16, stream_window_frames=4))

        chunk_count = 400
        chunk_bytes = 1024
        with mock.patch.object(tunnel_client, "time", fake_time):
            self.task = asyncio.create_task(self._proxy_loop(self.peer))
            request_id = str(uuid.uuid4())
            self.peer.feed(
                {
                    "type": "http_req_begin",
                    "id": request_id,
                    "method": "POST",
                    "path": "/slow-upload",
                    "headers": [],
                    "content_length": chunk_count * chunk_bytes,
                }
            )
            init_win = await asyncio.wait_for(self.peer.outgoing.get(), 1)
            self.assertEqual(init_win["type"], "window")
            window_credits = init_win["credits"]

            for index in range(chunk_count):
                while window_credits <= 0:
                    frame = await asyncio.wait_for(self.peer.outgoing.get(), 1)
                    self.assertIsInstance(frame, dict)
                    self.assertNotEqual(frame.get("type"), "error", f"unexpected error: {frame}")
                    if frame.get("type") == "window":
                        window_credits += frame["credits"]
                clock.advance(1.0)
                payload = bytes([index % 251]) * chunk_bytes
                self.peer.feed(
                    BinaryEnvelope(
                        request_id=request_id,
                        kind=BinaryKind.HTTP_REQUEST_DATA,
                        payload=payload,
                        offset=index * chunk_bytes,
                        end_of_body=(index == chunk_count - 1),
                    ).encode()
                )
                window_credits -= 1
                await asyncio.sleep(0)

            self.assertEqual(clock.now, 1400.0)
            while True:
                frame = await asyncio.wait_for(self.peer.outgoing.get(), 2)
                if isinstance(frame, bytes):
                    continue
                self.assertNotEqual(frame.get("type"), "error", f"unexpected error: {frame}")
                if frame["type"] == "http_resp_begin":
                    self.assertEqual(frame["status"], 200)
                    self.peer.feed({"type": "window", "id": request_id, "credits": 4, "ack_offset": 0})
                elif frame["type"] == "http_resp_end":
                    self.peer.feed(
                        {"type": "window", "id": request_id, "credits": 0, "ack_offset": 2, "complete": True}
                    )
                    break

            self.assertEqual(len(transport.received), chunk_count * chunk_bytes)
            self.assertEqual(transport.received[:chunk_bytes], bytes([0]) * chunk_bytes)
            self.assertEqual(transport.received[-chunk_bytes:], bytes([(chunk_count - 1) % 251]) * chunk_bytes)

    async def test_ended_response_survives_301s_disconnect_and_interleaved_request(self):
        """Ended responses with unacked tail chunks must survive a 301s gap and interleaved traffic."""
        await self.peer.close()
        await asyncio.wait_for(self.task, 1)
        await self._close_shared_http_client()

        clock = FakeClock(start=1000.0)
        fake_time = SimpleNamespace(monotonic=clock.monotonic, time=clock.wall)
        release_tail = asyncio.Event()

        class TwoChunkStream(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield b"head-"
                await release_tail.wait()
                yield b"tail!"

        def handle_request(request):
            if request.url.path == "/first":
                return httpx.Response(200, stream=TwoChunkStream())
            return httpx.Response(200, stream=ChunkedStream([b"other"]))

        self._http_client = httpx.AsyncClient(transport=httpx.MockTransport(handle_request))
        self._ping_interval = 1000.0
        self.peer = Peer()
        self._ws = self.peer
        self._resume_state["ws_ready"].set()
        self.peer.feed(hello_frame(max_inflight=1))

        with mock.patch.object(tunnel_client, "time", fake_time):
            self.task = asyncio.create_task(self._proxy_loop(self.peer))
            rid1 = str(uuid.uuid4())
            self.peer.feed(
                {
                    "type": "http_req",
                    "id": rid1,
                    "method": "GET",
                    "path": "/first",
                    "headers": [],
                    "body": "",
                }
            )
            begin1 = await asyncio.wait_for(self.peer.outgoing.get(), 1)
            self.assertEqual(begin1["type"], "http_resp_begin")
            self.peer.feed({"type": "window", "id": rid1, "credits": 2, "ack_offset": 0})
            head_frame = await self.next_data()
            self.assertEqual((head_frame.offset, head_frame.payload), (0, b"head-"))
            self.peer.feed({"type": "window", "id": rid1, "credits": 0, "ack_offset": 5})
            await asyncio.sleep(0)

            # Tail chunk and HttpRespEnd finish before peer acks, then link drops.
            release_tail.set()
            tail_sent = await self.next_data()
            self.assertEqual((tail_sent.offset, tail_sent.payload), (5, b"tail!"))
            end_sent = await asyncio.wait_for(self.peer.outgoing.get(), 1)
            self.assertEqual(end_sent, {"type": "http_resp_end", "id": rid1})
            await self.peer.close()
            await asyncio.wait_for(self.task, 1)

            state1 = self._resume_state["response_credits"][rid1]
            self.assertTrue(state1["ended"])
            self.assertEqual(state1["unacked"], [(5, b"tail!")])

            # Advance past 300s and reconnect; serve an interleaved request first.
            clock.advance(301.0)
            self.peer = Peer()
            self._ws = self.peer
            self._resume_state["ws_ready"].set()
            self.peer.feed(hello_frame(max_inflight=1))
            self.task = asyncio.create_task(self._proxy_loop(self.peer))

            rid2 = str(uuid.uuid4())
            self.peer.feed(
                {
                    "type": "http_req_begin",
                    "id": rid2,
                    "method": "GET",
                    "path": "/other",
                    "headers": [],
                    "content_length": 0,
                }
            )
            win2 = await asyncio.wait_for(self.peer.outgoing.get(), 1)
            self.assertEqual(win2["type"], "window")
            self.peer.feed({"type": "http_req_end", "id": rid2})
            begin2 = await asyncio.wait_for(self.peer.outgoing.get(), 1)
            self.assertEqual(begin2["type"], "http_resp_begin")
            self.peer.feed({"type": "window", "id": rid2, "credits": 4, "ack_offset": 0})
            other_data = await self.next_data()
            self.assertEqual(other_data.payload, b"other")
            end2 = await asyncio.wait_for(self.peer.outgoing.get(), 1)
            self.assertEqual(end2, {"type": "http_resp_end", "id": rid2})
            self.peer.feed(
                {"type": "window", "id": rid2, "credits": 0, "ack_offset": 5, "complete": True}
            )

            # Original stream's unacked tail chunk and HttpRespEnd must still replay cleanly.
            self.assertIn(rid1, self._resume_state["response_credits"])
            self.peer.feed(
                {
                    "type": "http_req",
                    "id": rid1,
                    "method": "GET",
                    "path": "/first",
                    "headers": [],
                    "body": "",
                }
            )
            replayed_begin = await asyncio.wait_for(self.peer.outgoing.get(), 1)
            self.assertEqual(replayed_begin["type"], "http_resp_begin")
            self.assertEqual(replayed_begin["id"], rid1)
            self.peer.feed({"type": "window", "id": rid1, "credits": 4, "ack_offset": 5})
            replayed_tail = await self.next_data()
            self.assertEqual(
                (replayed_tail.request_id, replayed_tail.offset, replayed_tail.payload),
                (rid1, 5, b"tail!"),
            )
            replayed_end = await asyncio.wait_for(self.peer.outgoing.get(), 1)
            self.assertEqual(replayed_end, {"type": "http_resp_end", "id": rid1})
            self.peer.feed(
                {"type": "window", "id": rid1, "credits": 0, "ack_offset": 10, "complete": True}
            )
            await asyncio.sleep(0)
            self.assertNotIn(rid1, self._resume_state["response_credits"])

    async def test_active_http_ids_tracks_retained_inflight_and_excludes_completed(self):
        """Hello active_http_ids includes inflight, stream_requests, and response_credits only."""
        rid_inflight = str(uuid.uuid4())
        rid_upload = str(uuid.uuid4())
        rid_response, _ = self.seed_response(1)
        rid_completed = str(uuid.uuid4())
        self._resume_state["inflight"][rid_inflight] = object()
        self._resume_state["stream_requests"][rid_upload] = {"task": object()}
        self._resume_state["completed"][rid_completed] = ({"type": "http_resp", "id": rid_completed}, time.monotonic())
        self.assertEqual(
            self._active_http_ids(),
            sorted([rid_inflight, rid_upload, rid_response]),
        )
        self.assertNotIn(rid_completed, self._active_http_ids())

    async def test_reconnect_hello_redeclares_active_http_ids_after_dropped_error(self):
        """If a relay drops Error before SDK sees it, next reconnect advertises active_http_ids again."""
        from websockets.asyncio.server import serve

        await self.peer.close()
        await asyncio.wait_for(self.task, 1)
        await self._close_shared_http_client()

        first_closed = threading.Event()

        class MultiChunkStream(httpx.AsyncByteStream):
            def __init__(self, chunk_total, closed_event):
                self.chunk_total = chunk_total
                self.closed_event = closed_event

            async def __aiter__(self):
                for idx in range(self.chunk_total):
                    yield f"chunk-{idx:02d}\n".encode()

            async def aclose(self):
                self.closed_event.set()

        def handle_request(request):
            if request.url.path == "/first-stream":
                return httpx.Response(
                    200,
                    headers={"Content-Type": "text/event-stream"},
                    stream=MultiChunkStream(20, first_closed),
                )
            return httpx.Response(
                200,
                headers={"Content-Type": "text/event-stream"},
                stream=ChunkedStream([f"ok:{request.url.path}".encode()]),
            )

        hellos: list[dict] = []
        results: list[tuple[str, int, bytes]] = []
        first_rid = str(uuid.uuid4())
        second_rid = str(uuid.uuid4())
        third_rid = str(uuid.uuid4())
        done_event = asyncio.Event()
        connection_index = 0

        async def peer_handler(ws):
            nonlocal connection_index
            connection_index += 1
            attempt = connection_index
            client_hello = json.loads(await ws.recv())
            hellos.append(client_hello)
            await ws.send(json.dumps(hello_frame(max_inflight=1, stream_window_frames=16)))

            if attempt == 1:
                await ws.send(
                    json.dumps(
                        {
                            "type": "http_req",
                            "id": first_rid,
                            "method": "GET",
                            "path": "/first-stream",
                            "headers": [],
                            "body": "",
                        }
                    )
                )
                begin = json.loads(await ws.recv())
                assert begin["type"] == "http_resp_begin" and begin["id"] == first_rid
                await ws.send(json.dumps({"type": "window", "id": first_rid, "credits": 16, "ack_offset": 0}))
                for _ in range(16):
                    raw = await ws.recv()
                    assert isinstance(raw, bytes)
                # Drop connection while chunk 17 is still blocked waiting for credits.
                await ws.close()
                return

            if attempt == 2:
                # Simulate relay dropping Execd's replayed Error before forwarding to SDK.
                await ws.close()
                return

            if attempt == 3:
                # SDK re-advertised first_rid in active_http_ids; peer sends Error before new requests.
                await ws.send(
                    json.dumps({"type": "error", "id": first_rid, "message": "downstream response closed"})
                )
                for rid, path in ((second_rid, "/next-1"), (third_rid, "/next-2")):
                    await ws.send(
                        json.dumps(
                            {
                                "type": "http_req",
                                "id": rid,
                                "method": "GET",
                                "path": path,
                                "headers": [],
                                "body": "",
                            }
                        )
                    )
                    begin = json.loads(await ws.recv())
                    assert begin["type"] == "http_resp_begin" and begin["id"] == rid, f"unexpected {begin}"
                    await ws.send(json.dumps({"type": "window", "id": rid, "credits": 4, "ack_offset": 0}))
                    data_raw = await ws.recv()
                    assert isinstance(data_raw, bytes)
                    env = BinaryEnvelope.decode(data_raw)
                    end = json.loads(await ws.recv())
                    assert end == {"type": "http_resp_end", "id": rid}
                    await ws.send(
                        json.dumps(
                            {
                                "type": "window",
                                "id": rid,
                                "credits": 0,
                                "ack_offset": len(env.payload),
                                "complete": True,
                            }
                        )
                    )
                    results.append((rid, begin["status"], env.payload))
                done_event.set()
                await ws.wait_closed()

        client = TunnelClient("127.0.0.1:1", max_inflight=1, ping_interval=3600.0, ping_timeout=10.0)
        original_async_client = tunnel_client.httpx.AsyncClient

        def make_mock_client(*_args, **_kwargs):
            return original_async_client(
                transport=httpx.MockTransport(handle_request),
                limits=httpx.Limits(max_connections=1, max_keepalive_connections=1),
            )

        with (
            mock.patch.object(tunnel_client, "_RECONNECT_DELAY", 0.02),
            mock.patch.object(tunnel_client.httpx, "AsyncClient", side_effect=make_mock_client),
        ):
            async with serve(peer_handler, "127.0.0.1", 0, ping_interval=None) as server:
                url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
                try:
                    self.assertTrue(await asyncio.to_thread(client.start, url, 5))
                    await asyncio.wait_for(done_event.wait(), 5)
                    self.assertTrue(await asyncio.to_thread(first_closed.wait, 2))
                finally:
                    await asyncio.to_thread(client.stop)

        self.assertGreaterEqual(len(hellos), 3)
        self.assertEqual(hellos[0]["active_http_ids"], [])
        self.assertEqual(hellos[1]["session_id"], hellos[0]["session_id"])
        self.assertEqual(hellos[1]["active_http_ids"], [first_rid])
        self.assertEqual(hellos[2]["session_id"], hellos[0]["session_id"])
        self.assertEqual(hellos[2]["active_http_ids"], [first_rid])
        self.assertEqual(
            results,
            [(second_rid, 200, b"ok:/next-1"), (third_rid, 200, b"ok:/next-2")],
        )


if __name__ == "__main__":
    unittest.main()
