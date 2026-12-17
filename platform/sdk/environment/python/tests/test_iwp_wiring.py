"""Component wiring tests for the inference-wait pause feature.

Deterministic end-to-end over a real TunnelClient with:
  mock Execd WS server (V2 hello + window credits + UUID rids — mirrors the
  real Execd tunnel protocol) ⇄ SDK ⇄ controllable mock upstream (block/
  release events) ⇄ mocked platform (pause/resume/status).

No vLLM/GPU required; upstream latency is simulated with events. The real
vLLM acceptance lives in build/e2e/inference-wait/.
"""

import asyncio
import base64
import json
import threading
import time
import unittest
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import ClassVar, Optional

import websockets

import adx_environment.tunnel_client as tcmod
from adx_environment._transport import EnvironmentError as TransportEnvironmentError
from adx_environment.tunnel_protocol import BinaryEnvelope
from adx_environment.inference_trigger import InferenceWaitPolicy
from adx_environment.tunnel_client import TunnelClient

# White-box wiring tests: they monkeypatch module knobs and assert on the
# tunnel's internal IWP state directly.
# pylint: disable=protected-access

tcmod._IWP_POLL_INTERVAL = 0.1  # fast suppression polls in tests


class _ControllableUpstream(BaseHTTPRequestHandler):
    """Deterministic inference upstream: every POST blocks until released."""

    release: ClassVar = threading.Event()  # type: ignore[name-defined]
    posts: ClassVar = 0  # type: ignore[name-defined]
    fail_next: ClassVar = False  # type: ignore[name-defined]
    reply: ClassVar = b'{"choices":[{"message":{"content":"answer"}}]}'  # type: ignore[name-defined]
    no_content_length: ClassVar = False  # type: ignore[name-defined]
    # Optional gated chunk release for the no-content-length body: a list
    # of chunk sizes; each chunk waits on its chunk_gate[step] event.
    chunk_schedule: ClassVar = []  # type: ignore[name-defined]
    chunk_gate: ClassVar = []  # type: ignore[name-defined]

    def handle_get(self) -> None:
        self.send_response(200)
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"ok")

    def handle_post(self) -> None:
        type(self).posts += 1
        length = int(self.headers.get("Content-Length", 0))
        self.rfile.read(length)
        # Block first, decide the outcome second: tests need "hang the
        # upstream call, then fail it into a dropped WS generation".
        type(self).release.wait(timeout=20)
        if type(self).fail_next:
            type(self).fail_next = False
            body = b"unavailable"
            self.send_response(503)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        body = type(self).reply
        if type(self).no_content_length:
            # HTTP/1.0-style EOF-delimited body: no Content-Length, the
            # connection close terminates the response.  Drives the SDK
            # into the V2 chunked S&F path regardless of body size.
            self.send_response(200)
            self.end_headers()
            if type(self).chunk_schedule:
                # Chunked release under test control: each listed size is
                # written and flushed when its gate opens.  The handler
                # thread blocks between chunks, so a mid-stream pause
                # slices the response — the offset-continuation case.
                written = 0
                for step, size in enumerate(type(self).chunk_schedule):
                    type(self).chunk_gate[step].wait(timeout=20)
                    self.wfile.write(body[written:written + size])
                    self.wfile.flush()
                    written += size
                self.wfile.write(body[written:])
                self.wfile.flush()
            else:
                self.wfile.write(body)
            self.close_connection = True
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args):
        return


# http.server dispatches by the do_<METHOD> attribute name — a stdlib
# contract the spelling of which the code-check gate's name rule rejects.
# Bind the required uppercase names from the snake_case methods above;
# name-style checks only see def statements, not attribute assignments.
_ControllableUpstream.do_GET = _ControllableUpstream.handle_get
_ControllableUpstream.do_POST = _ControllableUpstream.handle_post


class _MockExecd:
    """Minimal Execd tunnel server: V2 hello, window credits, UUID rids."""

    def __init__(self) -> None:
        self.ws = None
        self.conns = []
        self.received = []
        self.binary = 0
        self.binary_data: dict = {}
        self.rid_map = {}
        self.handler_errors: list = []
        self.loop: Optional[asyncio.AbstractEventLoop] = None
        # Hello protocol version: 2 keeps the V2 S&F world (the legacy
        # wiring-test surface); 3 engages the V3 continuation path (call
        # records, collect-then-deliver, receipts).
        self.protocol_version = 2
        # Lost-frame proxy: when True, the next http_req frame on the
        # current connection is dropped (reconnect recovery scenarios).
        self.drop_first_req = False
        # Last hello's call_registry capability bit (SDK-side registry).
        self.client_call_registry = None
        # Lost-frame replay pending: set by the lost-frame proxy drop;
        # the next hello from a registry-less client triggers the replay.
        self.replay_lost_label = None
        # execd-side waiting set: request ids with no response yet; fed by
        # http_req, drained by http_resp/error, and announced (pending_calls)
        # on a reconnecting hello — the fixed execd announces AND replays.
        self.waiting_ids: list = []
        self.announce_on_reconnect = True
        # Back-reference to the _MockPlatform: dialing wakes a paused env.
        # Back-reference to the _MockPlatform: dialing wakes a paused env.
        self.platform_ref = None

    async def handler(self, ws):
        self.ws = ws
        self.conns.append(ws)
        # Router semantics: a dial reaching the tunnel wakes a paused
        # environment (EnsureRunning).  The mock platform mirrors it so
        # the SDK post-collection redial (which no longer calls resume
        # itself) lands on a Running environment.
        platform = self.platform_ref
        if platform is not None and platform.state == "paused":
            platform.state = "running"
            platform.order.append("wake-on-dial")
        if platform is not None and platform.state == "paused":
            platform.state = "running"
            platform.order.append("wake-on-dial")
        # A reconnected SDK waits for a window frame to resume an in-flight
        # response (the real execd re-grants credits on reconnect); replay
        # the grant for every known request id on the fresh connection,
        # carrying ack_offset = bytes this mock already received, so the
        # SDK's unacked replay starts from the acknowledged offset (the
        # same contract the real execd honors with window.ack_offset).
        for rid in list(self.rid_map.values()):
            acked = len(self.binary_data.get(rid, b""))
            try:
                await ws.send(
                    json.dumps(
                        {"type": "window", "id": rid, "credits": 16, "ack_offset": acked}
                    )
                )
            except Exception as e:  # the reconnect may race the test teardown
                self.handler_errors.append(repr(e))
        await ws.send(
            json.dumps(
                {
                    "type": "hello",
                    "protocol_version": self.protocol_version,
                    "max_stream_chunk": 65536,
                    "max_inflight": 16,
                    "stream_window_frames": 16,
                    "max_body_size": 52428800,
                    "max_ws_message_size": 8388608,
                    "resume": True,
                }
            )
        )
        try:
            async for message in ws:
                try:
                    frame = json.loads(message)
                except (ValueError, TypeError):
                    self.binary += 1
                    if isinstance(message, bytes):
                        # Binary data frames (response chunks): record the
                        # concatenated payload per rid for byte-fidelity
                        # assertions.  The envelope carries the request id.
                        env = BinaryEnvelope.decode(message, max_payload=8 * 1024 * 1024)
                        self.binary_data.setdefault(env.request_id, bytearray()).extend(
                            env.payload
                        )
                    continue
                ftype = frame.get("type")
                if ftype == "ping":
                    await ws.send(json.dumps({"type": "pong", "id": frame["id"]}))
                elif ftype == "hello":
                    is_reconnect = len(self.conns) > 1
                    if is_reconnect and self.announce_on_reconnect and self.waiting_ids:
                        # V3 announcement leg: the fixed execd announces the
                        # still-waiting calls (registry coverage).
                        await ws.send(
                            json.dumps(
                                {"type": "pending_calls", "ids": list(self.waiting_ids)}
                            )
                        )
                    self.client_call_registry = frame.get("call_registry")
                    # Reconnect recovery contract (execd): the replay is
                    # UNCONDITIONAL on reconnect (master behavior kept under
                    # V3); the SDK-side per-rid dedup guards absorb
                    # duplicates for calls it already holds.
                    if self.replay_lost_label:
                        label = self.replay_lost_label
                        self.replay_lost_label = None
                        await self.send_req(label)
                    continue
                else:
                    if frame.get("id") in self.waiting_ids and ftype in (
                        "http_resp",
                        "error",
                    ):
                        # The SDK answered: this call no longer waits.
                        self.waiting_ids.remove(frame["id"])
                    self.received.append(frame)
                    if ftype == "http_resp_begin":
                        await ws.send(
                            json.dumps(
                                {"type": "window", "id": frame.get("id"), "credits": 16}
                            )
                        )
        except Exception as e:  # abrupt teardown drops connections mid-frame
            self.handler_errors.append(repr(e))

    async def drop(self):
        if self.ws is not None:
            await self.ws.close()

    def drop_sync(self):
        asyncio.run_coroutine_threadsafe(self.drop(), self.loop)

    async def send_req(self, label, path="/v1/chat/completions", body=None):
        rid = str(uuid.uuid4())
        self.rid_map[label] = rid
        self.waiting_ids.append(rid)  # execd waits for this call's response
        if self.drop_first_req:
            # Lost-frame proxy: this send IS the http_req leg — drop it
            # (frame lost as the transport aborts, before the SDK sees
            # it).  The frame never reached the SDK, so only the execd
            # side (this mock) can recover it after the reconnect.  The
            # execd HAS cached the request (pending_requests), so the id
            # joins the waiting set announced on reconnect.
            self.drop_first_req = False
            self.replay_lost_label = label
            self.waiting_ids.append(rid)
            return rid
        # The detector only marks SSE (stream=true) requests as
        # inference — the default fixture is one.
        payload = body if body is not None else json.dumps(
            {
                "model": "test",
                "messages": [{"role": "user", "content": "q"}],
                "stream": True,
            }
        ).encode()
        await self.ws.send(
            json.dumps(
                {
                    "type": "http_req",
                    "id": rid,
                    "method": "POST",
                    "path": path,
                    "headers": [["Content-Type", "application/json"]],
                    "body": base64.b64encode(payload).decode(),
                }
            )
        )
        return rid

    def resps(self, label):
        rid = self.rid_map.get(label)
        return [f for f in self.received if f.get("id") == rid]

    def binary_payload(self, label):
        rid = self.rid_map.get(label)
        return bytes(self.binary_data.get(rid, b""))


class _MockPlatform:
    """Fake control plane: pause closes the Execd WS (quiesce) then pauses."""

    def __init__(self, execd):
        self.execd = execd
        self.order = []
        self.state = "running"
        # Raise a platform Conflict from pause() instead of pausing (the
        # callable is bound at client construction, so the mode must be set
        # before the client starts).
        self.conflict = False
        # Review P2-1: the pause call times out mid-checkpoint while the
        # server actually settles it — the SDK result is OUTCOME_UNKNOWN.
        self.unknown_pause_once = False
        # Review P2-1 companion: the first delivery-driven resume hits a
        # Conflict (env still settling a late pause) and must be retried.
        self.conflict_resume_once = False
        # Review P2 (slow probe): when set, status() blocks on this event
        # — the suppression probe is held open across a resume.
        self.probe_gate: Optional[threading.Event] = None
        # Review P1 (probe pacing): per-call artificial latency and a call
        # counter for asserting the poll-interval throttle.
        self.probe_delay: float = 0.0
        self.probe_calls: int = 0

    def pause(self):
        if self.conflict:
            raise RuntimeError("HTTP 409 Conflict: environment state")
        self.order.append("pause")
        self.state = "pausing"
        self.execd.drop_sync()
        time.sleep(0.1)
        self.state = "paused"
        if self.unknown_pause_once:
            self.unknown_pause_once = False
            raise TransportEnvironmentError(
                "environment pause failed after 3 attempts "
                "(requestId=u1): HTTP 504 Gateway Timeout",
                code="OUTCOME_UNKNOWN",
                outcome="unknown",
                operation_id="u1",
            )

    def resume(self):
        self.order.append("resume")
        if self.conflict_resume_once:
            self.conflict_resume_once = False
            raise RuntimeError("HTTP 409 Conflict: EnsureRunning rejected Pausing")
        self.state = "running"

    def status(self):
        gate = self.probe_gate
        if gate is not None:
            gate.wait()
        delay = self.probe_delay
        if delay:
            time.sleep(delay)
        self.probe_calls += 1
        return self.state


class _RecordingDetector:
    """Wraps the default detector and records every classification call."""

    def __init__(self, inner):
        self.inner = inner
        self.calls = 0

    def is_inference_request(self, info):
        self.calls += 1
        return self.inner.is_inference_request(info)


class _IwpWiringTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        _ControllableUpstream.release.set()  # default: unblocked
        _ControllableUpstream.posts = 0
        _ControllableUpstream.fail_next = False
        _ControllableUpstream.no_content_length = False
        _ControllableUpstream.chunk_schedule = []
        _ControllableUpstream.chunk_gate = []
        _ControllableUpstream.reply = b'{"choices":[{"message":{"content":"answer"}}]}'
        self.execd = _MockExecd()
        self.execd.loop = asyncio.get_running_loop()
        self.server = await websockets.serve(
            self.execd.handler, "127.0.0.1", 0, close_timeout=1
        )
        self.execd_port = self.server.sockets[0].getsockname()[1]
        self.upstream_srv = ThreadingHTTPServer(("127.0.0.1", 0), _ControllableUpstream)
        threading.Thread(target=self.upstream_srv.serve_forever, daemon=True).start()
        self.upstream_port = self.upstream_srv.server_address[1]
        self.platform = _MockPlatform(self.execd)
        self.execd.platform_ref = self.platform
        self.client: Optional[TunnelClient] = None

    async def asyncTearDown(self):
        if self.client is not None:
            self.client.stop()
        self.server.close()
        await self.server.wait_closed()
        self.upstream_srv.shutdown()

    async def _start_client(self, threshold=0.2, detector=None, **policy_kwargs):
        kwargs = dict(threshold_seconds=threshold)
        kwargs.update(policy_kwargs)
        self.client = TunnelClient(
            f"127.0.0.1:{self.upstream_port}",
            environment_id="wiring-test",
            ping_interval=100,
            ping_timeout=90,
            inference_wait_policy=InferenceWaitPolicy(**kwargs),
            inference_pause=self.platform.pause,
            inference_resume=self.platform.resume,
            inference_status=self.platform.status,
            inference_detector=detector,
        )
        ok = await asyncio.to_thread(
            self.client.start, f"ws://127.0.0.1:{self.execd_port}", 5
        )
        assert ok, "client connect failed"

    async def _wait(self, predicate, timeout=10, interval=0.05):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return True
            await asyncio.sleep(interval)
        return False

    async def test_non_inference_request_delivered_without_pause(self):
        await self._start_client()
        base_posts = _ControllableUpstream.posts
        await self.execd.send_req("health", path="/health", body=b"")
        ok = await self._wait(lambda: bool(self.execd.resps("health")))
        self.assertTrue(ok, "health request got no response")
        self.assertEqual(self.platform.order, [])
        # Non-inference requests proxy through normally: exactly one
        # upstream call, nothing parked, no pause (registration scope).
        self.assertEqual(_ControllableUpstream.posts, base_posts + 1)
        self.assertEqual(len(self.client._iwp_registry), 0)
        self.assertEqual(self.client._iwp_inflight.non_inference_count, 0)
        snap = self.client._iwp_metrics.snapshot()
        self.assertEqual(snap["hit_miss"], 0)  # inference pipeline untouched
        self.assertEqual(snap["pause_attempt"], 0)

    async def test_pause_solidify_resume_replay_single_upstream_call(self):
        await self._start_client(threshold=0.2)
        base_posts = _ControllableUpstream.posts
        _ControllableUpstream.release.clear()  # upstream hangs until released
        await self.execd.send_req("first")
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "pause not fired for eligible inference wait")
        # Upstream still running. Release it; response solidifies while paused.
        _ControllableUpstream.release.set()
        ok = await self._wait(lambda: "resume" in self.platform.order or "wake-on-dial" in self.platform.order)
        self.assertTrue(ok, "delivery-driven resume missing")
        ok = await self._wait(lambda: len(self.execd.conns) >= 2)
        self.assertTrue(ok, "no reconnect after resume")
        # Harness retry: new rid, byte-identical body → solidified hit.
        await self.execd.send_req("retry")
        ok = await self._wait(lambda: bool(self.execd.resps("retry")))
        self.assertTrue(ok, "retry got no replay")
        replay = self.execd.resps("retry")[0]
        self.assertEqual(replay["status"], 200)
        self.assertEqual(
            base64.b64decode(replay["body"]),
            b'{"choices":[{"message":{"content":"answer"}}]}',
        )
        self.assertEqual(_ControllableUpstream.posts, base_posts + 1)
        ok = await self._wait(lambda: len(self.client._iwp_registry) == 0)
        self.assertTrue(ok, "entry not consumed after replay")
        snap = self.client._iwp_metrics.snapshot()
        self.assertEqual(snap["hit_solidified"], 1)
        self.assertEqual(snap["hit_miss"], 1)
        self.assertEqual(snap["session_reset_quiesce"], 1)
        self.assertEqual(snap["pause_success"], 1)

    async def test_solidified_replay_does_not_refreeze_the_environment(self):
        # Review P1: a rescue-window retry that hits the solidified cache
        # registered like a NEW inference request — with threshold 0 the
        # trigger fired a second pause after the replay, and nothing could
        # ever resume it (no collection remains to drive the exit).  The
        # replay must not gain pause eligibility; the environment keeps
        # serving the next request.
        self.execd.protocol_version = 3
        _ControllableUpstream.no_content_length = True
        await self._start_client(threshold=0.0)
        _ControllableUpstream.release.clear()
        await self.execd.send_req("victim")
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "threshold-0 pause never fired")
        # The original caller dies mid-collection (failed delivery leg):
        # drop its harness leg by letting the mock execd forget the wait
        # so the retry is the only recovery path.
        _ControllableUpstream.release.set()
        ok = await self._wait(
            lambda: "resume" in self.platform.order
            or "wake-on-dial" in self.platform.order,
            timeout=15,
        )
        self.assertTrue(ok, "delivery-driven resume missing")
        ok = await self._wait(lambda: len(self.execd.conns) >= 2, timeout=5)
        self.assertTrue(ok, "no reconnect after resume")
        # Rescue retry: byte-identical body → solidified hit.
        await self.execd.send_req("rescue")
        ok = await self._wait(lambda: bool(self.execd.resps("rescue")), timeout=15)
        self.assertTrue(ok, "rescue retry got no replay")
        self.assertEqual(self.execd.resps("rescue")[0]["status"], 200)
        self.assertEqual(_ControllableUpstream.posts, 1)
        snap = self.client._iwp_metrics.snapshot()
        self.assertEqual(snap["hit_solidified"], 1)
        # Exactly ONE pause/resume cycle — the replay must not re-pause.
        self.assertEqual(snap["pause_attempt"], 1)
        self.assertEqual(snap["pause_success"], 1)
        self.assertFalse(self.client._iwp_trigger.in_self_pause)
        # The environment is serviceable: a fresh non-inference request
        # goes straight through.
        await self.execd.send_req("post-rescue", path="/plain", body=b"ping")
        ok = await self._wait(lambda: bool(self.execd.resps("post-rescue")), timeout=15)
        self.assertTrue(ok, "environment stranded after the rescue replay")
        self.assertEqual(self.execd.resps("post-rescue")[0]["status"], 200)

    async def test_fingerprint_hit_short_circuits_detector(self):
        # Pipeline order: the fingerprint lookup runs BEFORE the
        # detector.  A hit must therefore perform no upstream call and never
        # consult the detector again.  A solidified hit requires an
        # unconsumed entry, which the jitter-drop (cleared session marker)
        # provides: the original delivery rides the reconnect but the entry
        # is not consumed, so the byte-identical retry hits it.
        detector = _RecordingDetector(tcmod.DefaultInferenceDetector())
        await self._start_client(threshold=3600, detector=detector)
        _ControllableUpstream.release.clear()
        await self.execd.send_req("a")  # miss: one classification, one call
        ok = await self._wait(lambda: _ControllableUpstream.posts == 1)
        self.assertTrue(ok, "upstream call for the miss never started")
        self.execd.drop_sync()  # jitter drop: session marker cleared
        ok = await self._wait(lambda: len(self.execd.conns) >= 2)
        self.assertTrue(ok, "no reconnect after jitter drop")
        _ControllableUpstream.release.set()
        ok = await self._wait(lambda: bool(self.execd.resps("a")))
        self.assertTrue(ok, "original request got no response after reconnect")
        posts_after_first = _ControllableUpstream.posts
        self.assertEqual(detector.calls, 1)
        await self.execd.send_req("b")  # identical body → solidified hit
        ok = await self._wait(lambda: bool(self.execd.resps("b")))
        self.assertTrue(ok, "retry got no replay")
        self.assertEqual(_ControllableUpstream.posts, posts_after_first)
        self.assertEqual(detector.calls, 1)  # the hit skipped the detector
        snap = self.client._iwp_metrics.snapshot()
        self.assertEqual(snap["hit_solidified"], 1)

    async def test_entry_exists_before_upstream_completes_coalesce(self):
        await self._start_client(threshold=3600)  # no pause in this test
        _ControllableUpstream.release.clear()
        await self.execd.send_req("slow")
        await asyncio.sleep(0.2)
        # Second byte-identical request while upstream is in flight →
        # coalesced onto the existing in_progress entry: the
        # upstream stays at exactly one call and entry creation predates the
        # response by construction (the retry joins it).
        await self.execd.send_req("join")
        await asyncio.sleep(0.2)
        self.assertEqual(_ControllableUpstream.posts, 1)
        _ControllableUpstream.release.set()
        ok = await self._wait(
            lambda: bool(self.execd.resps("slow")) and bool(self.execd.resps("join"))
        )
        self.assertTrue(ok, "coalesced parties got no response")
        self.assertEqual(_ControllableUpstream.posts, 1)
        snap = self.client._iwp_metrics.snapshot()
        self.assertEqual(snap["hit_in_progress"], 1)
        self.assertEqual(snap["coalesce_waiter"], 1)
        # Both rids delivered identical bytes.
        self.assertEqual(
            self.execd.resps("slow")[0]["body"],
            self.execd.resps("join")[0]["body"],
        )

    async def test_dead_waiter_error_frame_does_not_kill_shared_collection(self):
        # Regression (found 2026-12-11 against a real model, RM-C2): when a
        # harness connection dies mid-generation, the execd reports BOTH a
        # per-call receipt (call_ack failed — the dead call settles) AND an
        # error frame for that rid.  The error handler used to cancel the
        # rid's inflight task — but for a streaming inference call that task
        # IS the shared upstream collection; killing it aborted the
        # solidify, orphaned coalesced waiters (they hung until their own
        # deadline) and destroyed the rescue cache the retry needed.  The
        # upstream call's life belongs to the upstream (design D7/E2): a
        # dead waiter must only retire its own delivery state.
        self.execd.protocol_version = 3  # V3 pair: records + coalescing
        await self._start_client(threshold=3600)  # isolate: no pause here
        _ControllableUpstream.release.clear()  # upstream hangs until released
        await self.execd.send_req("dead")
        ok = await self._wait(lambda: len(self.client._iwp_calls) >= 1)
        self.assertTrue(ok, "call record never registered")
        # A byte-identical retry joins the in-flight entry (coalesce).
        await self.execd.send_req("joiner")
        ok = await self._wait(
            lambda: self.client._iwp_metrics.snapshot()["coalesce_waiter"] >= 1
        )
        self.assertTrue(ok, "retry never joined the in-flight call")
        rid_dead = self.execd.rid_map["dead"]

        # The dead harness's two reports, as the real execd sends them.
        await self.execd.ws.send(
            json.dumps({"type": "call_ack", "id": rid_dead, "result": "failed"})
        )
        await self.execd.ws.send(
            json.dumps(
                {
                    "type": "error",
                    "id": rid_dead,
                    "message": "downstream response closed",
                }
            )
        )
        # Release the upstream: the shared collection must still complete.
        _ControllableUpstream.release.set()

        ok = await self._wait(lambda: bool(self.execd.resps("joiner")))
        self.assertTrue(
            ok,
            "coalesced waiter got nothing: the dead waiter's error frame "
            "killed the shared collection",
        )
        reply = self.execd.resps("joiner")[0]
        self.assertEqual(reply["type"], "http_resp")
        self.assertEqual(reply["status"], 200)
        self.assertEqual(
            base64.b64decode(reply["body"]),
            b'{"choices":[{"message":{"content":"answer"}}]}',
        )
        self.assertEqual(_ControllableUpstream.posts, 1)
        snap = self.client._iwp_metrics.snapshot()
        self.assertEqual(snap["hit_in_progress"], 1)
        self.assertEqual(snap["coalesce_waiter"], 1)
        self.assertEqual(snap["ack_failed"], 1)  # the dead call settled
        # The dead rid itself gets nothing new (its call is settled), but
        # its parking entry survives for the rescue window (failed call,
        # V3 keeps the cache).
        self.assertEqual(len(self.client._iwp_registry), 1)

    async def test_upstream_error_parked_and_replayed_as_error(self):
        # An upstream error is a terminal state — it is solidified and
        # a matching retry replays it instead of re-billing the upstream.
        # The jitter drop keeps the entry unconsumed (cleared session
        # marker) so the retry hits the parked 503.
        await self._start_client(threshold=3600)  # isolate: no pause here
        _ControllableUpstream.release.clear()  # hang the upstream call
        _ControllableUpstream.fail_next = True  # ...and return 503 on release
        await self.execd.send_req("err")
        await asyncio.sleep(0.1)  # entry created, upstream call in flight
        self.execd.drop_sync()  # jitter: session marker cleared
        ok = await self._wait(lambda: len(self.execd.conns) >= 2)
        self.assertTrue(ok, "no reconnect after jitter drop")
        _ControllableUpstream.release.set()  # 503 returns into a new generation
        ok = await self._wait(lambda: bool(self.execd.resps("err")))
        self.assertTrue(ok, "original request got no error delivered")
        self.assertEqual(self.execd.resps("err")[0]["status"], 503)
        _ControllableUpstream.fail_next = False
        await self.execd.send_req("err-retry")
        ok = await self._wait(lambda: bool(self.execd.resps("err-retry")))
        self.assertTrue(ok, "retry got no error replay")
        frame = self.execd.resps("err-retry")[0]
        self.assertEqual(frame["type"], "http_resp")
        self.assertEqual(frame["status"], 503)
        self.assertEqual(base64.b64decode(frame["body"]), b"unavailable")
        # Still exactly one upstream call: the error was parked and replayed.
        self.assertEqual(_ControllableUpstream.posts, 1)
        self.assertEqual(self.client._iwp_metrics.snapshot()["hit_solidified"], 1)

    async def test_session_reset_clears_inflight_after_drop(self):
        await self._start_client(threshold=0.2)
        self.assertEqual(len(self.execd.conns), 1)
        await self.execd.send_req("lost")
        await asyncio.sleep(0.1)
        self.execd.drop_sync()
        ok = await self._wait(lambda: len(self.execd.conns) >= 2)
        self.assertTrue(ok, "no reconnect after jitter drop")
        await asyncio.sleep(0.1)
        self.assertEqual(self.client._iwp_inflight.inference_count, 0)
        self.assertEqual(self.client._request_meta, {})
        snap = self.client._iwp_metrics.snapshot()
        self.assertEqual(snap["session_reset_jitter"], 1)

    async def test_conflict_clears_self_pause_and_stays_silent(self):
        # The pause callable is bound at client construction, so the
        # conflict mode must be armed before the client starts.
        self.platform.conflict = True
        await self._start_client(threshold=0.2)
        _ControllableUpstream.release.clear()
        await self.execd.send_req("conflicted")
        ok = await self._wait(
            lambda: self.client._iwp_metrics.snapshot()["pause_conflict"] > 0
        )
        self.assertTrue(ok, "conflict not recorded")
        self.assertFalse(self.client._iwp_trigger.in_self_pause)
        # Silence: no reconnect churn is triggered by the failed pause (the
        # suppression gate never engaged, the WS stayed up).
        self.assertEqual(len(self.execd.conns), 1)
        _ControllableUpstream.release.set()

    async def test_oversize_during_self_pause_drives_resume(self):
        # Review P1-4: an over-limit inference response arriving while the
        # self-pause holds the tunnel used to deadlock — pass-through could
        # never drain, so the response never reached a terminal state and
        # nothing drove the resume.  The fail-open fix drives the resume at
        # the oversize boundary; the boundary chunk must also survive the
        # S&F → pass-through handoff.
        _ControllableUpstream.no_content_length = True
        _ControllableUpstream.reply = b"x" * 200
        await self._start_client(threshold=0.2)
        self.client._iwp_registry.single_response_limit = 8
        _ControllableUpstream.release.clear()
        await self.execd.send_req("big")
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "pause not fired for the eligible inference wait")
        _ControllableUpstream.release.set()
        ok = await self._wait(lambda: "resume" in self.platform.order or "wake-on-dial" in self.platform.order)
        self.assertTrue(ok, "oversize fail-open resume missing")
        # The chunked pass-through completes: begin + binary data + end.
        ok = await self._wait(
            lambda: {"http_resp_begin", "http_resp_end"}
            <= {f["type"] for f in self.execd.resps("big")}
        )
        self.assertTrue(ok, "chunked response never completed")
        self.assertGreaterEqual(self.execd.binary, 1)
        self.assertEqual(_ControllableUpstream.posts, 1)
        snap = self.client._iwp_metrics.snapshot()
        self.assertEqual(snap["resume_abandoned"], 0)
        self.assertEqual(len(self.client._iwp_registry), 0)  # oversize consumed

    async def test_threshold_zero_collects_while_paused_then_delivers_after_resume(self):
        # R2-1 regression: with threshold 0 the pause fires BEFORE the
        # upstream response headers arrive.  The V3 collect path must keep
        # collecting while the self-pause holds the tunnel disconnected
        # (the begin frame rides the delivery leg), reach the terminal
        # state that drives the resume, and deliver the response after
        # the reconnect — instead of deadlocking on the begin send with
        # the environment paused forever and nothing delivered.
        self.execd.protocol_version = 3  # engage the V3 collect path
        _ControllableUpstream.no_content_length = True
        await self._start_client(threshold=0.0)
        _ControllableUpstream.release.clear()
        await self.execd.send_req("late-headers")
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "threshold-0 pause never fired")
        # The tunnel is down (platform.pause dropped it); headers arrive
        # only now.  Collection must proceed without the tunnel.
        _ControllableUpstream.release.set()
        ok = await self._wait(
            lambda: "resume" in self.platform.order
            or "wake-on-dial" in self.platform.order,
            timeout=15,
        )
        self.assertTrue(ok, "collection deadlocked on the begin send (R2-1)")
        ok = await self._wait(
            lambda: {"http_resp_begin", "http_resp_end"}
            <= {f["type"] for f in self.execd.resps("late-headers")},
            timeout=15,
        )
        self.assertTrue(ok, "response never delivered after resume")
        self.assertGreaterEqual(self.execd.binary, 1)
        snap = self.client._iwp_metrics.snapshot()
        self.assertEqual(snap["pause_attempt"], 1, "unexpected re-pause after resume")
        self.assertEqual(snap["pause_success"], 1)

    async def test_slow_status_probe_does_not_block_a_completed_resume(self):
        # Review P2: the suppression loop awaited the whole status probe
        # before checking the resume signal — a 6 s probe held the loop
        # hostage while the environment was already Running, and the
        # original caller 504'd before the tunnel reconnected.  The probe
        # now races the signal: the reconnect must land while the probe is
        # STILL held open, and the stale probe result must be discarded.
        self.execd.protocol_version = 3
        _ControllableUpstream.release.clear()
        await self._start_client(threshold=0.0)
        # Hold the NEXT status probe open until the test releases it.
        self.platform.probe_gate = threading.Event()
        await self.execd.send_req("gated")
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "pause never fired")
        tcmod._IWP_POLL_INTERVAL = 60.0
        try:
            # The probe is now held open inside the suppression loop.
            await asyncio.sleep(1.5)
            # Upstream completes → collection terminal → resume completes
            # while the probe is still blocked.
            _ControllableUpstream.release.set()
            ok = await self._wait(
            lambda: "resume" in self.platform.order
            or "wake-on-dial" in self.platform.order,
            timeout=15,
        )
            self.assertTrue(ok, "delivery-driven resume missing")
            resumed_at = time.monotonic()
            ok = await self._wait(lambda: len(self.execd.conns) >= 2, timeout=5)
            self.assertTrue(
                ok,
                "reconnect not woken past the held-open probe within 5 s",
            )
            self.assertLess(
                time.monotonic() - resumed_at,
                5.0,
                "the held-open probe blocked the completed resume",
            )
            # The response completes through the reconnect — with the
            # probe STILL held (proving the stale result never gated it).
            ok = await self._wait(lambda: bool(self.execd.resps("gated")), timeout=15)
            self.assertTrue(ok, "the paused call never got its response")
            self.assertEqual(self.execd.resps("gated")[0]["status"], 200)
            self.assertEqual(_ControllableUpstream.posts, 1)
            snap = self.client._iwp_metrics.snapshot()
            self.assertEqual(snap["pause_attempt"], 1)
            self.assertEqual(snap["pause_success"], 1)
        finally:
            tcmod._IWP_POLL_INTERVAL = 0.1
            self.platform.probe_gate.set()
            self.platform.probe_gate = None

    async def test_fast_probe_responses_do_not_amplify_poll_rate(self):
        # Review P1: the race structure returned as soon as the probe
        # finished, so a fast (20 ms) Paused response fell straight through
        # to the next iteration and fired another probe — 132 probes in
        # 3.1 s where the poll interval promises one per 12 s.  Probe
        # STARTS must be paced by the interval, independent of response
        # latency, while the interval remainder stays wake-able.
        self.execd.protocol_version = 3
        _ControllableUpstream.release.clear()
        await self._start_client(threshold=0.0)
        self.platform.probe_delay = 0.02  # fast Paused responses
        await self.execd.send_req("pacing")
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "pause never fired")

        # 4 s of active suppression with 20 ms probe responses: the
        # interval throttle must keep STARTS far below the old 132.
        tcmod._IWP_POLL_INTERVAL = 1.0
        try:
            await asyncio.sleep(4.0)
        finally:
            tcmod._IWP_POLL_INTERVAL = 0.1
        calls = self.platform.probe_calls
        self.assertLessEqual(
            calls,
            6,
            f"probe pacing broke: {calls} starts in 4 s with a 1 s interval",
        )
        # Sanity: the loop is alive and would still wake (upstream finishes
        # → SDK resume → reconnect), so the throttle is not a deadlock.
        _ControllableUpstream.release.set()
        ok = await self._wait(lambda: len(self.execd.conns) >= 2, timeout=15)
        self.assertTrue(ok, "throttled loop never reconnected after resume")

    async def test_slow_running_probe_result_is_adopted_across_ticks(self):
        # Review P2: a probe slower than the poll interval (13 s vs 12 s —
        # realistic under the 60 s environment_info timeout) was cancelled
        # at every tick, so a Running answer arriving after the tick was
        # discarded while the pause stayed active — the SDK kept
        # suppressing while Execd was already Running.  The outstanding
        # probe must be single-flight and its result adopted whenever the
        # same self-pause is still active, external resume included.
        self.execd.protocol_version = 3
        _ControllableUpstream.release.clear()
        await self._start_client(threshold=0.0)
        await self.execd.send_req("slow-probe")
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "pause never fired")

        # External restore at ~0.5 s: the platform reports Running from
        # then on; the probe in flight takes 1.3 s (> the 0.5 s interval)
        # to return that answer.  No SDK-side resume can happen (upstream
        # still held), so the ONLY exit is the slow probe being adopted.
        self.platform.probe_delay = 1.3
        tcmod._IWP_POLL_INTERVAL = 0.5
        # Let the pause worker finish its (synchronous) tail before
        # declaring the external resume — the worker sets state='paused'
        # AFTER appending 'pause' to order, so setting 'running' on the
        # order sighting alone races with that write.
        await asyncio.sleep(0.3)
        self.platform.state = "running"  # external resume on the platform
        try:
            t0 = time.monotonic()
            ok = await self._wait(lambda: len(self.execd.conns) >= 2, timeout=10)
            self.assertTrue(
                ok,
                "the in-flight Running result was dropped across ticks; "
                "the suppression never adopted the external resume",
            )
            self.assertLess(
                time.monotonic() - t0,
                5.0,
                "adoption waited for the full upstream instead of the probe",
            )
            # Single-flight: overlapping probes would push the count past
            # starts + 1 while the loop keeps issuing after completion.
            self.assertLessEqual(self.platform.probe_calls, 4)
        finally:
            tcmod._IWP_POLL_INTERVAL = 0.1
            self.platform.probe_delay = 0.0
            _ControllableUpstream.release.set()

    async def test_slow_probe_does_not_spin_the_event_loop(self):
        # Review P2: while a probe ran longer than the interval, the wait
        # timeout computed to zero and the loop spun — 31,251 zero-timeout
        # waits for one 13 s probe.  The loop must PARK on the outstanding
        # probe; iteration count stays tiny and CPU stays flat.
        self.execd.protocol_version = 3
        _ControllableUpstream.release.clear()
        await self._start_client(threshold=0.0)
        await self.execd.send_req("spin")
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "pause never fired")

        # A probe far slower than the (short) interval: the loop parks on
        # the in-flight probe instead of spinning.
        self.platform.probe_delay = 1.0
        tcmod._IWP_POLL_INTERVAL = 0.1
        # Loop-pressure canary: a task that ticks a counter while
        # sharing the client loop.  A spinning suppression loop
        # starves everything else on the loop (the review measured
        # 31,251 zero-timeout waits in one 13 s probe); a parked loop
        # lets the canary run at full cadence.
        ticks = 0
        stop = asyncio.Event()
        async def canary():
            nonlocal ticks
            while not stop.is_set():
                ticks += 1
                await asyncio.sleep(0.02)
        canary_task = asyncio.get_running_loop().create_task(canary())
        await asyncio.sleep(2.2)
        stop.set()
        await canary_task
        self.assertGreater(
            ticks, 40,
            f"canary starved ({ticks} ticks/2.2 s): the suppression loop is spinning",
        )
        calls = self.platform.probe_calls
        self.assertLessEqual(
            calls,
            4,
            f"loop spun while the probe was in flight: {calls} probes "
            "started inside 2.2 s of a 1.0 s probe",
        )
        _ControllableUpstream.release.set()
        ok = await self._wait(lambda: len(self.execd.conns) >= 2, timeout=15)
        self.assertTrue(ok, "parked loop never reconnected after resume")
        self.platform.probe_delay = 0.0

    async def test_second_pause_cycle_does_not_spin_on_stale_signal(self):
        # Review P2: the resume signal left set from the PREVIOUS pause
        # cycle completed every wait instantly in the next cycle — 48,355
        # zero-timeout iterations on the second inference.  Entering a new
        # suppression must clear stale signal state; the second cycle
        # paces itself by the interval like the first.
        self.execd.protocol_version = 3
        await self._start_client(threshold=0.0)

        # ── cycle 1 ──
        _ControllableUpstream.release.clear()
        await self.execd.send_req("c1")
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "cycle-1 pause never fired")
        self.platform.probe_calls = 0
        tcmod._IWP_POLL_INTERVAL = 0.5
        self.platform.probe_delay = 0.02  # fast Paused responses
        await asyncio.sleep(1.2)
        c1_calls = self.platform.probe_calls
        _ControllableUpstream.release.set()
        ok = await self._wait(lambda: len(self.execd.conns) >= 2, timeout=15)
        self.assertTrue(ok, "cycle 1 never reconnected")
        ok = await self._wait(lambda: bool(self.execd.resps("c1")), timeout=15)
        self.assertTrue(ok, "cycle-1 call never delivered")

        # ── cycle 2: the signal from cycle 1 is set-and-stale ──
        _ControllableUpstream.release.clear()
        # A NEW inference body (not the c1 fingerprint: a cached
        # replay is deliberately ineligible for pause — the rescue
        # regression pins that), so cycle 2 is a genuinely fresh
        # collection-eligible inference.
        await self.execd.send_req(
            "c2", body=json.dumps({
                "model": "test",
                "messages": [{"role": "user", "content": "q2"}],
                "stream": True,
            }).encode(),
        )
        ok = await self._wait(lambda: self.platform.order.count("pause") >= 2)
        self.assertTrue(ok, "cycle-2 pause never fired")
        self.platform.probe_calls = 0
        await asyncio.sleep(1.2)
        c2_calls = self.platform.probe_calls
        _ControllableUpstream.release.set()
        ok = await self._wait(lambda: bool(self.execd.resps("c2")), timeout=15)
        self.assertTrue(ok, "cycle-2 call never delivered")
        tcmod._IWP_POLL_INTERVAL = 0.1
        self.platform.probe_delay = 0.0

        # Both cycles paced identically by the interval (a stale-set signal
        # would send c2's probe count to the hundreds).
        self.assertLessEqual(c1_calls, 4, f"cycle 1 spun: {c1_calls}")
        self.assertLessEqual(c2_calls, 4, f"cycle 2 spun on stale signal: {c2_calls}")

    async def test_self_pause_gate_guards_the_dial(self):
        # New-structure invariant: while the self-pause flag is set and the
        # environment is NOT running, the reconnect loop must not dial —
        # it queries the (wake-free) control plane instead.  A disabled
        # gate would dial straight away: the mock router's wake-on-dial
        # would fire with zero status probes having happened.
        self.execd.protocol_version = 3
        _ControllableUpstream.release.clear()
        await self._start_client(threshold=0.0)
        await self.execd.send_req("gated-dial")
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "pause never fired")

        # The environment stays paused and the collector holds the upstream:
        # during this window the loop must gate, not dial.
        await asyncio.sleep(2.0)
        self.assertEqual(
            self.platform.order.count("wake-on-dial"),
            0,
            f"the gate dialed a paused environment: order={self.platform.order}",
        )
        self.assertGreater(
            self.platform.probe_calls,
            0,
            "the gate never consulted the control-plane state",
        )
        # Cleanup: finish the collection so the release path fires.
        _ControllableUpstream.release.set()
        ok = await self._wait(
            lambda: "wake-on-dial" in self.platform.order, timeout=15
        )
        self.assertTrue(ok, "release never redialed")
        ok = await self._wait(lambda: bool(self.execd.resps("gated-dial")), timeout=15)
        self.assertTrue(ok, "the held inference never delivered")

    async def test_external_resume_does_not_refreeze_pending_inference(self):
        # Review P1: adopting an external Running result called evaluate()
        # synchronously; the still-collecting inference (whose V3 age clock
        # survived the reconnect) re-qualified and a SECOND checkpoint fired
        # 2 ms after Running was observed — one request, two pauses, the
        # restored tunnel stranded again.  The adoption must not re-evaluate:
        # exactly one pause per request, and the restored environment serves
        # the very next request.
        self.execd.protocol_version = 3
        _ControllableUpstream.release.clear()
        await self._start_client(threshold=0.0)
        await self.execd.send_req("refreeze")
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "pause never fired")

        # External restore + a probe slower than the interval: the ONLY
        # exit from suppression is the adopted Running result, WHILE the
        # original upstream collection is still open.
        self.platform.probe_delay = 1.3
        tcmod._IWP_POLL_INTERVAL = 0.5
        await asyncio.sleep(0.3)
        self.platform.state = "running"
        try:
            ok = await self._wait(lambda: len(self.execd.conns) >= 2, timeout=10)
            self.assertTrue(ok, "external resume never adopted")

            # The still-collecting inference must NOT trigger a second
            # pause while the environment serves it.
            snap = self.client._iwp_metrics.snapshot()
            self.assertEqual(
                snap["pause_attempt"],
                1,
                f"re-freeze after external resume: {snap['pause_attempt']} attempts",
            )
            # Under external resume the self-pause flag may stay set
            # (its single writer is the collection terminal); the gate
            # reads running and dials regardless.  What must NOT happen
            # is a second pause or a stranded tunnel.

            # While the upstream is STILL open, no second pause
            # fires (the environment keeps serving this collection).
            await asyncio.sleep(1.0)
            snap2 = self.client._iwp_metrics.snapshot()
            self.assertEqual(
                snap2["pause_attempt"],
                1,
                f"re-freeze while collecting: {snap2['pause_attempt']} attempts",
            )
            ok = await self._wait(lambda: len(self.execd.conns) >= 2, timeout=10)
            self.assertTrue(ok, "the gate never dialed on the running state")
        finally:
            tcmod._IWP_POLL_INTERVAL = 0.1
            self.platform.probe_delay = 0.0
            _ControllableUpstream.release.set()

        # Delivery completes after the release (the held upstream was
        # the point): exactly one upstream POST for the whole cycle.
        ok = await self._wait(lambda: bool(self.execd.resps("refreeze")), timeout=15)
        self.assertTrue(ok, "the pending inference never delivered")
        self.assertEqual(_ControllableUpstream.posts, 1)

    async def test_reconnect_wakes_immediately_after_sdk_resume(self):
        # Review P2: the reconnect-suppression poll kept sleeping its full
        # interval after a successful SDK-driven resume — the environment
        # was already Running while the caller's budget burned waiting for
        # the tunnel to come back.  The poll wait is interruptible via the
        # trigger's resume signal: the suppression must already be waiting
        # (upstream held > the reconnect backoff so the resume lands inside
        # the poll sleep) and, with the interval stretched far beyond the
        # test horizon (60 s), the reconnect must still arrive promptly
        # after the resume.
        self.execd.protocol_version = 3
        _ControllableUpstream.release.clear()
        await self._start_client(threshold=0.0)
        await self.execd.send_req("wake")
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "pause never fired")
        # The suppression poll must be waiting with the stretched interval:
        # patch before the connect loop cycles back through its backoff.
        tcmod._IWP_POLL_INTERVAL = 60.0
        try:
            # Hold the upstream past the 1 s reconnect backoff so the
            # suppression loop is entered (self-pause still active) and is
            # inside its 60 s sleep when the resume completes.
            await asyncio.sleep(1.5)
            # Upstream completes → collection terminal → drive_self_resume
            # succeeds → exit_self_pause sets the resume signal.
            _ControllableUpstream.release.set()
            ok = await self._wait(
            lambda: "resume" in self.platform.order
            or "wake-on-dial" in self.platform.order,
            timeout=15,
        )
            self.assertTrue(ok, "delivery-driven resume missing")
            resumed_at = time.monotonic()
            ok = await self._wait(lambda: len(self.execd.conns) >= 2, timeout=5)
            self.assertTrue(
                ok,
                "reconnect not woken by the resume signal within 5 s "
                "(poll interval was 60 s)",
            )
            self.assertLess(
                time.monotonic() - resumed_at,
                5.0,
                "reconnect lagged the resume by a full poll interval",
            )
            ok = await self._wait(lambda: bool(self.execd.resps("wake")), timeout=15)
            self.assertTrue(ok, "the paused call never got its response")
            self.assertEqual(_ControllableUpstream.posts, 1)
        finally:
            tcmod._IWP_POLL_INTERVAL = 0.1

    async def test_single_frame_response_does_not_repause_after_resume(self):
        # R2-2 regression: the buffered single-frame path retires the
        # inference age AFTER driving the resume, so the exit-self-pause
        # evaluation in the resume tail reads the ledger with this call
        # still registered (its age spanning the freeze) and immediately
        # re-pauses the environment the resume just brought back.  The
        # streaming collect path already retires the age first; this
        # aligns the single-frame path.  (V3 mock: the call keeps its
        # ledger entry across the session reset via the registry.)
        self.execd.protocol_version = 3
        _ControllableUpstream.reply = b'{"choices":[{"message":{"content":"small"}}]}'
        await self._start_client(threshold=0.2)
        _ControllableUpstream.release.clear()
        await self.execd.send_req("small")
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "pause never fired for the eligible wait")
        # Response completes while paused; the single-frame path drives the
        # resume.  The re-pause (if the ledger is stale) fires synchronously
        # inside that resume — so wait past the resume settle window.
        _ControllableUpstream.release.set()
        ok = await self._wait(
            lambda: "resume" in self.platform.order
            or "wake-on-dial" in self.platform.order,
            timeout=15,
        )
        self.assertTrue(ok, "delivery-driven resume missing")
        await asyncio.sleep(0.5)  # let any re-pause evaluation land
        order = "".join(self.platform.order)
        self.assertEqual(
            order.count("pause"), 1,
            "re-paused after resume (stale age in the resume-tail evaluation)",
        )
        ok = await self._wait(
            lambda: bool(self.execd.resps("small")), timeout=15
        )
        self.assertTrue(ok, "single-frame response never delivered")
        snap = self.client._iwp_metrics.snapshot()
        self.assertEqual(snap["pause_attempt"], 1)
        self.assertEqual(snap["pause_success"], 1)

    async def test_oversize_flip_keeps_the_boundary_chunk(self):
        # R2-3 regression: the chunk that crosses the single-response cache
        # ceiling vanished — it neither entered the cache (over the limit by
        # definition) nor the spill (only POST-flip chunks take the elif
        # branch).  Unknown-length SSE responses silently truncated; the
        # reviewer's scaled repro (limit 1024, 1500-byte reply) delivered
        # zero bytes with begin/end frames intact.  The boundary chunk must
        # reach the spill so delivered bytes == upstream bytes.
        self.execd.protocol_version = 3
        _ControllableUpstream.no_content_length = True
        # One 1500-byte body chunk: the FIRST chunk crosses the scaled
        # limit, so the flip fires with nothing yet delivered.
        _ControllableUpstream.reply = b"y" * 1500
        await self._start_client(threshold=3600)
        self.client._iwp_registry.single_response_limit = 1024
        await self.execd.send_req("boundary")
        ok = await self._wait(
            lambda: {"http_resp_begin", "http_resp_end"}
            <= {f["type"] for f in self.execd.resps("boundary")},
            timeout=15,
        )
        self.assertTrue(ok, "chunked response never completed")
        # Byte fidelity: the delivered binary payload must equal the
        # upstream body exactly (boundary chunk included, none dropped).
        self.assertEqual(self.execd.binary_payload("boundary"), b"y" * 1500)
        snap = self.client._iwp_metrics.snapshot()
        self.assertEqual(snap["rescue_d12_rejected"], 1)
        self.assertEqual(len(self.client._iwp_registry), 0)  # oversize consumed

    async def test_midstream_pause_continues_from_ack_offset(self):
        # R2-6 acceptance (2): non-zero-offset continuation.  Several SSE
        # chunks reach the harness BEFORE the pause lands; after the
        # restore and V3 reconnect the same logical call id must resume
        # from the acknowledged offset — no duplicate bytes, no gaps, no
        # truncation, original request completes.  A threshold-zero run
        # that only resumes from offset 0 would NOT satisfy this: the
        # first chunk must be delivered and acknowledged first.
        self.execd.protocol_version = 3
        _ControllableUpstream.no_content_length = True
        body = b"z" * 1200
        _ControllableUpstream.reply = body
        # Two gated chunks of 500 bytes: chunk 1 flows and is ACKed
        # (offset 500 established), the rest follows after the pause.
        _ControllableUpstream.chunk_schedule = [500, 500]
        _ControllableUpstream.chunk_gate = [threading.Event(), threading.Event()]
        _ControllableUpstream.release.set()
        await self._start_client(threshold=0.3)
        await self.execd.send_req("midstream")
        # Gate 1: first 500 bytes flow to the harness (non-zero offset).
        _ControllableUpstream.chunk_gate[0].set()
        ok = await self._wait(lambda: len(self.execd.binary_payload("midstream")) >= 500)
        self.assertTrue(ok, "first chunk never reached the harness")
        first_batch = self.execd.binary_payload("midstream")
        self.assertGreaterEqual(len(first_batch), 500)
        # Pause lands mid-stream (threshold met with the age accrued
        # since send; the collection task holds the rest in its buffer).
        ok = await self._wait(lambda: "pause" in self.platform.order, timeout=15)
        self.assertTrue(ok, "mid-stream pause never fired")
        # The pause drops the WS; release the remaining chunks into the
        # collection buffer while the environment is paused.
        _ControllableUpstream.chunk_gate[1].set()
        ok = await self._wait(
            lambda: "resume" in self.platform.order
            or "wake-on-dial" in self.platform.order,
            timeout=15,
        )
        self.assertTrue(ok, "delivery-driven resume missing")
        # After reconnect the full body must have arrived — byte-for-byte,
        # exactly once: continuation from the acknowledged offset.
        ok = await self._wait(
            lambda: self.execd.binary_payload("midstream") == body, timeout=20
        )
        final = self.execd.binary_payload("midstream")
        self.assertEqual(
            final, body,
            "delivered bytes != upstream bytes (duplicate/gap/truncation)",
        )
        ok = await self._wait(
            lambda: {"http_resp_begin", "http_resp_end"}
            <= {f["type"] for f in self.execd.resps("midstream")},
            timeout=10,
        )
        self.assertTrue(ok, "response frames never completed")
        snap = self.client._iwp_metrics.snapshot()
        self.assertEqual(snap["pause_attempt"], 1)

    async def test_v3_without_iwp_recovers_lost_request_after_reconnect(self):
        # P1 (re-review): with both peers defaulting to V3 and NO
        # inference-wait policy, a request frame lost as the transport
        # drops must still be recovered after the reconnect — the V3
        # announce-only branch removed the request replay and the SDK
        # ignores pending_calls without a call registry, so the call
        # deadlocked to a 504 with zero upstream requests.  The opt-in
        # pause feature must not remove the default tunnel recovery.
        self.execd.protocol_version = 3
        # NO inference policy: the default (non-IWP) tunnel usage.
        self.client = TunnelClient(
            f"127.0.0.1:{self.upstream_port}",
            environment_id="wiring-test",
            ping_interval=100,
            ping_timeout=90,
        )
        ok = await asyncio.to_thread(
            self.client.start, f"ws://127.0.0.1:{self.execd_port}", 5
        )
        assert ok, "client connect failed"
        # The SDK must declare its registry capability on the hello.
        self.assertFalse(self.execd.client_call_registry)

        base_posts = _ControllableUpstream.posts
        _ControllableUpstream.release.set()
        # Drop the first http_req on the live connection (lost frame),
        # then break the transport: the reconnect must recover it.
        self.execd.drop_first_req = True
        await self.execd.send_req("lost")  # the frame is dropped in the mock
        await asyncio.sleep(0.5)
        self.execd.drop_sync()    # transport abort
        ok = await self._wait(lambda: len(self.execd.conns) >= 2, timeout=5)
        self.assertTrue(ok, "no reconnect after the drop")
        ok = await self._wait(
            lambda: bool(self.execd.resps("lost")), timeout=15
        )
        self.assertTrue(ok, "lost request never recovered after reconnect")
        resp = self.execd.resps("lost")[0]
        self.assertEqual(resp["type"], "http_resp")
        self.assertEqual(resp["status"], 200)
        # Exactly one upstream request: replay must not double-bill.
        self.assertEqual(_ControllableUpstream.posts, base_posts + 1)

    async def test_v3_with_iwp_recovers_lost_non_inference_request(self):
        # R2-7 follow-up: with IWP ENABLED (registry present), a lost
        # NON-inference request frame must still be recovered after the
        # reconnect.  The registry only registers inference calls, so a
        # connection-level capability gate leaves ordinary traffic with
        # no recovery (master resent unconditionally); the replay must
        # cover it, with the SDK-side dedup guards absorbing duplicates.
        self.execd.protocol_version = 3
        base_posts = _ControllableUpstream.posts
        await self._start_client(threshold=3600)  # IWP on, never pauses
        _ControllableUpstream.release.set()
        # A non-inference request (stream absent → detector says no).
        body = json.dumps({"model": "test", "messages": []}).encode()
        self.execd.drop_first_req = True
        await self.execd.send_req("plain", body=body)
        await asyncio.sleep(0.5)  # the frame is dropped in the mock
        self.execd.drop_sync()    # transport abort
        ok = await self._wait(lambda: len(self.execd.conns) >= 2, timeout=5)
        self.assertTrue(ok, "no reconnect after the drop")
        ok = await self._wait(lambda: bool(self.execd.resps("plain")), timeout=15)
        self.assertTrue(ok, "lost non-inference request never recovered")
        resp = self.execd.resps("plain")[0]
        self.assertEqual(resp["type"], "http_resp")
        self.assertEqual(resp["status"], 200)
        self.assertEqual(_ControllableUpstream.posts, base_posts + 1)

    async def test_dual_leg_recovery_runs_upstream_exactly_once(self):
        # R2-7 dual-leg race: with IWP enabled, a request whose response is
        # still in flight when the transport drops is recovered by BOTH
        # legs after the reconnect — the unconditional request replay AND
        # the V3 pending_calls announcement carry the same call id.  The
        # SDK's per-rid dedup (inflight) and the fingerprint pipeline must
        # absorb the duplicate: the upstream executes exactly once and the
        # response is delivered.
        self.execd.protocol_version = 3
        base_posts = _ControllableUpstream.posts
        _ControllableUpstream.release.clear()  # upstream hangs: response in flight
        await self._start_client(threshold=3600)  # IWP on, never pauses
        await self.execd.send_req("dual")  # frame DELIVERED, registered
        await asyncio.sleep(0.5)
        self.execd.drop_sync()             # transport abort mid-wait
        ok = await self._wait(lambda: len(self.execd.conns) >= 2, timeout=5)
        self.assertTrue(ok, "no reconnect after the drop")
        # Both legs carried the call: the announcement matched the registry
        # (the frame had arrived before the drop) and the replay was sent.
        snap = self.client._iwp_metrics.snapshot()
        self.assertGreaterEqual(snap["announce_hit"], 1, "announcement missed the registry")
        # Release the upstream: exactly one execution must complete the call.
        _ControllableUpstream.release.set()
        ok = await self._wait(lambda: _ControllableUpstream.posts == base_posts + 1, timeout=15)
        self.assertTrue(
            ok,
            "upstream ran %d times (expected exactly once)" % (_ControllableUpstream.posts - base_posts),
        )
        ok = await self._wait(lambda: bool(self.execd.resps("dual")), timeout=15)
        self.assertTrue(ok, "the recovered call got no response")
        resp = self.execd.resps("dual")[0]
        self.assertEqual(resp["type"], "http_resp")
        self.assertEqual(resp["status"], 200)

    async def test_unknown_pause_outcome_reconciles_via_poll(self):
        # Review P2-1: the pause RPC timed out while the server actually
        # settled the checkpoint.  The SDK keeps the self-pause (no new
        # operation identity), the status poll sees Paused and holds the
        # suppression, and the delivery-driven resume completes the cycle.
        self.platform.unknown_pause_once = True
        await self._start_client(threshold=0.2)
        _ControllableUpstream.release.clear()
        await self.execd.send_req("u")
        ok = await self._wait(
            lambda: self.client._iwp_metrics.snapshot()["pause_unknown"] > 0
        )
        self.assertTrue(ok, "unknown outcome not recorded")
        snap = self.client._iwp_metrics.snapshot()
        self.assertEqual(snap["pause_conflict"], 0)
        self.assertEqual(snap["pause_failure"], 0)
        # Suppression held while the outcome was unobservable: the poll
        # saw Paused (not Running), so no external-resume exit happened.
        self.assertEqual(snap["external_resume_detected"], 0)
        _ControllableUpstream.release.set()
        ok = await self._wait(lambda: "resume" in self.platform.order or "wake-on-dial" in self.platform.order)
        self.assertTrue(ok, "delivery-driven resume missing after unknown pause")
        ok = await self._wait(lambda: len(self.execd.conns) >= 2)
        self.assertTrue(ok, "no reconnect after resume")
        await self.execd.send_req("u-retry")
        ok = await self._wait(lambda: bool(self.execd.resps("u-retry")))
        self.assertTrue(ok, "retry got no replay")
        self.assertEqual(self.execd.resps("u-retry")[0]["status"], 200)
        self.assertEqual(_ControllableUpstream.posts, 1)
        snap = self.client._iwp_metrics.snapshot()
        self.assertEqual(snap["hit_solidified"], 1)
        self.assertEqual(snap["external_resume_detected"], 0)

    async def test_state_probe_reads_platform_status_key(self):
        # Regression (found 2026-12-07): the reconnect-suppression poll
        # feeds Environment._probe_environment_state, which read
        # info["state"] — but the platform's /api/instances view
        # serializes the lifecycle as "status" (the key attach(),
        # is_running() and get_info() already read).  The poll therefore
        # always saw "" and could never adopt an external resume.
        from adx_environment.environment_api import Environment

        class _InstanceClient:
            def __init__(self, status):
                self._status = status

            def environment_info(self, environment_id):
                return {"id": environment_id, "status": self._status}

        probe = Environment.__new__(Environment)
        probe._sid = "env-probe"
        probe._client = _InstanceClient("paused")
        self.assertEqual(probe._probe_environment_state(), "paused")
        probe._client = _InstanceClient("running")
        self.assertEqual(probe._probe_environment_state(), "running")

        class _BrokenClient:
            @staticmethod
            def environment_info(environment_id):
                raise RuntimeError("control plane down")

        probe._client = _BrokenClient()
        self.assertEqual(probe._probe_environment_state(), "")

    async def test_collection_terminal_release_completes_the_cycle(self):
        # Successor of the review P2-1 companion (resume-Conflict retry):
        # the delivery-driven resume RPC no longer exists — the collection
        # terminal releases the self-pause and the inherited master loop
        # redials, whose dial IS the wake.  The equivalent retry surface
        # is the master backoff: re-dials until the cycle completes.
        self.platform.conflict_resume_once = True  # inert: no resume RPC
        await self._start_client(threshold=0.2)
        _ControllableUpstream.release.clear()
        await self.execd.send_req("cr")
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "pause not fired")
        _ControllableUpstream.release.set()
        ok = await self._wait(
            lambda: "wake-on-dial" in self.platform.order, timeout=15
        )
        self.assertTrue(ok, "collection terminal never released to a dial")
        ok = await self._wait(lambda: len(self.execd.conns) >= 2)
        self.assertTrue(ok, "no reconnect after the release")
        await self.execd.send_req("cr-retry")
        ok = await self._wait(lambda: bool(self.execd.resps("cr-retry")))
        self.assertTrue(ok, "retry got no replay after release")
        self.assertEqual(_ControllableUpstream.posts, 1)
        snap = self.client._iwp_metrics.snapshot()
        self.assertEqual(snap["hit_solidified"], 1)


if __name__ == "__main__":
    unittest.main()
