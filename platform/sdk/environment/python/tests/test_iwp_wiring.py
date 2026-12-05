"""Component wiring tests for the inference-wait pause feature (design §9).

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

    # http.server dispatches by uppercased method name; the do_<METHOD>
    # spelling is fixed by the stdlib handler contract.
    def do_GET(self):  # pylint: disable=invalid-name
        self.send_response(200)
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"ok")

    def do_POST(self):  # pylint: disable=invalid-name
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


class _MockExecd:
    """Minimal Execd tunnel server: V2 hello, window credits, UUID rids."""

    def __init__(self) -> None:
        self.ws = None
        self.conns = []
        self.received = []
        self.binary = 0
        self.rid_map = {}
        self.handler_errors: list = []
        self.loop: Optional[asyncio.AbstractEventLoop] = None

    async def handler(self, ws):
        self.ws = ws
        self.conns.append(ws)
        await ws.send(
            json.dumps(
                {
                    "type": "hello",
                    "protocol_version": 2,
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
                    continue
                ftype = frame.get("type")
                if ftype == "ping":
                    await ws.send(json.dumps({"type": "pong", "id": frame["id"]}))
                elif ftype == "hello":
                    continue
                else:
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
        # v2 scope: the detector only marks SSE (stream=true) requests as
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
        # upstream call, nothing parked, no pause (D6 registration scope).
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
        ok = await self._wait(lambda: "resume" in self.platform.order)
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

    async def test_fingerprint_hit_short_circuits_detector(self):
        # §5.2(e) pipeline order: the fingerprint lookup runs BEFORE the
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
        # coalesced onto the existing in_progress entry (design D7): the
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

    async def test_upstream_error_parked_and_replayed_as_error(self):
        # D8: an upstream error is a terminal state — it is solidified and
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
        ok = await self._wait(lambda: "resume" in self.platform.order)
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
        ok = await self._wait(lambda: "resume" in self.platform.order)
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

    async def test_resume_conflict_retries_instead_of_deadlocking(self):
        # Review P2-1 companion: the first delivery-driven resume can hit
        # Conflict while a late-settling pause is still in Pausing; a
        # single failed attempt used to deadlock the delivery permanently.
        # The retry loop must re-attempt and complete the cycle.
        self.platform.conflict_resume_once = True
        await self._start_client(threshold=0.2)
        _ControllableUpstream.release.clear()
        await self.execd.send_req("cr")
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "pause not fired")
        _ControllableUpstream.release.set()
        ok = await self._wait(lambda: self.platform.order.count("resume") >= 2)
        self.assertTrue(ok, "resume was not retried after the Conflict")
        ok = await self._wait(lambda: len(self.execd.conns) >= 2)
        self.assertTrue(ok, "no reconnect after the retried resume")
        await self.execd.send_req("cr-retry")
        ok = await self._wait(lambda: bool(self.execd.resps("cr-retry")))
        self.assertTrue(ok, "retry got no replay after resume retry")
        self.assertEqual(_ControllableUpstream.posts, 1)
        snap = self.client._iwp_metrics.snapshot()
        self.assertEqual(snap["hit_solidified"], 1)
        self.assertEqual(snap["resume_abandoned"], 0)


if __name__ == "__main__":
    unittest.main()
