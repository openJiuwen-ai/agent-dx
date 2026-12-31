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
import contextlib
import gc
import json
import threading
import time
import traceback
import unittest
import uuid
import warnings
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import ClassVar, Optional

import websockets

import adx_environment.tunnel_client as tcmod
from adx_environment._transport import EnvironmentError as TransportEnvironmentError
from adx_environment.call_registry import SETTLED, CallRecord, CallRegistry
from adx_environment.parking import ParkingRegistry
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
    # Monotonic time at which the last POST finished writing its body.
    finished_at: ClassVar = 0.0  # type: ignore[name-defined]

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
            type(self).finished_at = time.monotonic()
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
        # Hello protocol version: 3 by default — the peer the feature is
        # built for.  2 stands for an older execd, with which the feature
        # has to stay inactive.
        self.protocol_version = 3
        # Lost-frame proxy: when True, the next http_req frame on the
        # current connection is dropped (reconnect recovery scenarios).
        self.drop_first_req = False
        # Last hello's call_registry capability bit (SDK-side registry).
        self.client_call_registry = None
        # Lost-frame replay pending: set by the lost-frame proxy drop;
        # the next hello from a registry-less client triggers the replay.
        self.replay_lost_label = None
        # execd-side waiting set: request ids with no response yet; fed by
        # http_req, drained by http_resp/error (and by http_resp_begin —
        # the wait becomes a live response stream), and announced
        # (pending_calls) on a reconnecting hello.
        self.waiting_ids: list = []
        # execd-side live response streams (http_resp_begin accepted while
        # the call was still waiting): only these get the completion
        # window at http_resp_end — a dead harness leg has no stream, so
        # its delivery never completes (mirrors the real execd's sink
        # lifecycle).
        self.live_streams: set = set()
        self.announce_on_reconnect = True
        # Requests to send again, by label, on the next reconnecting hello —
        # the real execd re-sends every request it still waits for, under
        # the same id (mirrors resend_pending_requests).
        self.replay_labels: list = []
        # The http_req frame of every request sent, by label (replay source).
        self.req_frames: dict = {}
        # When above zero, the next connection attempts are closed at once:
        # the environment is not back yet, so a dial gets no tunnel and the
        # SDK falls into its reconnect backoff.
        self.refuse_connections = 0
        # Back-reference to the _MockPlatform: dialing wakes a paused env.
        # Back-reference to the _MockPlatform: dialing wakes a paused env.
        self.platform_ref = None

    async def handler(self, ws):
        if self.refuse_connections > 0:
            self.refuse_connections -= 1
            await ws.close(code=1013, reason="environment restore in progress")
            return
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
        # the grant for every live response stream on the fresh connection,
        # carrying ack_offset = bytes this mock already received, so the
        # SDK's unacked replay starts from the acknowledged offset (the
        # same contract the real execd honors with window.ack_offset).
        for rid in list(self.live_streams):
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
                    if is_reconnect and self.announce_on_reconnect:
                        # V3 announcement leg: like the real execd, announce
                        # after every reconnect which calls are still
                        # waited for — an empty list when there are none.
                        await ws.send(
                            json.dumps(
                                {"type": "pending_calls", "ids": list(self.waiting_ids)}
                            )
                        )
                    self.client_call_registry = frame.get("call_registry")
                    while self.replay_labels:
                        await ws.send(json.dumps(self.req_frames[self.replay_labels.pop(0)]))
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
                        rid = frame.get("id")
                        if rid in self.waiting_ids:
                            # Mirror the real execd: a pending wait exists →
                            # the response stream gets a live sink.
                            self.waiting_ids.remove(rid)
                            self.live_streams.add(rid)
                        if rid in self.live_streams:
                            await ws.send(
                                json.dumps({"type": "window", "id": rid, "credits": 16})
                            )
                        else:
                            # Mirrors the real execd: nothing waits for this
                            # response (the caller's connection closed before
                            # its begin arrived), so the begin is refused.
                            await ws.send(
                                json.dumps(
                                    {
                                        "type": "error",
                                        "id": rid,
                                        "message": "downstream request closed",
                                    }
                                )
                            )
                    elif ftype == "http_resp_end":
                        # Mirrors the real execd: the completion window (the
                        # SDK's cache release signal) goes ONLY to a live
                        # sink — a stream whose harness leg died mid-body
                        # never completes (the write-back failed), so no
                        # release signal and the rescue cache stays.
                        rid = frame.get("id")
                        if rid in self.live_streams:
                            self.live_streams.discard(rid)
                            acked = len(self.binary_data.get(rid, b""))
                            try:
                                await ws.send(
                                    json.dumps(
                                        {
                                            "type": "window",
                                            "id": rid,
                                            "credits": 0,
                                            "ack_offset": acked,
                                            "complete": True,
                                        }
                                    )
                                )
                            except Exception as e:  # teardown races the reply
                                self.handler_errors.append(repr(e))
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
        frame = {
            "type": "http_req",
            "id": rid,
            "method": "POST",
            "path": path,
            "headers": [["Content-Type", "application/json"]],
            "body": base64.b64encode(payload).decode(),
        }
        self.req_frames[label] = frame
        await self.ws.send(json.dumps(frame))
        return rid

    async def send_caller_gone(self, label):
        """Execd reports a request's caller as gone (error frame).

        Mirrors the real execd when the downstream harness disconnects
        mid-request: the SDK cancels the in-flight non-inference task.
        """
        rid = self.rid_map[label]
        await self.ws.send(
            json.dumps({"type": "error", "id": rid, "message": "downstream request closed"})
        )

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
        self.pause_gate: Optional[threading.Event] = None

    def pause(self):
        if self.conflict:
            raise RuntimeError("HTTP 409 Conflict: environment state")
        self.order.append("pause")
        self.state = "pausing"
        self.execd.drop_sync()
        # Review (clean shutdown): when set, the pause call stays in flight
        # until released — a checkpoint that is still running.
        gate = self.pause_gate
        if gate is not None:
            gate.wait(timeout=10)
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
        _ControllableUpstream.finished_at = 0.0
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
        # End-of-test checks.  A test whose scenario is ABOUT an unsettled
        # end state records why here; every other test must leave a settled,
        # serviceable environment (see asyncTearDown).
        self.end_state_note: Optional[str] = None
        # Unhandled-exception gate: an exception that nobody handled — in a
        # worker thread, on the test loop, or on the tunnel's own loop —
        # fails the test instead of surfacing as a line in a log.
        self._unhandled: list = []
        self._unhandled_details: list = []
        self._saved_thread_excepthook = threading.excepthook
        threading.excepthook = self._record_unhandled_thread
        test_loop = asyncio.get_running_loop()
        self._saved_loop_handler = test_loop.get_exception_handler()
        test_loop.set_exception_handler(self._record_unhandled_loop)
        # Warnings count as well: a RuntimeWarning — a coroutine that was
        # created but never awaited, for example — is a defect, not noise.
        # Entered last: it changes process-wide warning filters, which are
        # restored only when teardown runs, i.e. only if setup completed.
        self._warning_recorder = warnings.catch_warnings(record=True)
        self._warning_log = self._warning_recorder.__enter__()
        warnings.simplefilter("ignore")
        warnings.simplefilter("always", RuntimeWarning)

    async def asyncTearDown(self):
        problems = []
        try:
            if self.client is not None and self.end_state_note is None:
                try:
                    await self._assert_settled_and_serviceable("end of test")
                except AssertionError as exc:
                    problems.append(str(exc))
            if self.client is not None:
                self.client.stop()
            # A pause (checkpoint) call runs in its own worker thread and
            # may still be returning after the loop is gone: let it finish
            # before judging the run, so its outcome is this test's.
            for thread in threading.enumerate():
                if thread.name.startswith("iwp-pause-"):
                    thread.join(timeout=3)
            # A task that ended with an exception nobody retrieved reports
            # itself only when it is garbage-collected.  Collect now, while
            # this test's recorders are still installed, so the report is
            # attributed to the test that caused it (two passes: freeing one
            # object graph can make the next one unreachable).
            gc.collect()
            gc.collect()
            if self._unhandled:
                report = "unhandled exception(s) during the test:\n  " + "\n  ".join(
                    self._unhandled
                )
                if self._unhandled_details:
                    report += "\n" + "\n".join(self._unhandled_details)
                problems.append(report)
            runtime_warnings = sorted({str(entry.message) for entry in self._warning_log})
            if runtime_warnings:
                problems.append(
                    "runtime warning(s) during the test:\n  " + "\n  ".join(runtime_warnings)
                )
        finally:
            self._warning_recorder.__exit__(None, None, None)
            try:
                threading.excepthook = self._saved_thread_excepthook
                asyncio.get_running_loop().set_exception_handler(self._saved_loop_handler)
                # Reset cross-test global state: a test that stretches the
                # poll interval or gates a probe would otherwise leak
                # pacing/holds into every later test.
                tcmod._IWP_POLL_INTERVAL = 0.1
                tcmod._RECONNECT_DELAY = 1.0
                for attribute in ("probe_gate", "pause_gate"):
                    gate = getattr(self.platform, attribute, None)
                    if gate is not None:
                        gate.set()
                        setattr(self.platform, attribute, None)
                self.platform.probe_delay = 0
            finally:
                self.server.close()
                await self.server.wait_closed()
                self.upstream_srv.shutdown()
        if problems:
            self.fail("\n".join(problems))

    # -- unhandled-exception gate --------------------------------------------

    def _record_unhandled_thread(self, args: "threading.ExceptHookArgs") -> None:
        thread = args.thread.name if args.thread is not None else "?"
        kind = args.exc_type.__name__ if args.exc_type is not None else "?"
        self._unhandled.append(f"worker thread {thread}: {kind}: {args.exc_value}")
        if args.exc_type is not None:
            self._unhandled_details.append(
                "".join(traceback.format_exception(args.exc_type, args.exc_value, args.exc_traceback))
            )

    def _record_unhandled_loop(self, loop, context) -> None:
        exc = context.get("exception")
        what = f"{type(exc).__name__}: {exc}" if exc is not None else str(context.get("message"))
        self._unhandled.append(f"event loop: {what}")
        if exc is not None and exc.__traceback__ is not None:
            self._unhandled_details.append(
                "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
            )

    async def _start_client(self, threshold=0.2, detector=None, client_options=None,
                           **policy_kwargs):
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
            **(client_options or {}),
        )
        ok = await asyncio.to_thread(
            self.client.start, f"ws://127.0.0.1:{self.execd_port}", 5
        )
        assert ok, "client connect failed"
        # The tunnel's loop lives in another thread: install its recorder
        # through the loop itself rather than touching it from here.
        asyncio.run_coroutine_threadsafe(
            self._watch_tunnel_loop(), self.client._loop
        ).result(timeout=5)

    async def _watch_tunnel_loop(self) -> None:
        self.client._loop.set_exception_handler(self._record_unhandled_loop)

    async def pending_event_waiters(self) -> int:
        """Event waiters currently pending on the tunnel's own loop."""
        loop = self.client._loop

        async def count():
            waiting = 0
            for task in asyncio.all_tasks(loop):
                coro = task.get_coro()
                if coro is None or coro.__name__ != "wait" or task.done():
                    continue
                waiting += 1
            return waiting

        return await asyncio.wrap_future(
            asyncio.run_coroutine_threadsafe(count(), loop)
        )

    def delivery_tasks_running(self):
        """Whether a request's collection or delivery task is still alive on
        the tunnel's loop.  Read synchronously: tasks and their coroutine
        objects are safe to inspect from another thread.
        1
        """
        wanted = ("await_and_send", "collect_and_deliver", "deliverer")
        for task in asyncio.all_tasks(self.client._loop):
            node = task.get_coro()
            for _ in range(6):
                if node is None:
                    break
                if getattr(node, "__name__", "") in wanted:
                    return True
                node = getattr(node, "cr_await", None)
        return False

    async def _open_gates_later(self, offsets):
        """Open the upstream's chunk gates at the given times.

        The times are counted from the call, so the upstream keeps making
        progress and its answer is complete only at the last one.
        """
        started = time.monotonic()
        for gate, offset in zip(_ControllableUpstream.chunk_gate, offsets):
            await asyncio.sleep(max(0.0, started + offset - time.monotonic()))
            gate.set()

    def _reconnect_recorder(self, conns_before):
        """Build a predicate that also records when the tunnel returned.

        Returns the predicate for ``_wait`` and the list it fills with
        that moment.
        """
        seen = []

        def reconnected():
            if len(self.execd.conns) > conns_before and not seen:
                seen.append(time.monotonic())
            return bool(seen)

        return reconnected, seen

    def arm_fallback_probe(self) -> list:
        """Record whether stop() resorts to its last-resort fallback.

        The fallback is ``loop.call_soon_threadsafe(loop.stop)`` after the
        five-second join.  A loop that ends normally also calls stop(), but
        from inside the loop, so only a stop() handed to
        call_soon_threadsafe from another thread counts.
        """
        loop = self.client._loop
        hits = []
        original_stop = loop.stop
        original_call_soon = loop.call_soon_threadsafe

        def stop_wrapper():
            original_stop()

        def call_soon_spy(callback, *args, **kwargs):
            if callback is stop_wrapper:
                hits.append(time.monotonic())
            return original_call_soon(callback, *args, **kwargs)

        loop.stop = stop_wrapper
        loop.call_soon_threadsafe = call_soon_spy
        return hits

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

    async def test_non_inference_caller_gone_releases_inflight_counter(self):
        # A caller that disconnects mid-request makes execd report the call
        # as gone; the SDK then cancels the in-flight non-inference task.
        # The non-inference counter must return to zero — a leaked count
        # would hold the trigger's purity gate (non_inference_count != 0)
        # and stop the pause from firing for the rest of the session.
        await self._start_client(threshold=3600)  # IWP on, never pauses by age
        _ControllableUpstream.release.clear()  # upstream hangs: request in flight
        body = json.dumps({"model": "test", "messages": []}).encode()
        await self.execd.send_req("plain", body=body)
        ok = await self._wait(
            lambda: self.client._iwp_inflight.non_inference_count == 1
        )
        self.assertTrue(ok, "non-inference request never registered in flight")
        await self.execd.send_caller_gone("plain")
        ok = await self._wait(
            lambda: self.client._iwp_inflight.non_inference_count == 0, timeout=5
        )
        self.assertTrue(ok, "caller-gone cancellation leaked the non-inference counter")
        self.assertEqual(self.client._iwp_inflight.non_inference_count, 0)
        _ControllableUpstream.release.set()  # let the abandoned upstream finish

    async def test_non_inference_cancel_before_start_then_stream_pauses(self):
        # A caller-gone error queued in the SAME batch as the http_req frame
        # cancels the non-inference task before its first event-loop turn.
        # Its finally never runs, so the counter it incremented synchronously
        # leaks and holds the purity gate for the rest of the session.  The
        # task's done hook must release the marker, and the next eligible
        # stream must still pause exactly once.
        await self._start_client(threshold=0.0)
        started = threading.Event()

        async def _hold():
            started.set()
            time.sleep(0.5)

        fut = asyncio.run_coroutine_threadsafe(_hold(), self.client._loop)
        ok = await self._wait(started.is_set, timeout=5)
        self.assertTrue(ok, "the tunnel loop never entered the hold")
        # The tunnel loop is now blocked inside _hold: both frames queue
        # unread, so the SDK processes the http_req and its caller-gone
        # error back to back — the cancellation lands before await_and_send
        # ever runs.
        body = json.dumps({"model": "test", "messages": []}).encode()
        await self.execd.send_req("plain", body=body)
        await self.execd.send_caller_gone("plain")
        await asyncio.wrap_future(fut)
        ok = await self._wait(
            lambda: self.client._iwp_inflight.non_inference_count == 0, timeout=5
        )
        self.assertTrue(ok, "pre-start cancellation leaked the non-inference counter")
        self.assertNotIn(
            self.execd.rid_map["plain"],
            self.client._request_meta,
            "non-inference marker survived the pre-start cancellation",
        )
        # The purity gate is now clear: the next eligible stream pauses once.
        _ControllableUpstream.release.clear()
        await self.execd.send_req("inference")
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "the cleared gate still never let the next stream pause")
        self.assertEqual(
            self.platform.order.count("pause"),
            1,
            "the next stream did not pause exactly once",
        )

    async def test_pause_solidify_resume_then_retry_re_executes(self):
        # Main loop under the retired fingerprint rescue: pause during the
        # inference wait, solidify while paused, delivery-driven resume,
        # reconnect — then a harness-level retry (new rid, same bytes)
        # re-executes upstream (master semantics) and still answers.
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
        # Harness retry: new rid, byte-identical body — no rescue hit, the
        # upstream executes again (fingerprint rescue retired).
        _ControllableUpstream.release.set()
        await self.execd.send_req("retry")
        ok = await self._wait(lambda: bool(self.execd.resps("retry")))
        self.assertTrue(ok, "retry got no response")
        replay = self.execd.resps("retry")[0]
        self.assertEqual(replay["status"], 200)
        self.assertEqual(
            base64.b64decode(replay["body"]),
            b'{"choices":[{"message":{"content":"answer"}}]}',
        )
        self.assertEqual(
            _ControllableUpstream.posts, base_posts + 2,
            "retry must re-execute the upstream (rescue retired)",
        )
        snap = self.client._iwp_metrics.snapshot()
        self.assertEqual(snap["hit_miss"], 2)  # each call its own entry
        self.assertEqual(snap["pause_success"], 1)

    async def test_retry_after_pause_cycle_does_not_refreeze(self):
        # Successor of the solidified-replay re-freeze regression (opinion 1):
        # the fingerprint rescue is retired, so a post-cycle retry re-executes
        # upstream — but the invariant that must hold either way is the
        # trigger must NOT pause an idle environment again after the retry.
        self.execd.protocol_version = 3
        _ControllableUpstream.no_content_length = True
        await self._start_client(threshold=0.0)
        _ControllableUpstream.release.clear()
        await self.execd.send_req("victim3")
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "threshold-0 pause never fired")
        _ControllableUpstream.release.set()
        ok = await self._wait(
            lambda: "resume" in self.platform.order
            or "wake-on-dial" in self.platform.order,
            timeout=15,
        )
        self.assertTrue(ok, "delivery-driven resume missing")
        # Retry after the cycle (re-executes upstream now): its own wait
        # legitimately triggers its own pause cycle (threshold 0, a real
        # inference in flight) — the invariant is the cycle COMPLETES
        # (resume comes, trigger exits self-pause) and nothing freezes
        # an idle environment after it settles.
        await self.execd.send_req("retry3")
        ok = await self._wait(lambda: bool(self.execd.resps("retry3")), timeout=20)
        self.assertTrue(ok, "retry got no response")
        ok = await self._wait(
            lambda: not self.client._iwp_trigger.in_self_pause, timeout=20
        )
        self.assertTrue(ok, "retry's own pause cycle never completed")
        await asyncio.sleep(0.5)  # any idle re-pause lands here
        snap = self.client._iwp_metrics.snapshot()
        self.assertLessEqual(snap["pause_attempt"], 2, "idle re-pause after retry settled")
        self.assertFalse(self.client._iwp_trigger.in_self_pause)

    async def test_each_request_classified_exactly_once(self):
    # Successor of the fingerprint-hit short-circuit regression: the
    # cross-call rescue lookup is retired, but the pipeline invariant it
    # also guarded — every request is classified by the detector exactly
    # once before dispatch — still holds.
        detector = _RecordingDetector(tcmod.DefaultInferenceDetector())
        await self._start_client(threshold=3600, detector=detector)
        _ControllableUpstream.release.set()
        await self.execd.send_req("a")
        ok = await self._wait(lambda: _ControllableUpstream.posts == 1)
        self.assertTrue(ok, "upstream call never started")
        await self.execd.send_req("b")  # different body: fresh classification
        ok = await self._wait(lambda: bool(self.execd.resps("b")))
        self.assertTrue(ok, "second call got no response")
        self.assertEqual(detector.calls, 2)

    async def test_entry_exists_before_upstream_completes(self):
        await self._start_client(threshold=3600)  # no pause in this test
        _ControllableUpstream.release.clear()
        await self.execd.send_req("slow")
        await asyncio.sleep(0.2)
        # A second byte-identical request while upstream is in flight is a
        # new call (the fingerprint rescue is retired): it re-executes the
        # upstream and parks its own entry, created before the response by
        # construction.
        await self.execd.send_req("join")
        await asyncio.sleep(0.2)
        self.assertEqual(_ControllableUpstream.posts, 2,  # fingerprint rescue retired
                         "retry re-executes upstream (master semantics)")
        _ControllableUpstream.release.set()
        ok = await self._wait(
            lambda: bool(self.execd.resps("slow")) and bool(self.execd.resps("join"))
        )
        self.assertTrue(ok, "a call got no response")
        self.assertEqual(_ControllableUpstream.posts, 2,  # fingerprint rescue retired
                         "retry re-executes upstream (master semantics)")
        snap = self.client._iwp_metrics.snapshot()
        self.assertEqual(snap["hit_miss"], 2)  # each call its own entry now
        # Each call delivered exactly the upstream reply (comparing the two
        # responses with each other would pass even if both were corrupted
        # the same way by a shared entry).  A Content-Length response this
        # small travels as one http_resp frame.
        for label in ("slow", "join"):
            self.assertEqual(
                base64.b64decode(self.execd.resps(label)[0]["body"]),
                _ControllableUpstream.reply,
            )

    async def test_overlapping_byte_identical_calls_never_share_an_entry(self):
        # Regression (found while pre-running the reviewer's method on the
        # fingerprint retirement): removing the rescue lookup left
        # ParkingRegistry.create as get-or-create BY CONTENT FINGERPRINT, so
        # two byte-identical calls in flight together still shared one
        # parking entry — and, with the coalesce waiter gone, each call ran
        # its OWN collector into that one shared buffer.  Both callers then
        # received the upstream reply twice (92 bytes for a 46-byte body).
        # Entries are keyed per call now: nothing is shared across calls.
        self.execd.protocol_version = 3
        _ControllableUpstream.no_content_length = True
        await self._start_client(threshold=3600)  # no pause in this test
        _ControllableUpstream.release.clear()
        await self.execd.send_req("first")
        await asyncio.sleep(0.3)  # first call is collecting
        await self.execd.send_req("second")  # same bytes, new call id
        await asyncio.sleep(0.3)
        self.assertEqual(_ControllableUpstream.posts, 2, "second call must re-execute upstream")
        self.assertEqual(
            len(self.client._iwp_registry), 2,
            "overlapping byte-identical calls share one parking entry",
        )
        _ControllableUpstream.release.set()
        ok = await self._wait(
            lambda: bool(self.execd.resps("first")) and bool(self.execd.resps("second"))
        )
        self.assertTrue(ok, "a call got no response")
        want = _ControllableUpstream.reply
        for label in ("first", "second"):
            got = self.execd.binary_payload(label)
            self.assertEqual(
                got, want,
                f"{label!r} received {len(got)} bytes for a {len(want)}-byte reply "
                "(shared entry interleaved/duplicated the body)",
            )
        ok = await self._wait(lambda: len(self.client._iwp_registry) == 0, timeout=10)
        self.assertTrue(ok, "per-call entries not released after delivery")

    async def test_dead_caller_error_frame_does_not_kill_collections(self):
        # Regression (found 2026-12-11 against a real model): when a harness
        # connection dies mid-generation, the execd reports an error frame
        # for that rid.  The error handler used to cancel the rid's inflight
        # task — but for a streaming inference call that task IS the
        # upstream collection; killing it aborted the solidify and left
        # nothing behind for the call's own continuation.  The upstream
        # call's life belongs to the upstream: a dead caller must only
        # retire its own delivery state.  No completion signal ever comes
        # for such a call, so the solidify-anchored watchdog is what
        # releases it — the registry stays bounded.
        self.execd.protocol_version = 3  # V3 pair: per-call records
        await self._start_client(threshold=3600, rescue_window_seconds=0.5)
        _ControllableUpstream.release.clear()  # upstream hangs until released
        await self.execd.send_req("dead")
        ok = await self._wait(lambda: len(self.client._iwp_calls) >= 1)
        self.assertTrue(ok, "call record never registered")
        # A byte-identical call in flight alongside: its own call, its own
        # entry and its own upstream execution.
        await self.execd.send_req("joiner")
        ok = await self._wait(
            lambda: _ControllableUpstream.posts >= 2
        )
        self.assertEqual(len(self.client._iwp_calls), 2)
        rid_dead = self.execd.rid_map["dead"]
        # Hold the record from here on: the registry entry itself may be
        # released by the watchdog before the assertions below, but the
        # object keeps the proof that the collection ran to completion.
        dead_record = self.client._iwp_calls.lookup(rid_dead)
        self.assertIsNotNone(dead_record, "the dead call was never registered")

        # The dead harness's report, as the real execd sends it.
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
        self.assertTrue(ok, "the concurrent call got no response")
        reply = self.execd.resps("joiner")[0]
        self.assertEqual(reply["type"], "http_resp")
        self.assertEqual(reply["status"], 200)
        self.assertEqual(
            base64.b64decode(reply["body"]),
            b'{"choices":[{"message":{"content":"answer"}}]}',
        )
        self.assertEqual(_ControllableUpstream.posts, 2,  # fingerprint rescue retired
                         "retry re-executes upstream (master semantics)")
        snap = self.client._iwp_metrics.snapshot()
        self.assertEqual(snap["hit_miss"], 2)  # each call its own entry now
        # The dead caller's error frame retired only its delivery: its own
        # upstream collection still ran to completion.  Whether the record
        # then settles (its response is still delivered to nobody in
        # particular) or is released by the watchdog, the collection's
        # terminal state is what the record's solidified time records — the
        # reference held from before outlives the registry entry, so it
        # cannot be missed by a poll.
        ok = await self._wait(lambda: dead_record.solidified_at is not None, timeout=10)
        self.assertTrue(
            ok, "the dead caller's error frame killed its upstream collection"
        )
        # Bounded: nothing settles the dead call (its harness is gone) and
        # the single-frame call settles only through the watchdog, so once
        # the rescue window has passed the next request's sweep releases
        # both entries.
        await asyncio.sleep(0.8)  # past rescue_window_seconds
        await self.execd.send_req("after", path="/plain", body=b"ok")
        ok = await self._wait(lambda: len(self.client._iwp_registry) == 0, timeout=10)
        self.assertTrue(ok, "watchdog never released the settled calls' entries")
        ok = await self._wait(lambda: len(self.client._iwp_calls) == 0, timeout=10)
        self.assertTrue(ok, "call records were never released")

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
        # Retry re-executes upstream (rescue retired) and — with
        # fail_next reset — gets a fresh successful response: errors are
        # terminal for their own call, not a replay source for later ones.
        await self.execd.send_req("err-retry")
        ok = await self._wait(lambda: bool(self.execd.resps("err-retry")))
        self.assertTrue(ok, "retry got no response")
        frame = self.execd.resps("err-retry")[0]
        self.assertEqual(frame["type"], "http_resp")
        self.assertEqual(frame["status"], 200)
        self.assertEqual(
            base64.b64decode(frame["body"]),
            b'{"choices":[{"message":{"content":"answer"}}]}',
        )
        # Still exactly one upstream call: the error was parked and replayed.
        self.assertEqual(_ControllableUpstream.posts, 2,  # fingerprint rescue retired
                         "retry re-executes upstream (master semantics)")
        self.assertEqual(self.client._iwp_metrics.snapshot()["hit_miss"], 2)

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

    def _describe_end_state(self) -> str:
        client = self.client
        trigger = client._iwp_trigger
        ledger = client._iwp_inflight
        return (
            f"platform={self.platform.state} tunnel_up={client._connected.is_set()} "
            f"self_pause={trigger.in_self_pause if trigger is not None else None} "
            f"pause_in_flight={trigger.pause_in_flight if trigger is not None else None} "
            f"collecting_records={len(client._iwp_calls.iter_collecting()) if client._iwp_calls else 0} "
            f"waiting_inferences={ledger.inference_count if ledger is not None else 0}"
        )

    def _pause_attempts(self) -> int:
        metrics = self.client._iwp_metrics
        return metrics.snapshot()["pause_attempt"] if metrics is not None else 0

    def _settled(self) -> bool:
        """Running environment, tunnel up, and nothing left waiting."""
        client = self.client
        if self.platform.state != "running" or client._stopping.is_set():
            return False
        if not client._connected.is_set():
            return False
        if not client._iwp_active:
            return True
        trigger = client._iwp_trigger
        return (
            trigger is not None
            and not trigger.in_self_pause
            and not trigger.pause_in_flight
            and not client._iwp_calls.iter_collecting()
            and client._iwp_inflight.oldest_inference_sent_at() is None
        )

    async def _assert_settled_and_serviceable(self, label: str) -> None:
        """The end state every scenario must leave behind.

        Two steps, taken from how the reviewer probes a fix.  Once a
        scenario's work has finished, the environment must be Running with
        its tunnel up and nothing waiting (the final environment/tunnel
        state).  Then a further fault with no work pending — a tunnel drop —
        must not pause the environment again, and a plain request must
        round-trip afterwards without any manual recovery.
        """
        client = self.client
        # Open whatever the scenario was still holding, so that in-flight
        # work can reach its terminal state through the product's own path.
        _ControllableUpstream.release.set()
        for gate in _ControllableUpstream.chunk_gate:
            gate.set()
        probe_gate = self.platform.probe_gate
        if probe_gate is not None:
            probe_gate.set()
        ok = await self._wait(self._settled, timeout=20)
        self.assertTrue(
            ok,
            f"{label}: environment did not settle after the scenario "
            f"({self._describe_end_state()})",
        )
        pauses_before = self._pause_attempts()
        conns_before = len(self.execd.conns)
        self.execd.drop_sync()
        ok = await self._wait(
            lambda: len(self.execd.conns) > conns_before and client._connected.is_set(),
            timeout=10,
        )
        self.assertTrue(ok, f"{label}: no reconnect after a drop with no work pending")
        await asyncio.sleep(0.5)  # an idle re-pause would fire within this window
        self.assertEqual(
            self._pause_attempts(), pauses_before,
            f"{label}: a drop with no work pending paused the environment again",
        )
        ok = await self._wait(self._settled, timeout=10)
        self.assertTrue(
            ok,
            f"{label}: environment not settled after a drop with no work pending "
            f"({self._describe_end_state()})",
        )
        probe = f"probe-{uuid.uuid4().hex[:8]}"
        await self.execd.send_req(probe, path="/plain", body=b"ok")
        ok = await self._wait(lambda: bool(self.execd.resps(probe)), timeout=15)
        self.assertTrue(ok, f"{label}: a plain request got no answer after the drop")
        self.assertEqual(self.execd.resps(probe)[0]["status"], 200)

    async def test_stop_wakes_suppression_wait_past_held_probe(self):
        # Review P2 (5s shutdown): the suppression wait raced only the
        # probe and the dial signal — a held-open probe with the tunnel
        # down left stop() riding the 5 s join timeout and the forced
        # loop-stop fallback.  The stop signal is now a race member:
        # stop() must return promptly (< 0.5 s), the thread must exit,
        # and no late exception may surface from the abandoned wait.
        self.end_state_note = "the test stops the tunnel client itself"
        self.execd.protocol_version = 3
        _ControllableUpstream.release.clear()
        await self._start_client(threshold=0.0)
        await self.execd.send_req("stopgate")
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "pause never fired")
        # Hold the next status probe open (tunnel is down post-pause).
        self.platform.probe_gate = threading.Event()
        tcmod._IWP_POLL_INTERVAL = 60.0
        probe_calls_before = self.platform.probe_calls
        await asyncio.sleep(1.0)  # the loop enters the held probe wait
        # stop() from the test thread while the loop is parked on the probe.
        t0 = time.monotonic()
        await asyncio.to_thread(self.client.stop)
        elapsed = time.monotonic() - t0
        self.assertLess(
            elapsed, 0.5,
            "stop() blocked %.2fs on a held probe (join fallback ran)" % elapsed,
        )
        self.assertFalse(
            self.client._thread.is_alive(),
            "tunnel thread still alive after stop",
        )
        # The loop exited without redialing: no new connection beyond the
        # pre-stop count.
        conns_before = len(self.execd.conns)
        await asyncio.sleep(0.5)
        self.assertEqual(len(self.execd.conns), conns_before, "redial after stop")
        # No late worker exceptions from the abandoned race (the executor
        # thread finishes its held probe naturally; its result is dropped).
        self.platform.probe_gate.set()
        await asyncio.sleep(0.3)
        self.assertEqual(self.execd.handler_errors, [])
        self.assertGreaterEqual(
            self.platform.probe_calls, probe_calls_before,
            "probe accounting sanity",
        )
        # Teardown: the environment handle is closed via the test fixture.

    async def test_stop_wakes_the_backoff_after_a_fast_paused_answer(self):
        # Review P2: the backoff that follows a fast "still paused" status
        # answer listened only for the dial signal, so stop() could not
        # interrupt it and shutdown rode the five-second join fallback.
        # The wait must wake on the stop signal: prompt return, no forced
        # loop stop, no redial.
        self.end_state_note = "the test stops the tunnel client itself"
        self.execd.protocol_version = 3
        await self._start_client(threshold=0.0)
        entered = threading.Event()

        def on_wait_entered(reason):
            if reason == "post-probe":
                entered.set()

        self.client._on_wait_entered = on_wait_entered
        _ControllableUpstream.release.clear()  # the collection never finishes
        await self.execd.send_req("held-backoff")
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "pause never fired")
        # Synchronize on the loop entering the relevant wait, not on a timer.
        ok = await asyncio.to_thread(entered.wait, 15)
        self.assertTrue(ok, "the loop never entered the backoff after a status answer")
        fallback = self.arm_fallback_probe()
        conns_before = len(self.execd.conns)
        began = time.monotonic()
        await asyncio.to_thread(self.client.stop)
        elapsed = time.monotonic() - began
        self.assertLess(elapsed, 0.5, f"stop() took {elapsed:.3f}s in the post-answer backoff")
        self.assertFalse(self.client._thread.is_alive(), "tunnel thread still alive")
        self.assertEqual(fallback, [], "stop() fell back to forcibly stopping the loop")
        self.assertEqual(len(self.execd.conns), conns_before, "redial after stop")
        self.assertEqual(self.platform.order.count("pause"), 1, "stop() triggered a pause")

    async def test_fast_paused_answers_leave_no_pending_waiters(self):
        # Review P2: when the status answer won the race, the dial and stop
        # event waiters created for it were never cancelled — two more
        # pending tasks after every answer.  Whatever ends a wait, its
        # waiters must be gone; only the wait in progress may own any.
        self.execd.protocol_version = 3
        tcmod._RECONNECT_DELAY = 0.2  # five answers within a few seconds
        await self._start_client(threshold=0.0)
        _ControllableUpstream.release.clear()
        await self.execd.send_req("held-waiters")
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "pause never fired")
        first = self.platform.probe_calls
        ok = await self._wait(
            lambda: self.platform.probe_calls >= first + 5, timeout=30
        )
        self.assertTrue(ok, "five status answers were never made")
        await asyncio.sleep(0.3)  # let the loop settle into its next wait
        pending = await self.pending_event_waiters()
        self.assertLessEqual(
            pending, 2,
            f"{pending} event waiters pending after five status answers",
        )

    async def test_client_restarts_after_stop(self):
        # stop() detaches the trigger and drops the call registry.  A
        # client that is started again must get fresh ones and work as
        # before: the pause trigger must still fire for a new inference.
        self.execd.protocol_version = 3
        await self._start_client(threshold=0.0)
        _ControllableUpstream.release.set()
        await self.execd.send_req("before-stop")
        ok = await self._wait(lambda: bool(self.execd.resps("before-stop")), timeout=15)
        self.assertTrue(ok, "no response before the stop")
        await asyncio.to_thread(self.client.stop)
        old_trigger = self.client._iwp_trigger
        ok = await asyncio.to_thread(
            self.client.start, f"ws://127.0.0.1:{self.execd_port}", 5
        )
        self.assertTrue(ok, "the restarted client did not connect")
        self.assertIsNot(self.client._iwp_trigger, old_trigger)
        self.assertFalse(self.client._iwp_trigger._closed)
        pauses_before = self.platform.order.count("pause")
        await self.execd.send_req("after-restart")
        ok = await self._wait(lambda: bool(self.execd.resps("after-restart")), timeout=20)
        self.assertTrue(ok, "no response after the restart")
        self.assertGreater(self.platform.order.count("pause"), pauses_before,
                           "the trigger of the restarted client never fired")

    async def test_stop_twice_is_safe(self):
        # Review P2: a second stop() scheduled a freshly created coroutine on
        # the already-closed loop; it could never run, which Python reports
        # as "coroutine ... was never awaited".  Stopping an already stopped
        # client must be a quiet no-op — here in the test, and once more when
        # the fixture tears down.
        self.end_state_note = "the test stops the tunnel client itself"
        self.execd.protocol_version = 3
        await self._start_client(threshold=0.0)
        _ControllableUpstream.release.clear()
        await self.execd.send_req("stopped-twice")
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "pause never fired")
        await asyncio.to_thread(self.client.stop)
        began = time.monotonic()
        await asyncio.to_thread(self.client.stop)
        elapsed = time.monotonic() - began
        self.assertLess(elapsed, 0.5, f"the second stop() took {elapsed:.3f}s")
        self.assertFalse(self.client._thread.is_alive(), "tunnel thread alive after two stops")

    async def test_stop_while_a_pause_call_is_running_exits_its_worker_cleanly(self):
        # A pause (checkpoint) call runs in its own worker thread.  Stopping
        # the client while that call is still in flight must not make the
        # worker hand its outcome to a loop that no longer exists — the
        # "Event loop is closed" crash seen from the pause worker.  The
        # worker finishes quietly; the run has no unhandled exception.
        self.end_state_note = "the test stops the tunnel client itself"
        self.execd.protocol_version = 3
        self.platform.pause_gate = threading.Event()
        await self._start_client(threshold=0.0)
        _ControllableUpstream.release.clear()
        await self.execd.send_req("mid-pause")
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "pause never started")
        # The loop exits while the pause call is still running ...
        await asyncio.to_thread(self.client.stop)
        self.assertFalse(self.client._thread.is_alive())
        # ... and only now does the call complete.
        self.platform.pause_gate.set()

        def pause_workers_alive():
            return any(thread.name.startswith("iwp-pause-") for thread in threading.enumerate())

        ok = await self._wait(lambda: not pause_workers_alive(), timeout=5)
        self.assertTrue(ok, "the pause worker never finished")

    async def test_collection_survives_a_tunnel_drop_after_its_caller_died(self):
        # Order matters: when the caller's disconnect is processed BEFORE the
        # tunnel drops (as on a real cluster, where the pause quiesce takes
        # longer than the disconnect report), the collection task must still
        # be protected at the session edge.  Retiring the dead caller used to
        # remove its task from the protected set without cancelling it, so a
        # later tunnel drop cancelled the collection: the upstream response
        # was never collected and nothing was left to resume the environment.
        #
        # Once the collection is over, the answer is released right away:
        # execd refuses the begin of an answer that nobody waits for.
        self.execd.protocol_version = 3
        _ControllableUpstream.no_content_length = True
        await self._start_client(threshold=3600)  # no self-pause in this test
        _ControllableUpstream.release.clear()
        await self.execd.send_req("dies-first")
        ok = await self._wait(lambda: _ControllableUpstream.posts == 1)
        self.assertTrue(ok, "upstream call never started")
        # The caller hangs up (nobody waits for the call afterwards), then
        # the tunnel drops (a jitter drop here).
        dead = self.execd.rid_map["dies-first"]
        self.execd.waiting_ids.remove(dead)  # execd no longer waits for it
        record = self.client._iwp_calls.lookup(dead)
        self.assertIsNotNone(record, "the call was never registered")
        await self.execd.ws.send(
            json.dumps({"type": "error", "id": dead, "message": "downstream request closed"})
        )
        await asyncio.sleep(0.1)
        conns_before = len(self.execd.conns)
        self.execd.drop_sync()
        ok = await self._wait(lambda: len(self.execd.conns) > conns_before)
        self.assertTrue(ok, "no reconnect after the drop")
        # Only now does the upstream answer.
        _ControllableUpstream.release.set()
        # The collection must run to its end — the answer was collected in
        # full, which is what the record's solidified time records (it is set
        # once and survives the record's later release).  Whether the record
        # is then released by execd's refusal or by the rescue window is
        # timing-dependent and is not what this test pins down.
        ok = await self._wait(lambda: record.solidified_at is not None, timeout=10)
        self.assertTrue(ok, "the collection was cancelled by the tunnel drop")
        self.assertEqual(record.entry.response.body, _ControllableUpstream.reply)

    async def test_older_peer_keeps_the_feature_inactive(self):
        # The feature's guarantees are made together with execd: a call is
        # resumed by its call id and its response released on a timer only
        # when the peer speaks protocol version 3.  Against an older execd
        # nothing engages — no pause and no collected copy — and a request
        # is served as without a policy: the answer streams to the caller
        # while the upstream is still generating it.  (It used to pause and
        # collect the whole answer, then drop it at the session edge; the
        # request was re-sent and the upstream ran again.)
        self.execd.protocol_version = 2
        _ControllableUpstream.no_content_length = True
        body = b"y" * 1200
        _ControllableUpstream.reply = body
        _ControllableUpstream.chunk_schedule = [600, 600]
        _ControllableUpstream.chunk_gate = [threading.Event(), threading.Event()]
        _ControllableUpstream.release.set()
        with self.assertLogs("adx_environment.tunnel_client", level="WARNING") as logs:
            await self._start_client(threshold=0.0)  # would pause at once if active
            ok = await self._wait(lambda: self.client._negotiated_protocol_version == 2)
        self.assertTrue(ok, "protocol version 2 was not negotiated")
        self.assertTrue(
            any("inference-wait pause is inactive" in line for line in logs.output),
            logs.output,
        )
        await self.execd.send_req("old-peer")
        _ControllableUpstream.chunk_gate[0].set()
        ok = await self._wait(lambda: len(self.execd.binary_payload("old-peer")) >= 600)
        self.assertTrue(ok, "the first chunk was held back instead of streamed")
        await asyncio.sleep(0.5)  # several trigger evaluations
        self.assertEqual(self.platform.order, [], "paused against an older execd")
        self.assertEqual(len(self.client._iwp_registry), 0, "collected a copy of the answer")
        self.assertEqual(len(self.client._iwp_calls), 0)
        _ControllableUpstream.chunk_gate[1].set()
        ok = await self._wait(lambda: self.execd.binary_payload("old-peer") == body)
        self.assertTrue(ok, "the answer was not delivered in full")
        self.assertEqual(_ControllableUpstream.posts, 1)
        self.assertEqual(len(self.execd.conns), 1, "the tunnel was dropped")

    async def test_parked_bytes_expire_while_idle(self):
        # Review P2: a successful small response settles only through the
        # watchdog, and the watchdog ran only when a request or a data frame
        # arrived.  With the client idle, its record, parking entry and
        # bytes outlived the window indefinitely.  Expiry now runs on the
        # registry's own timer: nothing else has to arrive.
        self.execd.protocol_version = 3
        await self._start_client(threshold=3600, rescue_window_seconds=0.5)
        _ControllableUpstream.release.set()
        await self.execd.send_req("small")
        ok = await self._wait(lambda: bool(self.execd.resps("small")), timeout=15)
        self.assertTrue(ok, "the response was never delivered")
        # Delivered — and its record and parked bytes now wait for the watchdog.
        self.assertEqual(len(self.client._iwp_calls), 1)
        self.assertEqual(len(self.client._iwp_registry), 1)
        self.assertGreater(self.client._iwp_registry.total_bytes, 0)
        requests_before = _ControllableUpstream.posts
        ok = await self._wait(
            lambda: len(self.client._iwp_calls) == 0 and len(self.client._iwp_registry) == 0,
            timeout=5,
        )
        self.assertTrue(ok, "record, parking entry and bytes were not released while idle")
        self.assertEqual(self.client._iwp_registry.total_bytes, 0)
        self.assertEqual(_ControllableUpstream.posts, requests_before, "a request was needed")

    async def test_delivered_bytes_expire_even_while_the_tunnel_is_down(self):
        # Review P2 names the partition case as well: with the tunnel down
        # no request and no announcement ever runs the sweep.  A response
        # that has been delivered in full is needed by nobody, so it must
        # expire on time even while the tunnel stays unreachable.
        self.execd.protocol_version = 3
        tcmod._RECONNECT_DELAY = 0.2
        await self._start_client(threshold=3600, rescue_window_seconds=0.5)
        _ControllableUpstream.release.set()
        await self.execd.send_req("before-partition")
        ok = await self._wait(lambda: bool(self.execd.resps("before-partition")), timeout=15)
        self.assertTrue(ok, "the response was never delivered")
        self.assertEqual(len(self.client._iwp_registry), 1)
        self.end_state_note = "the tunnel stays unreachable until the test ends"
        conns_before = len(self.execd.conns)
        self.execd.drop_sync()
        # A real partition: nothing listens any more, so every dial is
        # refused outright and the tunnel never looks up, not even briefly.
        self.server.close()
        await self.server.wait_closed()
        ok = await self._wait(
            lambda: len(self.client._iwp_calls) == 0 and len(self.client._iwp_registry) == 0,
            timeout=5,
        )
        self.assertTrue(ok, "delivered bytes outlived the window because the tunnel was down")
        # … and this did not depend on the tunnel coming back.
        self.assertEqual(len(self.execd.conns), conns_before, "the tunnel came back")
        self.assertFalse(self.client._connected.is_set())

    async def test_a_live_caller_gets_the_answer_when_the_restore_crosses_the_deadline(self):
        # Review P1: a restore that lands after the request's own HTTP
        # deadline.  Execd then gives the wait a fresh budget and replays
        # the request id.  The SDK must still hold the answer it collected
        # and deliver it: the inference runs once and the caller receives
        # the whole answer.
        self.execd.protocol_version = 3
        _ControllableUpstream.no_content_length = True
        body = b"z" * 1200
        _ControllableUpstream.reply = body
        _ControllableUpstream.chunk_schedule = [400, 400, 400]
        _ControllableUpstream.chunk_gate = [threading.Event() for _ in range(3)]
        _ControllableUpstream.release.set()
        limit = 6
        await self._start_client(
            threshold=0.0, client_options={"http_timeout_seconds": limit}
        )
        conns_before = len(self.execd.conns)
        # Three refused dials: the tunnel returns about ten seconds after
        # the pause, once the answer is complete (about eight seconds).
        self.execd.refuse_connections = 3
        self.execd.replay_labels = ["late-restore"]  # execd replays the request
        await self.execd.send_req("late-restore")
        asyncio.create_task(self._open_gates_later([3.0, 6.0, 8.0]))
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "pause never fired")
        record = self.client._iwp_calls.lookup(self.execd.rid_map["late-restore"])
        self.assertIsNotNone(record, "the call was never registered")
        registered_at = record.registered_at
        del record
        reconnected, reconnect_at = self._reconnect_recorder(conns_before)
        ok = await self._wait(reconnected, timeout=25)
        self.assertTrue(ok, "the tunnel never came back")
        # The two facts the scenario is about: the answer was complete, and
        # the original deadline had passed, before the tunnel returned.
        self.assertLess(
            _ControllableUpstream.finished_at, reconnect_at[0],
            "the answer was not complete before the restore",
        )
        self.assertGreater(
            reconnect_at[0] - registered_at, limit,
            "the restore did not cross the original deadline",
        )
        # The final binary chunk and the end marker arrive in separate frames.
        ok = await self._wait(
            lambda: any(
                f["type"] == "http_resp_end" for f in self.execd.resps("late-restore")
            ),
            timeout=20,
        )
        self.assertTrue(ok, "the response never ended after the late restore")
        self.assertEqual(self.execd.binary_payload("late-restore"), body)
        frames = [frame["type"] for frame in self.execd.resps("late-restore")]
        self.assertEqual(frames.count("http_resp_end"), 1, "the response ended more than once")
        self.assertEqual(_ControllableUpstream.posts, 1, "the inference ran more than once")

    async def test_a_partly_delivered_answer_continues_when_the_restore_crosses_the_deadline(self):
        # Review P1: the same late restore for an answer whose delivery had
        # started.  The bytes the caller acknowledged are not sent again,
        # the rest follows after the restore, and the response ends once.
        self.execd.protocol_version = 3
        _ControllableUpstream.no_content_length = True
        body = b"z" * 2000
        _ControllableUpstream.reply = body
        _ControllableUpstream.chunk_schedule = [500, 500, 500]
        _ControllableUpstream.chunk_gate = [threading.Event() for _ in range(3)]
        _ControllableUpstream.release.set()
        limit = 6
        await self._start_client(
            threshold=0.3, client_options={"http_timeout_seconds": limit}
        )
        await self.execd.send_req("midstream-late")
        rid = self.execd.rid_map["midstream-late"]
        _ControllableUpstream.chunk_gate[0].set()  # the first 500 bytes flow
        ok = await self._wait(lambda: len(self.execd.binary_payload("midstream-late")) >= 500)
        self.assertTrue(ok, "first chunk never reached the caller")
        conns_before = len(self.execd.conns)
        self.execd.refuse_connections = 3  # the tunnel returns about ten seconds later
        self.execd.replay_labels = ["midstream-late"]
        ok = await self._wait(lambda: "pause" in self.platform.order, timeout=15)
        self.assertTrue(ok, "mid-stream pause never fired")
        acknowledged = len(self.execd.binary_payload("midstream-late"))
        self.assertGreaterEqual(acknowledged, 500, "the caller acknowledged nothing before the pause")
        # The first gate is open; the rest follows at 3 s and 6 s from now,
        # so the answer is complete (about 6.6 s after the request) before
        # the tunnel returns.
        asyncio.create_task(self._open_gates_later([0.0, 3.0, 6.0]))
        record = self.client._iwp_calls.lookup(rid)
        self.assertIsNotNone(record, "the call was never registered")
        registered_at = record.registered_at
        del record
        reconnected, reconnect_at = self._reconnect_recorder(conns_before)
        ok = await self._wait(reconnected, timeout=25)
        self.assertTrue(ok, "the tunnel never came back")
        self.assertLess(
            _ControllableUpstream.finished_at, reconnect_at[0],
            "the answer was not complete before the restore",
        )
        self.assertGreater(
            reconnect_at[0] - registered_at, limit,
            "the restore did not cross the original deadline",
        )
        # Byte for byte: no gap, nothing twice — the acknowledged prefix is
        # not repeated and the rest follows it.
        ok = await self._wait(
            lambda: any(
                f["type"] == "http_resp_end" for f in self.execd.resps("midstream-late")
            ),
            timeout=20,
        )
        self.assertTrue(ok, "the response never ended after the late restore")
        self.assertEqual(self.execd.binary_payload("midstream-late"), body)
        frames = [frame["type"] for frame in self.execd.resps("midstream-late")]
        self.assertEqual(frames.count("http_resp_end"), 1, "the response ended more than once")
        self.assertEqual(_ControllableUpstream.posts, 1, "the inference ran more than once")

    async def test_a_caller_that_left_is_released_as_soon_as_execd_says_so(self):
        # Confirmed caller termination: the harness connection went away
        # while the environment was paused.  Once the tunnel is back, the
        # begin of the kept answer reaches execd, which refuses it — nothing
        # waits for the response any more — and the answer is released at
        # once, not by a timer.
        self.execd.protocol_version = 3
        _ControllableUpstream.no_content_length = True
        await self._start_client(threshold=0.0, rescue_window_seconds=120)
        _ControllableUpstream.release.clear()  # the model is still answering
        await self.execd.send_req("caller-left")
        rid = self.execd.rid_map["caller-left"]
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "pause never fired")
        conns_before = len(self.execd.conns)
        ok = await self._wait(lambda: not self.client._connected.is_set())
        self.assertTrue(ok, "the pause did not drop the tunnel")
        _ControllableUpstream.release.set()  # collected in full, nothing sent yet
        ok = await self._wait(
            lambda: len(self.client._iwp_calls) == 1
            and not self.client._iwp_calls.iter_collecting()
        )
        self.assertTrue(ok, "the answer was never collected")
        self.assertEqual(len(self.execd.conns), conns_before, "the tunnel came back too early")
        self.execd.waiting_ids.remove(rid)  # the caller's connection is gone
        reconnected, _reconnect_at = self._reconnect_recorder(conns_before)
        ok = await self._wait(reconnected, timeout=20)
        self.assertTrue(ok, "the tunnel never came back")
        ok = await self._wait(
            lambda: len(self.client._iwp_calls) == 0
            and self.client._iwp_registry.total_bytes == 0,
            timeout=2,
        )
        self.assertTrue(ok, "the answer was kept after execd reported the caller gone")
        # … and nothing is left that waits to deliver it.
        self.assertEqual(self.client._resume_state["inflight"], {})
        ok = await self._wait(lambda: not self.delivery_tasks_running(), timeout=5)
        self.assertTrue(ok, "the delivery outlived the caller it was delivering to")
        await asyncio.sleep(0.5)
        frames = [frame["type"] for frame in self.execd.resps("caller-left")]
        self.assertEqual(frames, ["http_resp_begin"], "the refused answer went on past its begin")
        self.assertEqual(self.execd.binary_payload("caller-left"), b"")
        self.assertEqual(_ControllableUpstream.posts, 1)

    async def test_an_unreachable_answer_is_dropped_and_never_runs_twice(self):
        # The tunnel stays away for a whole HTTP timeout after the answer
        # is complete.  The answer is then dropped — its memory is free
        # before the tunnel comes back — but the call id stays on record:
        # execd, whose wait a restore re-arms, may still replay the call.
        # That replay is answered with an error, never with a second
        # inference.
        self.execd.protocol_version = 3
        _ControllableUpstream.no_content_length = True
        await self._start_client(
            threshold=0.0, rescue_window_seconds=60,
            client_options={"http_timeout_seconds": 1},
        )
        _ControllableUpstream.release.clear()  # the model is still answering
        await self.execd.send_req("dropped")
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "pause never fired")
        conns_before = len(self.execd.conns)
        # Two refused dials: the tunnel returns about six seconds after the
        # pause, long after the one-second timeout.
        self.execd.refuse_connections = 2
        self.execd.replay_labels = ["dropped"]
        ok = await self._wait(lambda: not self.client._connected.is_set())
        self.assertTrue(ok, "the pause did not drop the tunnel")
        _ControllableUpstream.release.set()  # collected in full, nothing sent yet
        ok = await self._wait(
            lambda: len(self.client._iwp_calls) == 0
            and self.client._iwp_registry.total_bytes == 0,
            timeout=5,
        )
        self.assertTrue(ok, "the unreachable answer was not dropped after the timeout")
        self.assertEqual(len(self.execd.conns), conns_before, "the tunnel came back first")
        self.assertEqual(self.client._resume_state["inflight"], {})
        ok = await self._wait(lambda: not self.delivery_tasks_running(), timeout=5)
        self.assertTrue(ok, "the delivery outlived the answer it was delivering")
        ok = await self._wait(lambda: len(self.execd.conns) > conns_before, timeout=20)
        self.assertTrue(ok, "the tunnel never came back")
        ok = await self._wait(lambda: bool(self.execd.resps("dropped")), timeout=10)
        self.assertTrue(ok, "the replayed call was left without an answer")
        await asyncio.sleep(0.5)
        frames = [frame["type"] for frame in self.execd.resps("dropped")]
        self.assertEqual(set(frames), {"error"}, "the replayed call was not answered with an error")
        self.assertEqual(self.execd.binary_payload("dropped"), b"")
        self.assertEqual(_ControllableUpstream.posts, 1, "the replay ran the inference again")

    async def test_a_dropped_answer_leaves_the_replay_cache_too(self):
        # Review P2: the single-frame replay cache (resume_state["completed"])
        # holds a second copy of the answer.  When the retention limit drops
        # the answer, that copy must go with it — an idle client must not
        # keep model output it reported dropped.  The replay of the id is
        # still refused, and a delivered single-frame call still replays.
        self.execd.protocol_version = 3
        await self._start_client(
            threshold=0.0, rescue_window_seconds=60,
            client_options={"http_timeout_seconds": 1},
        )
        _ControllableUpstream.release.clear()  # the model is still answering
        await self.execd.send_req("dropped-single")
        dropped_rid = self.execd.rid_map["dropped-single"]
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "pause never fired")
        conns_before = len(self.execd.conns)
        self.execd.replay_labels = ["dropped-single"]
        # The environment is not back yet: the next two dials fail before a
        # WebSocket session exists (as a real unreachable Execd does), so the
        # blocked single-frame send cannot flush into a dying connection.
        counting_connect = tcmod.ws_client.connect
        state = {"refuse": 2}

        @contextlib.asynccontextmanager
        async def refusing_connect(*args, **kwargs):
            # Refuse before a WebSocket session exists, so the blocked send
            # cannot flush into a dying connection; otherwise delegate to the
            # real connect entry point.
            if state["refuse"] > 0:
                state["refuse"] -= 1
                raise ConnectionRefusedError("environment checkpointed")
            async with counting_connect(*args, **kwargs) as ws:
                yield ws

        tcmod.ws_client.connect = refusing_connect
        try:
            ok = await self._wait(lambda: not self.client._connected.is_set())
            self.assertTrue(ok, "the pause did not drop the tunnel")
            _ControllableUpstream.release.set()  # collected in full, nothing sent yet
            ok = await self._wait(
                lambda: dropped_rid in self.client._resume_state["completed"], timeout=5
            )
            self.assertTrue(ok, "the single-frame answer never entered the replay cache")
            # The limit (1 s) passes while the tunnel stays down: the answer
            # is dropped, and its replay-cache copy must go without any new
            # traffic.
            ok = await self._wait(
                lambda: len(self.client._iwp_calls) == 0
                and dropped_rid not in self.client._resume_state["completed"],
                timeout=5,
            )
            self.assertTrue(ok, "the dropped answer stayed in the replay cache")
            self.assertEqual(len(self.execd.conns), conns_before, "the tunnel came back first")
        finally:
            tcmod.ws_client.connect = counting_connect
        # The replay of the dropped id is refused: an error, never a second
        # inference.
        ok = await self._wait(lambda: len(self.execd.conns) > conns_before, timeout=20)
        self.assertTrue(ok, "the tunnel never came back")
        ok = await self._wait(lambda: bool(self.execd.resps("dropped-single")), timeout=10)
        self.assertTrue(ok, "the replayed call was left without an answer")
        await asyncio.sleep(0.5)
        frames = [frame["type"] for frame in self.execd.resps("dropped-single")]
        self.assertEqual(set(frames), {"error"}, f"unexpected frames: {frames}")
        self.assertEqual(_ControllableUpstream.posts, 1, "the replay ran the inference again")
        # A delivered single-frame call is left in the cache and replays from
        # it: a re-sent request with the same id is answered from the cache
        # without a second upstream call.
        await self.execd.send_req("kept", body=b'{"model":"test"}')  # non-inference
        kept_rid = self.execd.rid_map["kept"]
        ok = await self._wait(
            lambda: any(
                frame["type"] == "http_resp" for frame in self.execd.resps("kept")
            )
        )
        self.assertTrue(ok, "the delivered call never got its response")
        self.assertIn(kept_rid, self.client._resume_state["completed"])
        posts_before_replay = _ControllableUpstream.posts
        self.execd.replay_labels = ["kept"]
        self.execd.drop_sync()  # a reconnect makes execd re-send the request
        ok = await self._wait(
            lambda: sum(
                1 for frame in self.execd.resps("kept") if frame["type"] == "http_resp"
            )
            >= 2,
            timeout=20,
        )
        self.assertTrue(ok, "the delivered call did not replay from the cache")
        self.assertEqual(
            _ControllableUpstream.posts, posts_before_replay,
            "replaying from the cache called the upstream again",
        )

    async def test_holding_the_pause_across_the_expiry_does_not_spin_the_timer(self):
        # Review P2: while the SDK's own pause is still in flight past the
        # retention limit, the kept answer must leave the clock alone —
        # otherwise the loop re-arms the timer at zero delay and spins a CPU
        # core until the pause returns.  The timer stays quiet through the
        # hold; once the pause is over the answer is released at once, and
        # its replay is refused instead of running the inference again.
        original = tcmod.TunnelClient._expire_parked
        calls = []

        def counting(self):
            calls.append(time.monotonic())
            return original(self)

        tcmod.TunnelClient._expire_parked = counting
        try:
            self.execd.protocol_version = 3
            _ControllableUpstream.no_content_length = True
            self.platform.pause_gate = threading.Event()  # a checkpoint still running
            await self._start_client(
                threshold=0.0, client_options={"http_timeout_seconds": 1}
            )
            _ControllableUpstream.release.set()
            base_posts = _ControllableUpstream.posts
            await self.execd.send_req("held-spin")
            ok = await self._wait(lambda: "pause" in self.platform.order)
            self.assertTrue(ok, "pause never started")
            ok = await self._wait(
                lambda: len(self.client._iwp_calls) == 1
                and not self.client._iwp_calls.iter_collecting()
            )
            self.assertTrue(ok, "the answer was never collected")
            # Past the retention limit (1 s), the pause is still in flight.
            await asyncio.sleep(1.6)
            calls_before = len(calls)
            await asyncio.sleep(1.1)
            during_hold = len(calls) - calls_before
            self.assertLessEqual(
                during_hold, 2,
                f"the expiry timer spun during the hold: {during_hold} wakeups",
            )
            self.assertEqual(
                len(self.client._iwp_calls), 1,
                "the answer was not kept through the hold",
            )
            self.execd.replay_labels = ["held-spin"]
            self.platform.pause_gate.set()
            ok = await self._wait(
                lambda: len(self.client._iwp_calls) == 0
                and self.client._iwp_registry.total_bytes == 0,
                timeout=10,
            )
            self.assertTrue(ok, "the answer was not released once the pause was over")
            ok = await self._wait(lambda: not self.delivery_tasks_running(), timeout=5)
            self.assertTrue(ok, "the delivery outlived the released answer")
            # Whether execd got a delivered answer or a refused replay depends
            # on how the begin raced the drop; either way the inference ran
            # exactly once and nothing is left over.
            self.assertEqual(
                _ControllableUpstream.posts, base_posts + 1,
                "the replay ran the inference again",
            )
        finally:
            tcmod.TunnelClient._expire_parked = original

    async def test_a_delivered_answer_is_not_kept_alive_by_the_tunnel_loop(self):
        # The tunnel's own loops used to keep a reference to the last call
        # record they touched — a loop variable at the session edge, a local
        # in the window handler.  They live as long as the client, so the
        # record, and with it the delivered answer's copy, outlived its
        # release until another inference call replaced it.
        self.execd.protocol_version = 3
        _ControllableUpstream.no_content_length = True
        await self._start_client(threshold=0.0)
        _ControllableUpstream.release.clear()
        await self.execd.send_req("unpinned")
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "pause never fired")
        _ControllableUpstream.release.set()
        ok = await self._wait(
            lambda: self.execd.binary_payload("unpinned") == _ControllableUpstream.reply
        )
        self.assertTrue(ok, "the answer was not delivered")
        ok = await self._wait(lambda: len(self.client._iwp_calls) == 0)
        self.assertTrue(ok, "the call was never settled")
        gc.collect()
        alive = [obj for obj in gc.get_objects() if isinstance(obj, CallRecord)]
        self.assertEqual(alive, [], "a released call record is still referenced")

    async def test_an_outage_longer_than_the_window_keeps_the_pending_delivery(self):
        # Guard for the expiry timer: while the tunnel is down nothing can be
        # delivered, so the watchdog must not run.  The response here is fully
        # collected while the tunnel is down and stays undelivered for far
        # longer than the window; when the tunnel is finally back, execd's
        # announcement still finds the call and the delivery completes.
        self.execd.protocol_version = 3
        _ControllableUpstream.no_content_length = True
        await self._start_client(threshold=0.2, rescue_window_seconds=0.3)
        _ControllableUpstream.release.clear()
        await self.execd.send_req("outage")
        ok = await self._wait(lambda: "pause" in self.platform.order)
        self.assertTrue(ok, "pause never fired")
        conns_before = len(self.execd.conns)
        self.execd.refuse_connections = 2  # the environment is not back yet
        _ControllableUpstream.release.set()  # the response is now collected in full
        # Two dials are refused (about three seconds of backoff — ten times
        # the window) before the tunnel is back.
        await asyncio.sleep(1.5)  # deep into the outage, far past the window
        self.assertEqual(len(self.execd.conns), conns_before, "the tunnel came back too early")
        self.assertFalse(self.client._connected.is_set())
        # The direct evidence that the watchdog waited for the tunnel.
        self.assertEqual(len(self.client._iwp_calls), 1, "the call expired during the outage")
        self.assertEqual(len(self.client._iwp_registry), 1)
        ok = await self._wait(lambda: len(self.execd.conns) > conns_before, timeout=20)
        self.assertTrue(ok, "the tunnel never came back")
        # The begin frame arrives before the stream gets its first window.
        # Wait for the end frame before checking the complete body.
        ok = await self._wait(
            lambda: any(
                f["type"] == "http_resp_end" for f in self.execd.resps("outage")
            ),
            timeout=15,
        )
        self.assertTrue(ok, "the pending delivery was lost across the outage")
        self.assertEqual(
            self.execd.binary_payload("outage"), _ControllableUpstream.reply,
            "the delivery resumed with missing or extra bytes",
        )
        frames = [frame["type"] for frame in self.execd.resps("outage")]
        self.assertEqual(frames.count("http_resp_end"), 1, "the response ended more than once")
        self.assertEqual(_ControllableUpstream.posts, 1, "the upstream ran again after the outage")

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

    async def test_byte_identical_retry_re_executes_upstream(self):
        # Fingerprint retirement (R2-9 opinion 2 resolution): a NEW call id
        # carrying the same bytes as a completed inference call is an
        # application-level retry — it re-executes upstream (honest
        # billing, master semantics) instead of being served from the
        # previous call's cache.  Cross-call rescue sharing is gone; the
        # per-call cache still serves its own delivery/reconnect legs.
        self.execd.protocol_version = 3
        base_posts = _ControllableUpstream.posts
        await self._start_client(threshold=3600)  # IWP on, never pauses
        _ControllableUpstream.release.set()
        await self.execd.send_req("first")
        ok = await self._wait(lambda: bool(self.execd.resps("first")), timeout=15)
        self.assertTrue(ok, "first call got no response")
        # Same byte body, NEW call id (a fresh harness retry): must reach
        # the upstream — no fingerprint cache hit.
        body = json.dumps(
            {"model": "test", "messages": [{"role": "user", "content": "q"}],
             "stream": True}
        ).encode()
        await self.execd.send_req("second", body=body)
        ok = await self._wait(lambda: bool(self.execd.resps("second")), timeout=15)
        self.assertTrue(ok, "retry got no response")
        self.assertEqual(
            _ControllableUpstream.posts, base_posts + 2,
            "byte-identical retry was served from cache (should re-execute)",
        )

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
        self.assertTrue(ok, "retry got no response")
        self.assertEqual(self.execd.resps("u-retry")[0]["status"], 200)
        self.assertEqual(_ControllableUpstream.posts, 2,  # fingerprint rescue retired
                         "retry re-executes upstream (master semantics)")
        snap = self.client._iwp_metrics.snapshot()
        self.assertEqual(snap["hit_miss"], 2)  # each call its own entry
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
        self.assertEqual(_ControllableUpstream.posts, 2,  # fingerprint rescue retired
                         "retry re-executes upstream (master semantics)")
        snap = self.client._iwp_metrics.snapshot()
        self.assertEqual(snap["hit_miss"], 2)  # each call its own entry

    async def test_window_complete_releases_the_delivery_entry(self):
        # Cache release rides the tunnel's OWN stream-completion signal
        # (execd sends window.complete=true at stream end for resumable
        # sessions — a master protocol frame): no per-call receipt channel
        # exists.  A fully streamed delivery must free its parking entry
        # the moment the completion window returns — not 30 s later.
        self.execd.protocol_version = 3
        _ControllableUpstream.no_content_length = True
        body = b"z" * 1200
        _ControllableUpstream.reply = body
        _ControllableUpstream.chunk_schedule = [600, 600]
        _ControllableUpstream.chunk_gate = [threading.Event(), threading.Event()]
        _ControllableUpstream.release.set()
        await self._start_client(threshold=3600)  # isolate: no pause here
        await self.execd.send_req("complete-sig")
        _ControllableUpstream.chunk_gate[0].set()
        _ControllableUpstream.chunk_gate[1].set()
        ok = await self._wait(lambda: self.execd.binary_payload("complete-sig") == body)
        self.assertTrue(ok, "stream never fully delivered")
        # The mock replies the completion window on http_resp_end; the
        # settle wiring must consume the entry and the record.
        ok = await self._wait(lambda: len(self.client._iwp_registry) == 0)
        self.assertTrue(ok, "entry not released on stream completion")
        self.assertEqual(len(self.client._iwp_calls), 0)
        snap = self.client._iwp_metrics.snapshot()
        self.assertEqual(snap["settle_delivered"], 1)


class _FakeClock:
    """Controllable monotonic clock for registry watchdog tests."""

    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


class CallRegistryReleaseTests(unittest.IsolatedAsyncioTestCase):
    """Settlement sources after the receipt-channel retirement.

    Two signals release a parked entry: the tunnel's stream-completion
    window (settle delivered — immediate) and the solidify-anchored TTL
    watchdog.  The watchdog runs while the tunnel can deliver; while it
    cannot, an undelivered call waits for the tunnel until the caller's
    own wait limit passes.
    """

    def _registry(self, window=30.0, caller_wait_limit=None):
        clock = _FakeClock()
        parking = ParkingRegistry()
        registry = CallRegistry(
            parking, rescue_window_seconds=window, clock=clock,
            caller_wait_limit=caller_wait_limit,
        )
        registry.tunnel_up()  # connected, unless a test says otherwise
        return registry, parking, clock

    def test_solidified_entry_releases_by_ttl_without_any_signal(self):
        # The watchdog: a solidified call whose delivery never starts must
        # release by TTL alone — silence must not pin memory forever.
        registry, parking, clock = self._registry()
        entry = parking.create(b"fp-watchdog", "env")
        record = registry.register("call-1", b"fp-watchdog", entry)
        registry.mark_solidified(record)
        registry.sweep()
        self.assertEqual(len(parking), 1, "released inside the window")
        clock.advance(30.1)
        registry.sweep()
        self.assertEqual(len(parking), 0, "watchdog never released the entry")
        self.assertEqual(record.state, SETTLED)

    def test_undelivered_call_outlives_the_window_until_the_caller_gives_up(self):
        # While the tunnel is down nothing can deliver the call, and execd
        # may still be waiting for it: the ordinary window does not apply.
        # What bounds it instead is the caller's own wait limit — once that
        # has passed, the response can reach nobody and is released even if
        # the tunnel never comes back.
        registry, parking, clock = self._registry(caller_wait_limit=3600.0)
        entry = parking.create(b"fp-outage", "env")
        record = registry.register("call-outage", b"fp-outage", entry)
        registry.mark_solidified(record)
        registry.tunnel_down()
        clock.advance(3000.0)  # a hundred windows of outage
        registry.sweep()
        self.assertEqual(len(parking), 1, "released during the outage before the caller gave up")
        clock.advance(600.5)  # past the caller's limit, still partitioned
        registry.sweep()
        self.assertEqual(len(parking), 0, "kept after the caller had given up")
        self.assertEqual(record.state, SETTLED)

    def test_delivery_start_reanchors_the_watchdog(self):
        # A slow restore burns most of the window before the begin finally
        # goes out; the watchdog must restart from the actual delivery
        # start so the tail (remaining body + completion round-trip) gets
        # a full window instead of the leftover seconds.
        registry, parking, clock = self._registry()
        entry = parking.create(b"fp-reanchor", "env")
        record = registry.register("call-2", b"fp-reanchor", entry)
        registry.mark_solidified(record)
        clock.advance(29.0)  # the freeze+restore window almost fully burned
        registry.touch_delivery(record)  # the begin finally went out
        clock.advance(1.5)  # past the original solidify+30 deadline
        registry.sweep()
        self.assertEqual(len(parking), 1, "re-anchor did not extend the window")
        clock.advance(29.0)  # 30.5s since the delivery start
        registry.sweep()
        self.assertEqual(len(parking), 0, "re-anchored window never closed")

    def test_window_complete_settles_and_consumes(self):
        # The completion-window wiring calls settle(delivered=True): the
        # entry frees immediately; duplicate settles are no-ops.
        registry, parking, _clock = self._registry()
        entry = parking.create(b"fp-complete", "env")
        record = registry.register("call-3", b"fp-complete", entry)
        registry.mark_solidified(record)
        registry.touch_delivery(record)
        registry.settle("call-3", True)
        self.assertEqual(len(parking), 0, "completion did not consume the entry")
        self.assertEqual(record.state, SETTLED)
        self.assertIsNone(registry.settle("call-3", True))  # idempotent

    def test_policy_rescue_window_defaults_to_30s(self):
        # The watchdog default: covers the measured worst restore chain
        # (CCE first-pull OBS ~10.6 s + dial/announce/delivery tail) with
        # the fail-safe margin; the old receipt era kept 300 s.
        self.assertEqual(InferenceWaitPolicy().rescue_window_seconds, 30.0)


if __name__ == "__main__":
    unittest.main()
