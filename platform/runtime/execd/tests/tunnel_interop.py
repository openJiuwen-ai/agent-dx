#!/usr/bin/env python3
# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Real TCP -> Rust EXECD -> environment-sdk -> HTTP/1 framing checks."""

import gzip
import http.server
import logging
import os
import socket
import subprocess
import threading
import time
from typing import ClassVar

from adx_environment.inference_trigger import InferenceWaitPolicy
from adx_environment.tunnel_client import TunnelClient

# The interop harness inspects the SDK client's internal state (call
# registry, metrics, connection flag) to assert protocol outcomes.
# pylint: disable=protected-access

LOG = logging.getLogger(__name__)
STARTUP_RETRIES = 50
STARTUP_SLEEP_SECONDS = 0.1
# Inference-shaped request body (OpenAI path + stream:true) so the SDK
# registers a V3 call record for the /v1/chat/completions fixture.
INFERENCE_PAYLOAD = b'{"model":"m","messages":[],"stream":true}'


def reserve_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def header_values(headers, name):
    lower = name.lower()
    return [value for key, value in headers if key.lower() == lower]


class InteropHandler(http.server.BaseHTTPRequestHandler):
    """Validate framing for buffered and unknown-length streaming requests."""

    protocol_version = "HTTP/1.1"
    observations: ClassVar[list] = []
    # Inference-hang fixture: /v1/chat/completions blocks on this event
    # before streaming the SSE body, so the V3 continuation checks below
    # can hold a call pending across a forced reconnect.
    inference_release: ClassVar = threading.Event()
    inference_body: ClassVar[bytes] = (
        b"data: token-1\n\ndata: token-2\n\ndata: [DONE]\n\n"
    )

    def _record(self):
        lengths = self.headers.get_all("Content-Length", [])
        encodings = self.headers.get_all("Transfer-Encoding", [])
        if encodings:
            if not (not lengths):
                raise AssertionError("ambiguous request framing")
            if not (encodings == ["chunked"]):
                raise AssertionError(encodings)
            chunks = []
            while True:
                size = int(self.rfile.readline().strip().split(b";", 1)[0], 16)
                if not (0 <= size <= 1024 * 1024):
                    raise AssertionError("invalid fixture chunk size")
                if size == 0:
                    while True:
                        trailer = self.rfile.readline()
                        if not (trailer):
                            raise AssertionError("truncated chunk trailers")
                        if trailer == b"\r\n":
                            break
                    break
                chunk = self.rfile.read(size)
                if not (len(chunk) == size):
                    raise AssertionError()
                if not (self.rfile.read(2) == b"\r\n"):
                    raise AssertionError()
                chunks.append(chunk)
            body = b"".join(chunks)
        else:
            if not (len(lengths) <= 1):
                raise AssertionError(lengths)
            content_length = int(lengths[0]) if lengths else 0
            body = self.rfile.read(content_length)
            if not (len(body) == content_length):
                raise AssertionError()
        headers = list(self.headers.raw_items())
        type(self).observations.append((self.path, headers, body))
        return body

    def _send(self, status, body=b"", headers=()):
        self.send_response(status)
        for name, value in headers:
            self.send_header(name, value)
        if status not in (204, 304):
            self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        if self.command != "HEAD" and status not in (204, 304):
            self.wfile.write(body)

    def do_GET(self):
        self._record()
        if self.path == "/gzip":
            self._send(
                200,
                gzip.compress(b"gzip-payload"),
                (
                    ("Content-Encoding", "gzip"),
                    ("Set-Cookie", "session=one; Path=/"),
                    ("Set-Cookie", "theme=dark; Path=/"),
                ),
            )
        elif self.path == "/set-cookie":
            self._send(
                200,
                b"cookie-set",
                (("Set-Cookie", "session=must-not-leak; Path=/"),),
            )
        elif self.path == "/inspect-cookie":
            self._send(200, b"cookie-inspected")
        elif self.path == "/no-content":
            self._send(204)
        elif self.path == "/not-modified":
            self.send_response(304)
            self.send_header("Content-Length", "321")
            self.send_header("Connection", "close")
            self.end_headers()
        else:
            self._send(200, f"UPSTREAM-OK:{self.path}".encode())

    def do_POST(self):
        body = self._record()
        if self.path == "/v1/chat/completions":
            # Hanging inference upstream for the V3 continuation checks:
            # the request is inference-shaped (path + stream:true body) so
            # the SDK registers a call record, and the response is held
            # until the check releases it.
            type(self).inference_release.wait(timeout=30)
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            for piece in (
                b"data: token-1\n\n",
                b"data: token-2\n\n",
                b"data: [DONE]\n\n",
            ):
                self.wfile.write(b"%x\r\n%s\r\n" % (len(piece), piece))
                self.wfile.flush()
            self.wfile.write(b"0\r\n\r\n")
            self.wfile.flush()
            return
        if self.path == "/mid-body-drop":
            # Multi-chunk unknown-length body: the receipt check below
            # drops the harness connection mid-body, so the stream must
            # still be flowing when it does.
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            for _ in range(12):
                payload = b"x" * 512
                self.wfile.write(b"%x\r\n%s\r\n" % (len(payload), payload))
                self.wfile.flush()
                time.sleep(0.02)
            self.wfile.write(b"0\r\n\r\n")
            self.wfile.flush()
            return
        self._send(200, b"ECHO:" + body)

    def do_HEAD(self):
        self._record()
        self.send_response(200)
        self.send_header("Content-Length", "123")
        self.send_header("Connection", "close")
        self.end_headers()

    def log_message(self, *_args):
        return


def dechunk(raw: bytes) -> bytes:
    """Decode HTTP/1.1 chunked transfer coding (best effort, no trailers)."""
    out = bytearray()
    pos = 0
    while True:
        crlf = raw.find(b"\r\n", pos)
        if crlf < 0:
            break
        try:
            size = int(raw[pos:crlf].split(b";")[0], 16)
        except ValueError:
            break
        if size == 0:
            break
        out.extend(raw[crlf + 2:crlf + 2 + size])
        pos = crlf + 2 + size + 2
    return bytes(out)


def raw_request(port, request):
    with socket.create_connection(("127.0.0.1", port), timeout=5) as stream:
        stream.settimeout(10)
        stream.sendall(request)
        response = bytearray()
        while True:
            chunk = stream.recv(65536)
            if not chunk:
                break
            response.extend(chunk)
    head, _, body = bytes(response).partition(b"\r\n\r\n")
    lines = head.decode("latin-1").split("\r\n")
    status = int(lines[0].split()[1])
    headers = []
    for line in lines[1:]:
        if ":" in line:
            name, value = line.split(":", 1)
            headers.append((name, value.strip()))
    return status, headers, body


def wait_for_runtime(port):
    for _ in range(STARTUP_RETRIES):
        try:
            socket.create_connection(("127.0.0.1", port), 0.2).close()
            return
        except OSError:
            time.sleep(STARTUP_SLEEP_SECONDS)
    raise RuntimeError("adx-execd HTTP tunnel port did not become ready")


def check(name, condition, detail, passed):
    if not condition:
        raise AssertionError(f"{name}: {detail}")
    passed.append(name)
    LOG.info("[PASS] %s  %s", name, detail)


def main():
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    ws_port = reserve_port()
    http_port = reserve_port()
    upstream = http.server.ThreadingHTTPServer(
        ("127.0.0.1", 0),
        InteropHandler,
    )
    threading.Thread(target=upstream.serve_forever, daemon=True).start()

    proc = subprocess.Popen(
        [os.environ.get("EXECD_RUNTIME", "adx-execd")],
        env={
            **os.environ,
            "EXECD_TUNNEL_ONLY": "1",
            "EXECD_TUNNEL_WS_PORT": str(ws_port),
            "EXECD_TUNNEL_HTTP_PORT": str(http_port),
        },
    )
    tunnel_client = None
    passed = []
    try:
        wait_for_runtime(http_port)
        tunnel_client = TunnelClient(
            upstream=f"127.0.0.1:{upstream.server_port}",
            # Enable the IWP call registry so per-call receipts (call_ack,
            # E7) are observed; the infinite threshold never pauses, so the
            # pause/resume wiring is inert.
            inference_wait_policy=InferenceWaitPolicy(threshold_seconds=float("inf")),
            inference_pause=lambda: None,
            inference_resume=lambda: None,
        )
        if not tunnel_client.start(
            f"ws://127.0.0.1:{ws_port}",
            timeout=10,
        ):
            raise RuntimeError("TunnelClient failed to connect to Rust server")

        status, _, body = raw_request(
            http_port,
            b"GET /probe HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n",
        )
        check(
            "GET via tunnel",
            status == 200 and body == b"UPSTREAM-OK:/probe",
            f"status={status} body={body!r}",
            passed,
        )

        payload = b'{"message":"chunked-through-execd"}'
        chunked = (
            b"POST /echo HTTP/1.1\r\n"
            b"Host: local\r\n"
            b"Connection: close, X-First-Hop\r\n"
            b"Transfer-Encoding: chunked\r\n"
            b"Content-Type: application/json\r\n"
            b"X-Dup: first\r\n"
            b"X-Dup: second\r\n"
            b"X-First-Hop: secret\r\n\r\n" + f"{len(payload):x}\r\n".encode() + payload + b"\r\n0\r\n\r\n"
        )
        status, _, body = raw_request(http_port, chunked)
        _, upstream_headers, upstream_body = InteropHandler.observations[-1]
        check(
            "chunked POST decoded",
            status == 200 and body == b"ECHO:" + payload and upstream_body == payload,
            f"status={status} body={body!r}",
            passed,
        )
        check(
            "duplicate request headers",
            header_values(upstream_headers, "X-Dup") == ["first", "second"],
            repr(header_values(upstream_headers, "X-Dup")),
            passed,
        )
        check(
            "unknown-length streaming framing rebuilt",
            header_values(upstream_headers, "Transfer-Encoding") == ["chunked"]
            and not header_values(upstream_headers, "X-First-Hop")
            and not header_values(upstream_headers, "Content-Length"),
            repr(upstream_headers),
            passed,
        )

        # V2 streams unknown-length bodies. A bounded, known-length request
        # still exercises the buffered path and its rebuilt Content-Length.
        status, _, body = raw_request(
            http_port,
            b"POST /buffered HTTP/1.1\r\nHost: local\r\nConnection: close\r\n"
            + f"Content-Length: {len(payload)}\r\n\r\n".encode()
            + payload,
        )
        _, buffered_headers, buffered_body = InteropHandler.observations[-1]
        check(
            "known-length buffered framing rebuilt",
            status == 200
            and body == b"ECHO:" + payload
            and buffered_body == payload
            and header_values(buffered_headers, "Content-Length") == [str(len(payload))]
            and not header_values(buffered_headers, "Transfer-Encoding"),
            f"status={status} headers={buffered_headers!r} body={body!r}",
            passed,
        )

        status, headers, body = raw_request(
            http_port,
            b"GET /gzip HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n",
        )
        check(
            "raw gzip response",
            status == 200
            and header_values(headers, "Content-Encoding") == ["gzip"]
            and gzip.decompress(body) == b"gzip-payload",
            f"headers={headers!r} body_prefix={body[:8]!r}",
            passed,
        )
        check(
            "duplicate Set-Cookie",
            header_values(headers, "Set-Cookie") == ["session=one; Path=/", "theme=dark; Path=/"],
            repr(header_values(headers, "Set-Cookie")),
            passed,
        )

        raw_request(
            http_port,
            b"GET /set-cookie HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n",
        )
        raw_request(
            http_port,
            b"GET /inspect-cookie HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n",
        )
        _, inspect_headers, _ = InteropHandler.observations[-1]
        check(
            "cookie isolation",
            not header_values(inspect_headers, "Cookie"),
            repr(header_values(inspect_headers, "Cookie")),
            passed,
        )

        status, headers, body = raw_request(
            http_port,
            b"HEAD /head HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n",
        )
        check(
            "HEAD representation length",
            status == 200 and body == b"" and header_values(headers, "Content-Length") == ["123"],
            f"headers={headers!r} body={body!r}",
            passed,
        )
        for path, expected_status, expected_length in (
            ("/no-content", 204, []),
            ("/not-modified", 304, []),
        ):
            status, headers, body = raw_request(
                http_port,
                (f"GET {path} HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n").encode(),
            )
            check(
                f"{expected_status} response semantics",
                status == expected_status
                and body == b""
                and header_values(headers, "Content-Length") == expected_length,
                f"headers={headers!r} body={body!r}",
                passed,
            )

        # E7 receipt timing for streamed requests: the call_ack must be
        # deferred to the body write-back (the proxy_http_request pattern);
        # an early DELIVERED books the call before the harness consumed
        # anything, and the mid-body-drop FAILED then arrives as an ignored
        # "replay" — the half-delivered call counts as delivered.
        if getattr(tunnel_client, "_protocol_version", 0) >= 3:
            registry = None
            for _ in range(STARTUP_RETRIES):
                registry = getattr(tunnel_client, "_iwp_calls", None)
                if registry is not None:
                    break
                time.sleep(STARTUP_SLEEP_SECONDS)
            if registry is None:
                check(
                    "streamed receipt registry appeared",
                    False,
                    "CallRegistry never appeared under IWP",
                    passed,
                )
            else:
                receipts: list = []
                original_settle = registry.settle

                def recording_settle(call_id, delivered, **kwargs):
                    receipts.append((call_id, delivered))
                    return original_settle(call_id, delivered, **kwargs)

                registry.settle = recording_settle
                # Drain the earlier checks' write-back receipts first.
                time.sleep(0.5)
                drop_sock = socket.create_connection(
                    ("127.0.0.1", http_port), timeout=10
                )
                payload = b'{"stream": true}'
                receipts.clear()
                drop_sock.sendall(
                    b"POST /mid-body-drop HTTP/1.1\r\n"
                    b"Host: local\r\n"
                    b"Content-Type: application/json\r\n"
                    b"Transfer-Encoding: chunked\r\n\r\n"
                    + b"%x\r\n" % len(payload) + payload + b"\r\n0\r\n\r\n"
                )
                received = b""
                while b"\r\n\r\n" not in received:
                    received += drop_sock.recv(4096)
                drop_sock.recv(4096)  # part of the body, then drop
                drop_sock.close()
                deadline = time.time() + 8
                while time.time() < deadline and not receipts:
                    time.sleep(0.1)
                registry.settle = original_settle
                delivered_receipts = [r for r in receipts if r[1]]
                failed_receipts = [r for r in receipts if not r[1]]
                check(
                    "streamed mid-body drop settles failed, never early delivered",
                    not delivered_receipts and len(failed_receipts) == 1,
                    f"receipts={receipts!r}",
                    passed,
                )
        else:
            LOG.info(
                "receipt check skipped: negotiated protocol %s has no continuation",
                getattr(tunnel_client, "_protocol_version", 0),
            )

        # ── V3 continuation surgery (execd side, process level) ───────────
        # These checks exercise the reconnect half of the V3 contract:
        # pending_calls announcement, delivery by announced id across a
        # generation change, dead-call receipts, and the ack journal
        # replay.  The checkpoint/restore half (state inheritance, deadline
        # re-arm across the freeze) needs a real freeze and lives in the
        # live-stack probes (build/e2e/inference-wait/).
        if getattr(tunnel_client, "_protocol_version", 0) >= 3:
            registry = None
            for _ in range(STARTUP_RETRIES):
                registry = getattr(tunnel_client, "_iwp_calls", None)
                if registry is not None:
                    break
                time.sleep(STARTUP_SLEEP_SECONDS)
            if registry is None:
                check(
                    "continuation registry appeared",
                    False,
                    "CallRegistry never appeared under IWP",
                    passed,
                )
            else:
                receipts: list = []
                original_settle = registry.settle

                def recording_settle(call_id, delivered, **kwargs):
                    receipts.append((call_id, delivered))
                    return original_settle(call_id, delivered, **kwargs)

                registry.settle = recording_settle
                # Connection: close: the harness reads until EOF; without it
                # the execd keeps the connection alive after the response
                # and the EOF wait below would time out on success.
                inference_post = (
                    b"POST /v1/chat/completions HTTP/1.1\r\n"
                    b"Host: local\r\n"
                    b"Connection: close\r\n"
                    b"Content-Type: application/json\r\n"
                    b"Content-Length: %d\r\n\r\n" % len(INFERENCE_PAYLOAD)
                    + INFERENCE_PAYLOAD
                )
                try:
                    # E3a: the call is pending when the tunnel drops; the
                    # reconnected pair must deliver by the announced id and
                    # settle DELIVERED at body write-back completion.
                    InteropHandler.inference_release.clear()
                    receipts.clear()
                    sock_a = socket.create_connection(
                        ("127.0.0.1", http_port), timeout=10
                    )
                    sock_a.settimeout(20)
                    sock_a.sendall(inference_post)
                    deadline = time.time() + 5
                    while time.time() < deadline and len(tunnel_client._iwp_calls) < 1:
                        time.sleep(0.05)
                    check(
                        "v3 inference call registered",
                        len(tunnel_client._iwp_calls) >= 1,
                        f"records={len(tunnel_client._iwp_calls)}",
                        passed,
                    )
                    # The journal replay at the reconnect re-settles every
                    # prior call's receipt; later waits must match THIS call.
                    records_snapshot = list(tunnel_client._iwp_calls._records)
                    call_id_a = records_snapshot[0] if records_snapshot else None
                    tunnel_client.reconnect()
                    deadline = time.time() + 10
                    while time.time() < deadline and not tunnel_client._connected.is_set():
                        time.sleep(0.05)
                    InteropHandler.inference_release.set()
                    received = bytearray()
                    try:
                        while True:
                            chunk = sock_a.recv(65536)
                            if not chunk:
                                break
                            received.extend(chunk)
                    except socket.timeout:
                        LOG.info(
                            "v3 delivery diagnostics: records=%d metrics=%s",
                            len(tunnel_client._iwp_calls),
                            dict(sorted(tunnel_client._iwp_metrics.snapshot().items())),
                        )
                        rs = tunnel_client._resume_state
                        if rs is not None:
                            def _chain(task):
                                if task.done():
                                    return "DONE %r" % (
                                        "cancelled" if task.cancelled() else task.exception(),
                                    )
                                frame = task.get_coro().cr_frame
                                parts = []
                                while frame is not None:
                                    parts.append(
                                        "%s:%s" % (frame.f_code.co_name, frame.f_lineno)
                                    )
                                    frame = frame.f_back
                                return " <- ".join(parts) or "no-frames"

                            LOG.info("v3 inflight: %s", {
                                rid[:8]: _chain(t) for rid, t in rs["inflight"].items()
                            })
                            LOG.info("v3 response_credits: %s", {
                                rid[:8]: {
                                    "ready": st["ready"].is_set(),
                                    "credits": st["credits"].qsize(),
                                    "next_offset": st["next_offset"],
                                    "emitted": st["emitted"],
                                    "ended": st.get("ended"),
                                }
                                for rid, st in rs["response_credits"].items()
                            })
                            LOG.info(
                                "v3 tasks: %s http_tasks: %s receipts: %r",
                                [_chain(t) for t in rs["tasks"]],
                                [_chain(t) for t in rs["http_tasks"]],
                                receipts,
                            )
                        raise
                    sock_a.close()
                    head, _, resp_body = bytes(received).partition(b"\r\n\r\n")
                    status_a = int(head.split(b"\r\n")[0].split()[1])
                    resp_body = dechunk(resp_body)
                    check(
                        "v3 reconnect delivers pending call by announced id",
                        status_a == 200 and resp_body == InteropHandler.inference_body,
                        f"status={status_a} body={resp_body!r}",
                        passed,
                    )
                    deadline = time.time() + 8
                    while time.time() < deadline and not any(
                        r[0] == call_id_a for r in receipts
                    ):
                        time.sleep(0.1)
                    delivered_receipts = [
                        r for r in receipts if r[0] == call_id_a and r[1]
                    ]
                    failed_receipts = [
                        r for r in receipts if r[0] == call_id_a and not r[1]
                    ]
                    check(
                        "v3 delivered receipt lands once at write-back",
                        len(delivered_receipts) == 1 and not failed_receipts,
                        f"call_id_a={call_id_a!r} receipts={receipts!r}",
                        passed,
                    )

                    # E3b: the ack journal replays unacknowledged receipts
                    # on the next connection; the SDK settle must absorb
                    # the duplicate idempotently and stay healthy.
                    receipts.clear()
                    tunnel_client.reconnect()
                    deadline = time.time() + 10
                    while time.time() < deadline and not tunnel_client._connected.is_set():
                        time.sleep(0.05)
                    deadline = time.time() + 8
                    while time.time() < deadline and not any(
                        r[0] == call_id_a for r in receipts
                    ):
                        time.sleep(0.1)
                    check(
                        "v3 ack journal replays after reconnect",
                        call_id_a is not None
                        and any(r[0] == call_id_a and r[1] for r in receipts),
                        f"call_id_a={call_id_a!r} receipts={receipts!r}",
                        passed,
                    )
                    status_p, _, probe_body = raw_request(
                        http_port,
                        b"GET /probe HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n",
                    )
                    check(
                        "v3 client healthy after journal replay",
                        status_p == 200 and probe_body == b"UPSTREAM-OK:/probe",
                        f"status={status_p} body={probe_body!r}",
                        passed,
                    )

                    # E3c: a harness connection that dies while its call is
                    # still pending must settle exactly one FAILED receipt
                    # (dead-call report), never a delivered one.
                    InteropHandler.inference_release.clear()
                    receipts.clear()
                    sock_b = socket.create_connection(
                        ("127.0.0.1", http_port), timeout=10
                    )
                    sock_b.sendall(inference_post)
                    deadline = time.time() + 5
                    while time.time() < deadline and len(tunnel_client._iwp_calls) < 1:
                        time.sleep(0.05)
                    records_snapshot = list(tunnel_client._iwp_calls._records)
                    call_id_b = records_snapshot[0] if records_snapshot else None
                    sock_b.close()
                    deadline = time.time() + 8
                    while time.time() < deadline and not any(
                        r[0] == call_id_b for r in receipts
                    ):
                        time.sleep(0.1)
                    failed_receipts = [
                        r for r in receipts if r[0] == call_id_b and not r[1]
                    ]
                    delivered_receipts = [
                        r for r in receipts if r[0] == call_id_b and r[1]
                    ]
                    check(
                        "v3 dead harness wait settles failed receipt",
                        len(failed_receipts) == 1 and not delivered_receipts,
                        f"call_id_b={call_id_b!r} receipts={receipts!r}",
                        passed,
                    )
                finally:
                    registry.settle = original_settle
                    InteropHandler.inference_release.set()
    finally:
        if tunnel_client is not None:
            tunnel_client.stop()
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
        upstream.shutdown()
        upstream.server_close()

    LOG.info("INTEROP RESULT pass=%s", len(passed))


if __name__ == "__main__":
    main()
