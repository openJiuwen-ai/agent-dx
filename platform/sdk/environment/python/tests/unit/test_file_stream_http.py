"""Exercise file streams through real sockets and the shared authenticated client."""

import hashlib
import json
import os
import threading
import time
import tracemalloc
from socketserver import ThreadingMixIn
from types import SimpleNamespace
from wsgiref.simple_server import WSGIRequestHandler, WSGIServer, make_server

import httpx
import pytest

from adx_environment import ConnectionConfig, _http_pool
from adx_environment._transport import EnvironmentClient
from adx_environment.filesystem import Filesystem


BLOCK = bytes(range(256)) * 256


class ThreadedServer(ThreadingMixIn, WSGIServer):
    daemon_threads = True


class QuietHandler(WSGIRequestHandler):
    def log_message(self, _format, *args):
        pass


@pytest.fixture(name="file_server")
def local_file_server(monkeypatch):
    state = SimpleNamespace(
        size=4 * len(BLOCK) + 17, requests=[], interrupt=False, block=False,
        blocked=threading.Event(), release=threading.Event(), clients=[],
    )

    def content(offset, length):
        remaining = length
        while remaining:
            start = offset % len(BLOCK)
            chunk = BLOCK[start:start + min(remaining, len(BLOCK) - start)]
            yield chunk
            offset += len(chunk)
            remaining -= len(chunk)
            if state.block:
                state.blocked.set()
                state.release.wait(5)

    def application(environ, start_response):
        assert environ["HTTP_X_AUTH"] == "test-token"
        assert environ["HTTP_AUTHORIZATION"] == "Bearer test-token"
        assert environ["HTTP_X_ADX_REQUEST_ID"]
        if environ["PATH_INFO"].endswith("/invoke"):
            request = json.loads(environ["wsgi.input"].read(int(environ["CONTENT_LENGTH"])))
            assert request["action"] == "file.stat"
            payload = json.dumps({
                "name": "data", "path": "/data", "type": "file", "size": state.size,
                "permissions": "600", "modified_time": 0,
            }).encode()
            start_response("200 OK", [("Content-Type", "application/json"), ("Content-Length", str(len(payload)))])
            return [payload]
        selected_range = environ.get("HTTP_RANGE")
        state.requests.append(selected_range)
        assert environ["HTTP_ACCEPT_ENCODING"] == "identity"
        offset = int(selected_range[6:-1]) if selected_range else 0
        length = state.size - offset
        headers = [("Content-Type", "application/octet-stream"), ("Content-Length", str(length))]
        if selected_range:
            headers.append(("Content-Range", f"bytes {offset}-{state.size - 1}/{state.size}"))
        start_response("206 Partial Content" if selected_range else "200 OK", headers)
        if state.interrupt and len(state.requests) == 1:
            length = len(BLOCK) + 117
        return content(offset, length)

    def http_client(_verify_tls):
        client = httpx.Client(trust_env=False, limits=httpx.Limits(max_connections=1), timeout=None)
        state.clients.append(client)
        return client

    monkeypatch.setattr(_http_pool, "_new_http_client", http_client)
    monkeypatch.setenv("ADX_DIRECT_DOWNLOAD_IDLE_TIMEOUT", "0.2")
    monkeypatch.setenv("ADX_RESUME_MAX_RETRIES", "1")
    with make_server("127.0.0.1", 0, application, ThreadedServer, QuietHandler) as server:
        serving = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        serving.start()
        client = EnvironmentClient(connection=ConnectionConfig(
            server_address=f"127.0.0.1:{server.server_port}", token="test-token", use_tls=False,
        ))
        try:
            yield Filesystem(client, "test-environment"), state
        finally:
            state.release.set()
            client.close()
            for http in state.clients:
                http.close()
            server.shutdown()
            serving.join(3)


def expected_digest(size):
    digest = hashlib.sha256()
    for _ in range(size // len(BLOCK)):
        digest.update(BLOCK)
    digest.update(BLOCK[:size % len(BLOCK)])
    return digest.digest()


def test_real_http_disconnect_resumes_exact_bytes(file_server):
    files, state = file_server
    state.interrupt = True
    with files.stream_file("/data", chunk_size=4096) as stream:
        chunks = list(stream)
    assert all(0 < len(chunk) <= 4096 for chunk in chunks)
    data = b"".join(chunks)
    assert hashlib.sha256(data).digest() == expected_digest(state.size)
    assert len(data) == state.size
    assert state.requests == [None, f"bytes={len(BLOCK) + 117}-"]


def test_real_http_close_during_blocked_read_releases_pool_slot(file_server):
    files, state = file_server
    state.block = True
    stream = files.stream_file("/data", chunk_size=len(BLOCK))
    # TCP may split the first server chunk into multiple chunks.
    received = 0
    while received < len(BLOCK):
        received += len(next(stream))
    results = []

    def consume():
        try:
            results.append(next(stream, None))
        except Exception as error:
            results.append(error)

    reader = threading.Thread(target=consume)
    reader.start()
    try:
        assert state.blocked.wait(3)
        started = time.monotonic()
        stream.close()
        reader.join(2)
        assert not reader.is_alive()
        assert time.monotonic() - started < 2
        assert results == [None]
        assert not stream.completed
        assert len(state.requests) == 1
        state.block = False
        state.release.set()
        # The shared client allows just one connection. A leaked response would
        # exhaust the pool and prevent this independent transfer.
        with files.stream_file("/data", timeout=2) as following:
            assert hashlib.sha256(b"".join(following)).digest() == expected_digest(state.size)
        assert following.completed
    finally:
        stream.close()
        state.release.set()
        reader.join(3)


def test_large_file_with_slow_consumer_has_bounded_python_memory(file_server):
    files, state = file_server
    state.size = int(os.environ.get("ADX_STREAM_TEST_BYTES", str(2 * 1024 * 1024 + 17)))
    digest = hashlib.sha256()
    received = 0
    peak = 0
    tracemalloc.start()
    try:
        with files.stream_file("/data", timeout=120) as stream:
            for chunk in stream:
                assert 0 < len(chunk) <= 262144
                digest.update(chunk)
                received += len(chunk)
                if received % (1024 * 1024) == 0:
                    time.sleep(0.001)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert received == state.size
    assert digest.digest() == expected_digest(state.size)
    assert peak < 16 * 1024 * 1024
