"""Public file streams preserve delivered bytes, backpressure and cleanup."""

import json
import threading
from types import SimpleNamespace

import httpx
import pytest

from adx_environment import ConnectionConfig, _transport
from adx_environment._transport import EnvironmentError as SDKEnvironmentError
from adx_environment.filesystem import Filesystem


class Body(httpx.SyncByteStream):
    def __init__(self, chunks, error=None):
        self.chunks = chunks
        self.error = error
        self.reads = 0
        self.closed = False

    def __iter__(self):
        for chunk in self.chunks:
            self.reads += 1
            yield chunk
        if self.error is not None:
            raise self.error

    def close(self):
        self.closed = True


@pytest.fixture(name="files_for")
def file_clients(monkeypatch):
    clients = []
    monkeypatch.setenv("ADX_RESUME_MAX_RETRIES", "1")
    monkeypatch.delenv("ADX_DIRECT_DOWNLOAD_TIMEOUT", raising=False)
    monkeypatch.delenv("ADX_DIRECT_DOWNLOAD_IDLE_TIMEOUT", raising=False)

    def create(download, size, entry_type="file"):
        def handle(request):
            if request.url.path.endswith("/invoke"):
                assert json.loads(request.content)["action"] == "file.stat"
                return httpx.Response(200, json={
                    "name": "data", "path": "/data", "type": entry_type,
                    "size": size, "permissions": "600", "modified_time": 0,
                })
            assert dict(request.url.params) == {"path": "/data", "type": "file"}
            assert request.headers["accept-encoding"] == "identity"
            assert request.headers["x-adx-request-id"]
            return download(request)

        client = httpx.Client(transport=httpx.MockTransport(handle))
        clients.append(client)
        monkeypatch.setattr(_transport, "acquire_shared_http_client", lambda *_: client)
        native = _transport.EnvironmentClient(connection=ConnectionConfig(server_address="ingress", token="test"))
        return Filesystem(native, "environment")

    yield create
    for client in clients:
        client.close()


@pytest.mark.parametrize("data", [b"", b"x"], ids=["empty", "one-byte"])
def test_stream_handles_small_file_boundaries(files_for, data):
    body = Body([data])
    files = files_for(lambda _: httpx.Response(200, stream=body), len(data))
    with files.stream_file("/data") as stream:
        assert list(stream) == ([data] if data else [])
    assert body.closed
    assert stream.closed
    assert stream.completed


@pytest.mark.parametrize("started", [False, True], ids=["before-read", "after-first-chunk"])
def test_stream_reads_on_demand_and_closes_without_disk(files_for, monkeypatch, started):
    body = Body([b"abcd", b"efgh"])
    calls = []

    def download(request):
        calls.append(request)
        return httpx.Response(200, stream=body)

    files = files_for(download, 8)

    def no_file(*_args, **_kwargs):
        raise AssertionError("stream must not open a local file")

    monkeypatch.setattr("builtins.open", no_file)
    stream = files.stream_file("/data", chunk_size=4)
    assert calls == []
    assert not stream.completed
    if started:
        assert next(stream) == b"abcd"
        assert body.reads == 1
    stream.close()
    stream.close()
    assert stream.closed
    assert not stream.completed
    assert body.closed == started
    assert len(calls) == int(started)
    assert list(stream) == []


@pytest.mark.parametrize("complete_retry", [True, False], ids=["recovered", "exhausted"])
def test_short_response_resumes_from_delivered_bytes(files_for, complete_retry):
    calls = []

    def download(request):
        calls.append(request.headers.get("range"))
        if len(calls) == 1:
            return httpx.Response(200, stream=Body([b"abcdef"]))
        tail = b"gh" if complete_retry else b"g"
        return httpx.Response(206, headers={"Content-Range": "bytes 6-7/8"}, stream=Body([tail]))

    files = files_for(download, 8)
    with files.stream_file("/data", chunk_size=4) as stream:
        assert next(stream) == b"abcd"
        assert next(stream) == b"ef"
        if complete_retry:
            assert b"".join(stream) == b"gh"
        else:
            assert next(stream) == b"g"
            with pytest.raises(SDKEnvironmentError) as failure:
                next(stream)
            assert failure.value.code == "INVALID_DOWNLOAD_RESPONSE"
    assert calls == [None, "bytes=6-"]


@pytest.mark.parametrize("entry_type", ["file", "symlink"])
def test_final_bytes_with_late_transport_error_need_known_size(files_for, entry_type):
    calls = []

    def download(request):
        calls.append(request.headers.get("range"))
        if len(calls) == 1:
            return httpx.Response(200, stream=Body([b"abcd"], httpx.RemoteProtocolError("missing final chunk")))
        return httpx.Response(416, json={"message": "range is past EOF"})

    with files_for(download, 4, entry_type).stream_file("/data", chunk_size=4) as stream:
        assert next(stream) == b"abcd"
        if entry_type == "file":
            assert list(stream) == []
            assert stream.completed
            assert calls == [None]
        else:
            with pytest.raises(_transport.EnvironmentHTTPError) as failure:
                next(stream)
            assert failure.value.status_code == 416
            assert not stream.completed
            assert calls == [None, "bytes=4-"]


@pytest.mark.parametrize("status,headers,body", [
    (200, {}, b"abcdefgh"),
    (206, {"Content-Range": "bytes 0-7/8"}, b"abcdefgh"),
    (206, {"Content-Range": "bytes 4-7/8", "Content-Encoding": "gzip"}, b"efgh"),
])
def test_invalid_resume_never_replays_or_delivers_bad_response(files_for, status, headers, body):
    requests = []

    def download(request):
        requests.append(request)
        if len(requests) == 1:
            return httpx.Response(200, stream=Body([b"abcd"], httpx.ReadError("reset")))
        return httpx.Response(status, headers=headers, stream=Body([body]))

    with files_for(download, 8).stream_file("/data", chunk_size=4) as stream:
        assert next(stream) == b"abcd"
        with pytest.raises(SDKEnvironmentError) as failure:
            next(stream)
    assert failure.value.code == "INVALID_DOWNLOAD_RESPONSE"
    assert len(requests) == 2


def test_excess_bytes_are_rejected_before_delivery(files_for):
    body = Body([b"abcd", b"efgh"])
    with files_for(lambda _: httpx.Response(200, stream=body), 6).stream_file("/data", chunk_size=4) as stream:
        assert next(stream) == b"abcd"
        with pytest.raises(SDKEnvironmentError, match="exceed"):
            next(stream)
    assert body.closed
    assert not stream.completed


@pytest.mark.parametrize("retries", [1, 2], ids=["exhausted", "recovered"])
def test_gateway_retry_shares_budget_with_idle_timeout(files_for, monkeypatch, retries):
    monkeypatch.setenv("ADX_RESUME_MAX_RETRIES", str(retries))
    calls = []

    def download(request):
        calls.append(request.headers.get("range"))
        if len(calls) == 1:
            return httpx.Response(200, stream=Body([b"abcd"], httpx.ReadTimeout("idle")))
        if len(calls) == 2:
            return httpx.Response(503, headers={"Retry-After": "0"}, json={"error": {
                "code": "GATEWAY_TRANSIENT", "requestId": "gateway-request", "message": "busy",
            }})
        return httpx.Response(206, headers={"Content-Range": "bytes 4-7/8"}, content=b"efgh")

    with files_for(download, 8).stream_file("/data", chunk_size=4) as stream:
        assert next(stream) == b"abcd"
        if retries == 1:
            with pytest.raises(_transport.EnvironmentHTTPError) as failure:
                next(stream)
            assert failure.value.status_code == 503
            assert failure.value.code == "GATEWAY_TRANSIENT"
            assert failure.value.request_id == "gateway-request"
        else:
            assert b"".join(stream) == b"efgh"
    assert calls == [None] + ["bytes=4-"] * retries


def test_deadline_includes_consumer_backpressure(files_for, monkeypatch):
    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(_transport.time, "monotonic", lambda: clock.now)
    body = Body([b"abcd", b"efgh"])
    files = files_for(lambda _: httpx.Response(200, stream=body), 8)
    with files.stream_file("/data", chunk_size=4, timeout=5) as stream:
        assert next(stream) == b"abcd"
        clock.now = 6
        with pytest.raises(SDKEnvironmentError) as failure:
            next(stream)
    assert failure.value.code == "DOWNLOAD_TIMEOUT"
    assert body.reads == 1
    assert body.closed


def test_slow_trickle_checks_deadline_before_filling_output_chunk(files_for, monkeypatch):
    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(_transport.time, "monotonic", lambda: clock.now)

    class SlowBody(Body):
        def __iter__(self):
            for chunk in self.chunks:
                clock.now += 2
                yield chunk

    body = SlowBody([b"a", b"b", b"c", b"d"])
    with files_for(lambda _: httpx.Response(200, stream=body), 4).stream_file("/data", timeout=3) as stream:
        assert next(stream) == b"a"
        with pytest.raises(SDKEnvironmentError) as failure:
            next(stream)
    assert failure.value.code == "DOWNLOAD_TIMEOUT"
    assert body.closed


def test_metadata_timeout_uses_download_error_code(monkeypatch):
    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(_transport.time, "monotonic", lambda: clock.now)

    def invoke(_sid, _action, _args, **_kwargs):
        clock.now = 5
        raise SDKEnvironmentError("invoke transport failed") from httpx.ReadTimeout("idle")

    client = SimpleNamespace(direct_enabled=True, invoke=invoke)
    with Filesystem(client, "environment").stream_file("/data", timeout=3) as stream:
        with pytest.raises(SDKEnvironmentError) as failure:
            next(stream)
    assert failure.value.code == "DOWNLOAD_TIMEOUT"


def test_close_while_reader_is_active_does_not_close_running_generator(files_for):
    reading = threading.Event()
    released = threading.Event()
    results = []

    class BlockedBody(Body):
        def __iter__(self):
            yield b"abcd"
            reading.set()
            assert released.wait(3)
            raise httpx.ReadError("closed")

        def close(self):
            super().close()
            released.set()

    body = BlockedBody([])
    stream = files_for(lambda _: httpx.Response(200, stream=body), 8).stream_file("/data", chunk_size=4)
    assert next(stream) == b"abcd"

    def consume():
        try:
            results.append(next(stream, None))
        except Exception as error:
            results.append(error)

    reader = threading.Thread(target=consume)
    reader.start()
    try:
        assert reading.wait(3)
        stream.close()
    finally:
        released.set()
        reader.join(3)
    assert not reader.is_alive()
    assert results == [None]
    assert body.closed
    assert not stream.completed


@pytest.mark.parametrize("entry_type,chunk_size,error", [
    ("dir", 4096, IsADirectoryError),
    ("file", 0, ValueError),
])
def test_invalid_stream_request_is_rejected_before_download(files_for, entry_type, chunk_size, error):
    def unexpected(_request):
        raise AssertionError("invalid request reached download")

    with pytest.raises(error):
        with files_for(unexpected, 4096, entry_type).stream_file("/data", chunk_size=chunk_size) as stream:
            next(stream)


def test_rpc_fallback_requests_bounded_chunks_without_disk():
    calls = []
    data = b"abcdefghij"

    def invoke(_sid, action, args, **kwargs):
        calls.append((action, args, kwargs))
        if action == "file.stat":
            return {"name": "data", "path": "/data", "type": "file", "size": len(data),
                    "permissions": "600", "modified_time": 0}
        assert action == "file.read_chunk"
        chunk = data[args["offset"]:args["offset"] + args["limit"]]
        return {"data": chunk.hex(), "bytes_read": len(chunk), "eof": args["offset"] + len(chunk) == len(data)}

    client = SimpleNamespace(direct_enabled=False, invoke=invoke)
    with Filesystem(client, "environment").stream_file("/data", chunk_size=3, timeout=12) as stream:
        assert list(stream) == [b"abc", b"def", b"ghi", b"j"]
    assert stream.completed
    assert all(args["limit"] <= 3 for action, args, _ in calls if action == "file.read_chunk")
    assert all(kwargs["_deadline"] is not None for _, _, kwargs in calls)
