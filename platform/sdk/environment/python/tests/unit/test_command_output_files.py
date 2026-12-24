"""Large command results are hydrated without replaying command execution."""
import asyncio
import threading
from contextlib import contextmanager
from unittest.mock import Mock

import pytest
from adx_environment.commands import CommandHandle, Commands
from adx_environment._transport import EnvironmentError
from adx_environment._file_stream import FileStream


def response():
    return {
        "command_id": "cmd-files", "status": "SUCCEEDED", "exit_code": 0,
        "stdout": "preview", "stderr": "", "stdout_truncated": True, "truncated": True,
        "output_complete": True, "stdout_end_reason": "eof", "stderr_end_reason": "eof",
        "stdout_file": {"path": "/tmp/output", "size": 5, "expires_at_ms": 2000000000000},
    }


@pytest.mark.parametrize("route", ["direct", "default", "wait", "wait_async"])
def test_large_output_download_preserves_utf8_across_chunks(monkeypatch, route):
    client = Mock(_connection=None)
    snapshot = response()
    client.invoke.side_effect = lambda _sid, action, *_args, **_kwargs: (
        {"protocol_version": 1, "capabilities": ["stable-command-id", "recoverable-command-result",
                                                 "multiplexed-command-watch"]}
        if action == "process.capabilities" else snapshot
    )
    @contextmanager
    def stream(_self, path):
        assert path == "/tmp/output"
        yield iter([b"a\xe4", b"\xb8\xadb"])
    monkeypatch.setattr("adx_environment.filesystem.Filesystem.stream_file", stream)
    commands = Commands(client, "env")
    if route == "direct":
        result = commands.run("command", timeout=10)
    elif route == "default":
        result = commands.run("command")
    else:
        handle = CommandHandle("cmd-files", client, "env")
        result = asyncio.run(handle.wait_async(1)) if route == "wait_async" else handle.wait(1)
    assert result.stdout == "a中b"
    assert not result.stdout_truncated and not result.truncated
    assert result.stdout_file.path == "/tmp/output"
    starts = [call for call in client.invoke.call_args_list if call.args[1] in ("process.exec", "process.start")]
    assert len(starts) == (1 if route in ("direct", "default") else 0)


def test_caller_can_keep_reference_without_download(monkeypatch):
    client = Mock(_connection=None)
    client.invoke.return_value = response()
    stream = Mock(side_effect=AssertionError("must not download"))
    monkeypatch.setattr("adx_environment.filesystem.Filesystem.stream_file", stream)
    result = Commands(client, "env").run("command", timeout=10, download_output=False)
    assert result.stdout == "preview" and result.stdout_truncated
    assert result.stdout_file.size == 5
    stream.assert_not_called()


@pytest.mark.parametrize("failure", ["short", "read_error"])
def test_failed_download_raises_without_resubmitting(monkeypatch, failure):
    client = Mock(_connection=None)
    client.invoke.return_value = response()
    @contextmanager
    def stream(_self, _path):
        if failure == "read_error":
            raise OSError("read failed")
        yield iter([b"ab"])
    monkeypatch.setattr("adx_environment.filesystem.Filesystem.stream_file", stream)
    with pytest.raises(EnvironmentError) as raised:
        Commands(client, "env").run("command", timeout=10)
    assert raised.value.code == "COMMAND_OUTPUT_DOWNLOAD_FAILED"
    client.invoke.assert_called_once()


def test_capture_error_is_not_a_successful_empty_result():
    client = Mock(_connection=None)
    client.invoke.return_value = {**response(), "error_code": "COMMAND_OUTPUT_CAPTURE_FAILED",
                                  "error_message": "No space left on device"}
    with pytest.raises(EnvironmentError, match="No space left"):
        Commands(client, "env").run("command", timeout=10)


@pytest.mark.parametrize("cancel_before_registration", [False, True])
@pytest.mark.parametrize("connection", [None, object()], ids=["rest", "watch"])
def test_async_cancellation_closes_download_and_stops_consumption(monkeypatch, cancel_before_registration, connection):
    started = threading.Event()
    release = threading.Event()
    consumed = []
    client = Mock(_connection=connection)
    client.invoke.return_value = response()

    def source(_stream):
        started.set()
        assert release.wait(2)
        yield b"a"
        consumed.append("continued")
        yield b"bcde"

    stream = FileStream(source)

    def open_stream(_self, _path):
        if cancel_before_registration:
            started.set()
            assert release.wait(2)
        return stream

    monkeypatch.setattr("adx_environment.filesystem.Filesystem.stream_file", open_stream)

    async def cancel_download():
        async def wait_started():
            while not started.is_set():
                await asyncio.sleep(0.005)

        task = asyncio.create_task(CommandHandle("cmd-files", client, "env").wait_async())
        try:
            await asyncio.wait_for(wait_started(), timeout=2)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            if not cancel_before_registration:
                assert stream.closed
        finally:
            release.set()

    asyncio.run(cancel_download())
    assert stream.closed
    assert consumed == []
