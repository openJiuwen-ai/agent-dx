"""Command wait and kill results preserve recoverable runtime semantics."""

import asyncio
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call as mock_call

import httpx
import pytest
from adx_environment import _command_watch, _http_pool, commands
from adx_environment._http_pool import EnvironmentClientClosedError
from adx_environment._transport import EnvironmentClient, EnvironmentError, EnvironmentHTTPError
from adx_environment.commands import CommandHandle, Commands, CommandWaitTimeout
from adx_environment.types import CommandResult, CommandStatus


@pytest.fixture(name="clock")
def command_clock(monkeypatch):
    state = SimpleNamespace(now=0.0, sleeps=[])

    def sleep(delay):
        state.sleeps.append(delay)
        state.now += delay

    monkeypatch.setattr(commands, "time", SimpleNamespace(monotonic=lambda: state.now, sleep=sleep))
    return state


@pytest.mark.parametrize(
    "options,expected_timeout",
    [
        ({}, None),
        ({"timeout": None}, None),
        ({"timeout": 60}, 60),
        ({"timeout": 2}, 2),
        ({"timeout": 0}, 0),
    ],
)
def test_background_execution_deadline_is_explicit(options, expected_timeout):
    client = Mock(spec=EnvironmentClient)
    client.invoke.side_effect = [
        {
            "protocol_version": 1,
            "capabilities": [
                "stable-command-id",
                "recoverable-command-result",
                "multiplexed-command-watch",
            ],
        },
        {"pid": 42},
    ]
    result = Commands(client, "environment").run(
        "sleep 120",
        background=True,
        command_id="cmd-deadline",
        **options,
    )
    assert result.command_id == "cmd-deadline"
    call = client.invoke.call_args
    assert call.args[:2] == ("environment", "process.start")
    request = call.args[2]
    assert request["command_id"] == "cmd-deadline"
    if expected_timeout is None:
        assert "timeout" not in request
    else:
        assert request["timeout"] == expected_timeout


@pytest.mark.parametrize("options,expected_timeout", [({}, 60), ({"timeout": 90}, 90)])
def test_foreground_default_deadline_is_preserved(monkeypatch, options, expected_timeout):
    collection = Commands(Mock(spec=EnvironmentClient), "environment")
    poll = Mock(return_value=CommandResult("done", "", 0))
    monkeypatch.setattr(collection, "_run_with_poll", poll)
    collection.run("sleep 120", **options)
    poll.assert_called_once_with("sleep 120", None, None, expected_timeout)


@pytest.fixture(name="running")
def running_command(monkeypatch):
    handle = Mock(spec=CommandHandle)
    handle.id = "cmd-42"
    collection = Commands(Mock(spec=EnvironmentClient), "environment")
    monkeypatch.setattr(collection, "run", Mock(return_value=handle))
    return collection, handle


def test_long_command_client_closed_exits_without_retry_or_kill(clock, running, caplog):
    collection, handle = running
    error = EnvironmentClientClosedError("client closed")
    handle.wait.side_effect = error
    with pytest.raises(EnvironmentClientClosedError) as raised:
        collection._run_with_poll("sleep 60", None, None, 60)
    assert raised.value is error
    assert handle.wait.call_count == 1
    handle.kill.assert_not_called()
    assert clock.sleeps == []
    assert "command wait failed" not in caplog.text


@pytest.mark.parametrize(
    "error",
    [
        httpx.ReadTimeout("timeout"),
        httpx.ConnectError("reset"),
        EnvironmentError("gateway unavailable", retry="after_backoff"),
        EnvironmentHTTPError(
            504, {"error": {"outcome": "unknown"}}, "processing deadline", code="PROCESSING_DEADLINE_EXCEEDED",
            retry="never", outcome="unknown", request_forwarded=True,
        ),
    ],
)
def test_wait_error_retries_then_returns_result(clock, running, error):
    collection, handle = running
    expected = CommandResult("done", "", 0)
    handle.wait.side_effect = [error, expected]
    assert collection._run_with_poll("sleep 60", None, None, 60) is expected
    assert handle.wait.call_count == 2
    assert clock.sleeps == [1]
    handle.kill.assert_not_called()


@pytest.mark.parametrize(
    "error",
    [
        EnvironmentError("environment exited", code="ENVIRONMENT_EXITED", retry="never", request_id="req-1"),
        EnvironmentError("environment exited", code="ENVIRONMENT_EXITED", retry="after_backoff", request_id="req-3"),
        EnvironmentHTTPError(409, {}, "scheduling failed", code="SCHEDULE_FAILED", retry="never"),
        EnvironmentHTTPError(403, {}, "forbidden", request_id="req-2"),
        EnvironmentHTTPError(504, {}, "gateway timeout", retry="never", outcome="unknown"),
        EnvironmentHTTPError(
            504, {"error": {"outcome": "terminal"}}, "terminal", code="PROCESSING_DEADLINE_EXCEEDED",
            retry="never", outcome="terminal", request_forwarded=True,
        ),
        EnvironmentHTTPError(500, {}, "server error", code="PROCESSING_DEADLINE_EXCEEDED", retry="never"),
        RuntimeError("unexpected response"),
        ValueError("bad data"),
    ],
)
def test_terminal_wait_error_is_not_retried_or_replaced(clock, running, error):
    collection, handle = running
    handle.wait.side_effect = error
    with pytest.raises(type(error)) as raised:
        collection._run_with_poll("sleep 60", None, None, 60)
    assert raised.value is error
    handle.wait.assert_called_once()
    handle.kill.assert_not_called()
    assert clock.sleeps == []


def test_persistent_failure_is_paced_within_deadline(clock, running):
    collection, handle = running

    def wait(_timeout):
        clock.now += 0.1
        raise httpx.ReadTimeout("request failed")

    handle.wait.side_effect = wait
    result = collection._run_with_poll("sleep 60", None, None, 3)
    assert result.status == CommandStatus.TIMED_OUT
    assert clock.now == pytest.approx(3)
    assert clock.sleeps == pytest.approx([1, 1, 0.7])
    assert handle.wait.call_count == 3
    handle.kill.assert_called_once_with()


def test_failure_after_deadline_does_not_delay(clock, running):
    collection, handle = running

    def wait(_timeout):
        clock.now += 3
        raise httpx.ReadTimeout("request failed")

    handle.wait.side_effect = wait
    result = collection._run_with_poll("sleep 60", None, None, 3)
    assert result.status == CommandStatus.TIMED_OUT
    assert clock.sleeps == []
    assert handle.wait.call_count == 1
    handle.kill.assert_called_once_with()


def test_wait_timeout_continues_waiting(clock, running):
    collection, handle = running
    expected = CommandResult("done", "", 0)
    handle.wait.side_effect = [
        CommandResult("", "", None, status=CommandStatus.RUNNING, error_code="WAIT_TIMEOUT"),
        expected,
    ]
    assert collection._run_with_poll("sleep 60", None, None, 60) is expected
    assert clock.sleeps == []
    handle.kill.assert_not_called()


def test_http_wait_timeout_returns_running_result():
    client = Mock(spec=EnvironmentClient)
    client._connection = None
    client.invoke.side_effect = [
        {"command_id": "cmd-42", "status": "running"},
        EnvironmentHTTPError(
            400,
            {"status": "running", "error_code": "WAIT_TIMEOUT", "error": "still running"},
            "still running",
        ),
    ]

    result = CommandHandle("cmd-42", client, "environment").wait(timeout=2)

    assert result.status == CommandStatus.RUNNING
    assert result.error_code == "WAIT_TIMEOUT"
    assert result.error_message == "still running"
    assert result.exit_code is None


def test_http_wait_timeout_body_is_normalized_when_transport_returns_it():
    client = Mock(spec=EnvironmentClient)
    client._connection = None
    client.invoke.side_effect = [
        {"command_id": "cmd-42", "status": "running"},
        {"status": "running", "error_code": "WAIT_TIMEOUT", "error": "still running"},
    ]
    result = CommandHandle("cmd-42", client, "environment").wait(timeout=2)
    assert result.status == CommandStatus.RUNNING
    assert result.error_code == "WAIT_TIMEOUT"
    assert result.error_message == "still running"


def test_watched_wait_timeout_returns_running_result(monkeypatch, clock):
    client = Mock(spec=EnvironmentClient)
    client._connection = object()
    client.invoke.return_value = {"command_id": "cmd-42", "status": "running"}
    manager = Mock()
    manager.wait.side_effect = CommandWaitTimeout("environment", "cmd-42", 2)
    monkeypatch.setattr(_command_watch, "manager_for", lambda _connection: manager)

    result = CommandHandle("cmd-42", client, "environment").wait(timeout=2)

    assert result.status == CommandStatus.RUNNING
    assert result.error_code == "WAIT_TIMEOUT"
    manager.wait.assert_called_once_with("environment", "cmd-42", 2)


def test_async_watched_wait_timeout_returns_running_result(monkeypatch, clock):
    client = Mock(spec=EnvironmentClient)
    client._connection = object()
    client.invoke.return_value = {"command_id": "cmd-42", "status": "running"}
    manager = Mock()
    manager.wait_async = AsyncMock(side_effect=CommandWaitTimeout("environment", "cmd-42", 2))
    monkeypatch.setattr(_command_watch, "manager_for", lambda _connection: manager)

    result = asyncio.run(CommandHandle("cmd-42", client, "environment").wait_async(timeout=2))

    assert result.status == CommandStatus.RUNNING
    assert result.error_code == "WAIT_TIMEOUT"
    manager.wait_async.assert_awaited_once_with("environment", "cmd-42", 2)


@pytest.mark.parametrize("entry_point", ["handle", "collection"])
@pytest.mark.parametrize("status,code", [(404, "COMMAND_NOT_FOUND"), (400, "COMMAND_NOT_RUNNING")])
def test_kill_missing_or_finished_command_returns_false(entry_point, status, code):
    client = Mock(spec=EnvironmentClient)
    client.invoke.side_effect = EnvironmentHTTPError(status, {"error_code": code}, code)
    if entry_point == "handle":
        killed = CommandHandle("cmd-42", client, "environment").kill()
    else:
        killed = Commands(client, "environment").kill("cmd-42")
    assert killed is False


def test_kill_unexpected_runtime_failure_still_raises():
    client = Mock(spec=EnvironmentClient)
    client.invoke.side_effect = EnvironmentHTTPError(400, {"error_code": "SIGNAL_FAILED"}, "signal failed")
    with pytest.raises(EnvironmentHTTPError):
        CommandHandle("cmd-42", client, "environment").kill()


def test_kill_noop_body_returns_false_but_other_error_body_raises():
    client = Mock(spec=EnvironmentClient)
    client.invoke.return_value = {"killed": False, "error_code": "COMMAND_NOT_RUNNING", "error": "already finished"}
    handle = CommandHandle("cmd-42", client, "environment")
    assert handle.kill() is False

    client.invoke.return_value = {"killed": False, "error_code": "SIGNAL_FAILED", "error": "signal failed"}
    with pytest.raises(EnvironmentError, match="signal failed"):
        handle.kill()


@pytest.fixture(name="foreground")
def foreground_command(running, monkeypatch):
    collection, handle = running
    monkeypatch.setattr(commands, "_POLL_THRESHOLD", 2)

    def run():
        # Enter the real foreground path. The running fixture supplies the
        # handle for the nested background submission.
        return Commands.run(collection, "sleep 3", timeout=3)

    return run, handle


@pytest.fixture(name="final_read")
def final_status_read(running):
    _, handle = running
    client = SimpleNamespace(invoke=Mock(), _connection=object())
    handle.wait_for_final_result.side_effect = CommandHandle(handle.id, client, "environment").wait_for_final_result
    return client.invoke


def test_local_deadline_after_noop_kill_returns_authoritative_result(clock, foreground, final_read, monkeypatch):
    run, handle = foreground
    terminal = CommandResult("done", "", 0, status=CommandStatus.SUCCEEDED)

    def wait(timeout):
        clock.now += timeout
        return CommandResult("", "", None, status=CommandStatus.RUNNING, error_code="WAIT_TIMEOUT")

    def notify(_environment, _command, timeout):
        # Capture publishes just after the execution deadline.
        assert timeout == 10
        clock.now += 0.02

    monkeypatch.setattr(_command_watch, "manager_for", lambda _: SimpleNamespace(wait=notify))
    final_read.side_effect = [
        {"command_id": handle.id, "status": "RUNNING"},
        {"command_id": handle.id, "status": "SUCCEEDED", "exit_code": 0, "stdout": "done"},
    ]
    handle.wait.side_effect = wait
    handle.kill.return_value = False
    assert run() == terminal
    assert handle.method_calls == [mock_call.wait(3), mock_call.kill(), mock_call.wait_for_final_result()]
    read = mock_call("environment", "process.get", {"command_id": handle.id}, _deadline=13)
    assert final_read.call_args_list == [read, read]
    assert clock.now == pytest.approx(3.02)


@pytest.mark.parametrize(
    "terminal",
    [
        CommandResult("partial", "deadline exceeded", None, status=CommandStatus.TIMED_OUT),
        CommandResult("finished", "", 0, status=CommandStatus.SUCCEEDED),
    ],
)
def test_local_deadline_racing_remote_completion_returns_terminal_result(clock, foreground, terminal):
    run, handle = foreground

    def wait(timeout):
        clock.now += timeout
        raise TimeoutError("notification wait expired")

    handle.wait.side_effect = wait
    handle.wait_for_final_result.return_value = terminal
    handle.kill.side_effect = EnvironmentHTTPError(
        400,
        {"error_code": "COMMAND_NOT_RUNNING", "killed": False},
        "already terminal",
    )
    assert run() is terminal
    assert handle.method_calls == [mock_call.wait(3), mock_call.kill(), mock_call.wait_for_final_result()]


@pytest.mark.parametrize(("error", "elapsed"), [
    (EnvironmentHTTPError(403, {}, "forbidden", retry="never", request_id="denied"), 10),
    (EnvironmentError("exited", code="ENVIRONMENT_EXITED", outcome="terminal", retry="same_operation"), 10),
    (EnvironmentError("attempts exhausted", retry="same_operation", outcome="unknown", request_id="early"), 2),
])
def test_final_wait_preserves_nonretryable_and_early_failures(clock, foreground, final_read, error, elapsed):
    run, handle = foreground

    def wait(timeout):
        clock.now += timeout
        raise CommandWaitTimeout("environment", handle.id, timeout)

    def invoke(_environment, action, _args, **kwargs):
        assert action == "process.get"
        assert kwargs["_deadline"] == 13
        if elapsed == 10:
            clock.now += elapsed
        raise error

    final_read.side_effect = invoke
    handle.wait.side_effect = wait
    handle.kill.return_value = False
    with pytest.raises(EnvironmentError) as raised:
        run()
    assert raised.value is error
    assert clock.now == 3 + elapsed
    assert final_read.call_count == (1 if elapsed == 10 else 3)
    assert handle.method_calls == [mock_call.wait(3), mock_call.kill(), mock_call.wait_for_final_result()]


@pytest.mark.parametrize("code,payload", [(401, {}), (400, {"error_code": "INVALID_COMMAND_ID"})])
def test_local_deadline_preserves_other_kill_errors(clock, running, code, payload):
    collection, handle = running
    error = EnvironmentHTTPError(code, payload, "kill rejected")
    handle.kill.side_effect = error

    def wait(_timeout):
        clock.now += 3
        raise TimeoutError("notification wait expired")

    handle.wait.side_effect = wait
    with pytest.raises(EnvironmentHTTPError) as raised:
        collection._run_with_poll("sleep 3", None, None, 3)
    assert raised.value is error
    assert handle.wait.call_count == 1


@pytest.mark.parametrize("direct", [False, True])
def test_close_during_poll_stops_wait_thread_and_preserves_other_lease(monkeypatch, direct):
    entered = threading.Event()
    release = threading.Event()
    errors = []

    def handle(request):
        entered.set()
        assert release.wait(timeout=5)
        payload = {"status": "running"}
        if request.url.path.startswith("/api/"):
            payload = {"code": 200, "data": payload}
        return httpx.Response(200, json=payload)

    registry = _http_pool._SharedHTTPClientRegistry()
    monkeypatch.setattr(_http_pool, "_SHARED_HTTP_CLIENT_REGISTRY", registry)
    monkeypatch.setattr(
        _http_pool,
        "_new_http_client",
        lambda _verify: httpx.Client(transport=httpx.MockTransport(handle)),
    )
    client = EnvironmentClient(server="poll.example", token="first")
    other = EnvironmentClient(server="poll.example", token="second")
    client._direct_enabled = direct
    invoke = Mock(wraps=client.invoke)
    monkeypatch.setattr(client, "invoke", invoke)

    def wait():
        try:
            CommandHandle("cmd-42", SimpleNamespace(_connection=None, invoke=invoke), "environment", 42).wait(timeout=3)
        except Exception as exc:
            errors.append(exc)

    worker = threading.Thread(target=wait, daemon=True)
    worker.start()
    try:
        assert entered.wait(timeout=5)
        client.close()
        release.set()
        worker.join(timeout=5)
        assert not worker.is_alive()
        assert len(errors) == 1
        assert isinstance(errors[0], EnvironmentClientClosedError)
        assert isinstance(errors[0], RuntimeError)
        assert "EnvironmentClient.close()" in str(errors[0])
        assert [call.args[1] for call in invoke.call_args_list] == ["process.get", "process.wait"]
        assert other.invoke("other", "process.poll", {"pid": 43}) == {"status": "running"}
    finally:
        release.set()
        worker.join(timeout=5)
        client.close()
        other.close()
        registry.close_all()
