"""Explicit command waits refresh activity without extending command execution."""

import asyncio
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import Mock

import httpx
import pytest
from adx_environment import ConnectionConfig, _command_metrics, _command_watch, _transport, commands
from adx_environment._transport import EnvironmentError as SDKEnvironmentError
from adx_environment.commands import CommandHandle, Commands, CommandWaitTimeout
from adx_environment.types import CommandStatus


class IdleCommandService:
    """Model an idle window separately from a command's execution deadline."""

    def __init__(self, finishes_at=130):
        self.now = 0.0
        self.last_request = 0.0
        self.finishes_at = finishes_at
        self.actions = []
        self.waits = []
        self.invoke = self.request
        self.connection = object()

    @property
    def _connection(self):
        return self.connection

    def request(self, environment, action, args, **kwargs):
        self.actions.append((environment, action, args, kwargs))
        self.last_request = self.now
        if action == "process.capabilities":
            return {"protocol_version": 1, "capabilities": [
                "stable-command-id", "recoverable-command-result", "multiplexed-command-watch",
            ]}
        if action == "process.start":
            return {"pid": 42}
        assert action == "process.get"
        if self.now >= self.finishes_at:
            return {"command_id": "cmd-active", "status": "SUCCEEDED", "exit_code": 0, "stdout": "done"}
        return {"command_id": "cmd-active", "status": "RUNNING", "exit_code": None}

    def wait(self, environment, command, timeout):
        self.waits.append(timeout)
        duration = min(timeout if timeout is not None else 1000, self.finishes_at - self.now)
        if self.now + duration - self.last_request >= 60:
            raise RuntimeError("environment deleted while caller was waiting")
        self.now += duration
        if self.now < self.finishes_at:
            raise CommandWaitTimeout(environment, command, timeout)

    async def wait_async(self, environment, command, timeout):
        self.wait(environment, command, timeout)


@pytest.fixture(name="service")
def command_service(monkeypatch):
    backend = IdleCommandService()

    def advance(seconds):
        backend.now += seconds

    monkeypatch.setattr(commands, "time", SimpleNamespace(monotonic=lambda: backend.now, sleep=advance))
    monkeypatch.setattr(_command_watch, "manager_for", lambda _connection: backend)
    return backend


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("timeout", [None, 180])
def test_explicit_wait_outlives_idle_window_and_stops_activity_after_completion(service, asynchronous, timeout):
    handle = CommandHandle("cmd-active", service, "environment")
    result = asyncio.run(handle.wait_async(timeout)) if asynchronous else handle.wait(timeout)
    assert result.status == CommandStatus.SUCCEEDED
    assert result.stdout == "done"
    assert service.now == 130
    assert len(service.actions) > 2
    assert all(action == "process.get" for _, action, _, _ in service.actions)
    assert [options["_deadline"] for _, _, _, options in service.actions[1:]] == list(range(20, 141, 10))
    requests = len(service.actions)
    service.now += 61
    assert service.now - service.last_request > 60
    assert len(service.actions) == requests


@pytest.mark.parametrize("asynchronous", [False, True])
def test_wait_deadline_is_total_and_does_not_kill_or_resubmit(service, asynchronous):
    handle = CommandHandle("cmd-active", service, "environment")
    result = asyncio.run(handle.wait_async(25)) if asynchronous else handle.wait(25)
    assert result.status == CommandStatus.RUNNING
    assert result.error_code == "WAIT_TIMEOUT"
    assert result.exit_code is None
    assert service.now == 25
    assert all(action == "process.get" for _, action, _, _ in service.actions)


@pytest.mark.parametrize("asynchronous", [False, True])
def test_initial_registry_read_shares_the_wait_deadline(service, asynchronous):
    original = service.invoke

    def invoke(environment, action, args, **kwargs):
        assert kwargs.get("_deadline") == 8
        service.now += 6
        return original(environment, action, args, **kwargs)

    service.invoke = invoke
    handle = CommandHandle("cmd-active", service, "environment")
    result = asyncio.run(handle.wait_async(8)) if asynchronous else handle.wait(8)

    assert result.error_code == "WAIT_TIMEOUT"
    assert service.now == 8
    assert service.waits == [2]


@pytest.mark.parametrize("asynchronous", [False, True])
def test_initial_read_recovers_transient_failure_without_resubmitting_command(service, monkeypatch, asynchronous):
    attempts = []

    async def sleep(seconds):
        service.now += seconds

    def invoke(environment, action, args, **kwargs):
        attempts.append((action, args, kwargs.get("_deadline")))
        if len(attempts) == 1:
            raise httpx.ReadTimeout("response head did not arrive")
        return {"command_id": "cmd-active", "status": "SUCCEEDED", "exit_code": 0, "stdout": "done"}

    service.invoke = invoke
    monkeypatch.setattr(commands.asyncio, "sleep", sleep)
    handle = CommandHandle("cmd-active", service, "environment")
    result = asyncio.run(handle.wait_async(25)) if asynchronous else handle.wait(25)

    assert result.stdout == "done"
    assert result.status == CommandStatus.SUCCEEDED
    assert attempts == [
        ("process.get", {"command_id": "cmd-active"}, 10),
        ("process.get", {"command_id": "cmd-active"}, 11),
    ]
    assert service.waits == []


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize(("timeout", "consume_budget", "deadlines", "elapsed"), [
    pytest.param(300, False, [10, 11, 12], 2, id="attempt-limit"),
    pytest.param(12, True, [10, 12], 12, id="caller-deadline"),
    pytest.param(0, False, [10], 0, id="zero-wait"),
])
def test_initial_read_failure_respects_retry_limits(
    service, monkeypatch, asynchronous, timeout, consume_budget, deadlines, elapsed,
):
    attempts = []
    failure = httpx.ReadTimeout("response head did not arrive")

    async def sleep(seconds):
        service.now += seconds

    def invoke(_environment, action, args, **kwargs):
        assert (action, args) == ("process.get", {"command_id": "cmd-active"})
        attempts.append(kwargs["_deadline"])
        if consume_budget:
            service.now = kwargs["_deadline"]
        raise failure

    service.invoke = invoke
    monkeypatch.setattr(commands.asyncio, "sleep", sleep)
    handle = CommandHandle("cmd-active", service, "environment")
    with pytest.raises(httpx.ReadTimeout) as error:
        if asynchronous:
            asyncio.run(handle.wait_async(timeout))
        else:
            handle.wait(timeout)

    assert error.value is failure
    assert attempts == deadlines
    assert service.now == elapsed
    assert service.waits == []


def test_registry_read_retries_share_the_wait_deadline(service, direct_client, monkeypatch):
    requests = []

    def handler(request):
        requests.append(request)
        service.now = 0.5 if len(requests) == 1 else 2
        raise httpx.ReadTimeout("response delayed", request=request)

    monkeypatch.setattr(_transport, "_DIRECT_RETRY_BACKOFF_SECONDS", 0.125)
    with direct_client(handler) as client:
        with pytest.raises(SDKEnvironmentError) as raised:
            CommandHandle("cmd-active", client, "environment").wait(2)

    assert raised.value.code == "OUTCOME_UNKNOWN"
    assert [request.url.path for request in requests] == ["/direct/environment/invoke"] * 2
    assert requests[0].headers["X-ADX-Request-ID"] == requests[1].headers["X-ADX-Request-ID"]
    assert [r.headers["X-ADX-Processing-Timeout-Ms"] for r in requests] == ["2000", "1375"]
    assert [r.extensions["timeout"]["read"] for r in requests] == [2.0, 1.375]
    assert not service.waits


@pytest.fixture(name="direct_client")
def direct_command_client(service, monkeypatch):
    monkeypatch.setattr(_transport, "time", commands.time)

    @contextmanager
    def connect(handler):
        with httpx.Client(transport=httpx.MockTransport(handler)) as http:
            monkeypatch.setattr(_transport, "acquire_shared_http_client", lambda *_: http)
            connection = ConnectionConfig(server_address="ingress", token="test-token")
            yield _transport.EnvironmentClient(connection=connection)

    return connect


def processing_timeout(request, outcome="unknown"):
    detail = {
        "code": "PROCESSING_DEADLINE_EXCEEDED", "retry": "never",
        "requestForwarded": True, "requestId": request.headers["X-ADX-Request-ID"],
    }
    if outcome is not None:
        detail["outcome"] = outcome
    return httpx.Response(504, json={"error": detail})


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("outcome", ["terminal", "not_started", None])
@pytest.mark.parametrize("elapsed", [0, 2], ids=["budget-left", "deadline"])
def test_forwarded_504_requires_explicit_unknown_outcome(
    service, direct_client, monkeypatch, asynchronous, outcome, elapsed,
):
    requests = []

    def handler(request):
        requests.append(json.loads(request.content))
        service.now += elapsed
        return processing_timeout(request, outcome)

    monkeypatch.setattr(commands, "_POLL_RETRY_DELAY", 0)
    with direct_client(handler) as client:
        handle = CommandHandle("cmd-active", client, "environment")
        with pytest.raises(_transport.EnvironmentHTTPError) as raised:
            if asynchronous:
                asyncio.run(handle.wait_async(2))
            else:
                handle.wait(2)

    assert [req["action"] for req in requests] == ["process.get"]
    assert raised.value.status_code == 504
    assert raised.value.request_id == requests[0]["requestId"]
    assert raised.value.retry == "never"
    assert raised.value.outcome == "unknown"  # Normalized by direct transport.
    assert raised.value.payload["error"].get("outcome") == outcome
    assert not service.waits


@pytest.mark.parametrize(("final_read", "timeout_error"), [
    ("forwarded-504", None),
    ("periodic-504", None),
    ("periodic-timeout", httpx.ReadTimeout),
    ("still-pending", None),
    ("read-timeout", httpx.ReadTimeout),
    ("connect-timeout", httpx.ConnectTimeout),
    ("504-then-timeout", httpx.ReadTimeout),
])
def test_foreground_final_wait_requires_terminal_result(
    service, direct_client, monkeypatch, final_read, timeout_error,
):
    requests = []
    periodic = final_read.startswith("periodic-")
    if periodic:
        # Wake the final watch before its deadline so process.get runs again.
        service.finishes_at = 32

    def handler(request):
        body = json.loads(request.content)
        requests.append(body)
        action = body["action"]
        if action == "process.kill":
            assert service.now == 31
            return httpx.Response(400, json={"error_code": "COMMAND_NOT_RUNNING"})
        if action == "process.get" and 31 <= service.now < 41:
            remaining = 41 - service.now
            assert int(request.headers["X-ADX-Processing-Timeout-Ms"]) == remaining * 1000
            if final_read == "504-then-timeout" and service.now == 31:
                service.now += 1
                return processing_timeout(request)
            if periodic and service.now == 31:
                return httpx.Response(200, json={"command_id": body["args"]["command_id"], "status": "RUNNING"})
            if timeout_error is not None:
                service.now += remaining
                raise timeout_error("final status read timed out", request=request)
            if final_read in ("forwarded-504", "periodic-504"):
                service.now += remaining
                return processing_timeout(request)
        response = service.request("environment", action, body["args"])
        if action == "process.get":
            response["command_id"] = body["args"]["command_id"]
        return httpx.Response(200, json=response)

    monkeypatch.setattr(commands.random, "random", lambda: 0.5)
    with direct_client(handler) as client:
        collection = Commands(client, "environment")
        with pytest.raises(SDKEnvironmentError) as raised:
            collection.run("sleep 31", timeout=31)

        error = raised.value
        assert error.code == "COMMAND_STATE_UNAVAILABLE"
        assert error.retry == "same_operation" and error.outcome == "unknown"
        assert error.environment_id == "environment"
        assert service.now == 41
        actions = [req["action"] for req in requests]
        assert actions[:2] == ["process.capabilities", "process.start"]
        final_reads = 2 if periodic or final_read == "504-then-timeout" else 1
        assert actions[2:] == ["process.get"] * 4 + ["process.kill"] + ["process.get"] * final_reads
        assert error.operation_id == requests[1]["args"]["command_id"]
        assert all(req["args"]["command_id"] == error.operation_id for req in requests[1:])
        if final_read != "still-pending":
            assert error.request_id == requests[-1]["requestId"]
            assert isinstance(error.__cause__, SDKEnvironmentError)
            assert error.__cause__.request_id == error.request_id
        if final_read in ("forwarded-504", "periodic-504"):
            assert isinstance(error.__cause__, _transport.EnvironmentHTTPError)
            assert error.__cause__.status_code == 504
            assert error.__cause__.code == "PROCESSING_DEADLINE_EXCEEDED"
        if timeout_error is not None:
            assert isinstance(error.__cause__.__cause__, timeout_error)
        if final_reads == 2:
            assert requests[-2]["requestId"] != requests[-1]["requestId"]

        service.finishes_at = service.now
        result = collection.get(error.operation_id).wait(2)
        assert result.status == CommandStatus.SUCCEEDED and result.stdout == "done"
        assert [req["action"] for req in requests[len(actions):]] == ["process.get", "process.get"]


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("timeout", [2, 15])
def test_forwarded_timeout_only_rereads_existing_command_within_budget(
    service, direct_client, monkeypatch, asynchronous, timeout, caplog,
):
    requests = []

    async def sleep(seconds):
        service.now += seconds

    def handler(request):
        requests.append(json.loads(request.content))
        if len(requests) == 1:
            return httpx.Response(200, json={"command_id": "cmd-active", "status": "RUNNING", "stdout": "partial"})
        if len(requests) == 2:
            budget = min(timeout, 10)
            assert int(request.headers["X-ADX-Processing-Timeout-Ms"]) == budget * 1000
            service.now += budget
            return processing_timeout(request)
        return httpx.Response(200, json={
            "command_id": "cmd-active", "status": "SUCCEEDED", "exit_code": 0, "stdout": "done",
        })

    def wait(seconds):
        return asyncio.run(handle.wait_async(seconds)) if asynchronous else handle.wait(seconds)

    monkeypatch.setattr(commands.asyncio, "sleep", sleep)
    with direct_client(handler) as client:
        handle = CommandHandle("cmd-active", client, "environment")

        # A normal watch timeout, then a 504 on the next wait's first read.
        before = _command_metrics.snapshot()["command_wait_initial_504_total"]
        first = wait(2)
        assert first.error_code == "WAIT_TIMEOUT"
        assert first.stdout == "partial"
        result = wait(timeout)
        if timeout == 2:
            assert result.status == CommandStatus.RUNNING
            assert result.error_code == "WAIT_TIMEOUT"
            assert result.exit_code is None
            assert result.stdout == result.stderr == ""
            assert "PROCESSING_DEADLINE_EXCEEDED" in caplog.text
            assert requests[1]["requestId"] in caplog.text
            assert "cmd-active" in caplog.text
            assert len(requests) == 2
            assert service.now == 4
            result = wait(2)

    assert result.status == CommandStatus.SUCCEEDED
    assert result.exit_code == 0
    assert result.stdout == "done"
    assert _command_metrics.snapshot()["command_wait_initial_504_total"] - before == (1 if timeout == 2 else 0)
    assert service.now == (4 if timeout == 2 else 13)
    assert service.waits == [2]
    assert len(requests) == len({req["requestId"] for req in requests}) == 3
    assert all(req["action"] == "process.get" and req["args"] == {"command_id": "cmd-active"} for req in requests)


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize(("timeout", "code", "attempts"), [
    (0, "PROCESSING_DEADLINE_EXCEEDED", 1),
    (60, "PROCESSING_DEADLINE_EXCEEDED", 3),
    (2, "OTHER_TIMEOUT", 1),
])
def test_initial_504_preserves_one_shot_retry_exhaustion_and_other_errors(
    service, monkeypatch, asynchronous, timeout, code, attempts,
):
    error = _transport.EnvironmentHTTPError(
        504, {"error": {"outcome": "unknown"}}, "gateway timeout", code=code, request_id="failed-read",
        outcome="unknown", retry="never", request_forwarded=True,
    )

    def invoke(_environment, action, _args, **kwargs):
        assert action == "process.get"
        if timeout == 2:
            service.now = kwargs["_deadline"]
        raise error

    service.invoke = Mock(side_effect=invoke)
    monkeypatch.setattr(commands, "_POLL_RETRY_DELAY", 0)
    handle = CommandHandle("cmd-active", service, "environment")
    with pytest.raises(_transport.EnvironmentHTTPError) as raised:
        if asynchronous:
            asyncio.run(handle.wait_async(timeout))
        else:
            handle.wait(timeout)
    assert raised.value is error
    assert service.invoke.call_count == attempts
    assert not service.waits


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("remaining", [0.056, 2.105])
@pytest.mark.parametrize("forwarded_timeout", [False, True])
def test_periodic_read_deadline_returns_timeout_and_handle_can_wait_again(
    service, direct_client, monkeypatch, asynchronous, remaining, forwarded_timeout
):
    requests = []

    def notify(_environment, _command, _timeout):
        service.now = 60 - remaining

    def handler(request):
        requests.append(json.loads(request.content))
        if len(requests) == 2:
            assert request.extensions["timeout"]["read"] == pytest.approx(remaining)
            service.now = 60
            if forwarded_timeout:
                return processing_timeout(request)
            raise httpx.ReadTimeout("wait deadline reached during process.get", request=request)
        snapshot = {"command_id": "cmd-active", "status": "RUNNING", "stdout": "partial"}
        if len(requests) > 2:
            snapshot.update(status="SUCCEEDED", exit_code=0, stdout="done")
        return httpx.Response(200, json=snapshot)

    monkeypatch.setattr(service, "wait", notify)
    with direct_client(handler) as client:
        handle = CommandHandle("cmd-active", client, "environment")

        result = asyncio.run(handle.wait_async(60)) if asynchronous else handle.wait(60)

        assert result.status == CommandStatus.RUNNING
        assert result.error_code == "WAIT_TIMEOUT"
        assert result.exit_code is None
        assert result.stdout == "partial"
        assert service.now == 60
        assert len(requests) == 2

        completed = asyncio.run(handle.wait_async(60)) if asynchronous else handle.wait(60)

    assert completed.status == CommandStatus.SUCCEEDED
    assert completed.exit_code == 0
    assert completed.stdout == "done"
    assert len(requests) == 3
    assert all(request["action"] == "process.get" for request in requests)
    assert all(request["args"] == {"command_id": "cmd-active"} for request in requests)


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("error", [
    SDKEnvironmentError("environment exited", code="ENVIRONMENT_EXITED", retry="same_operation"),
    SDKEnvironmentError("environment OOM", code="ENVIRONMENT_OOM", retry="never", outcome="terminal"),
    SDKEnvironmentError("permission denied", code="PERMISSION_DENIED", retry="never"),
    RuntimeError("invalid command response"),
])
def test_periodic_read_error_at_deadline_preserves_nonretryable_failure(service, monkeypatch, asynchronous, error):
    original = service.invoke

    def notify(_environment, _command, _timeout):
        service.now = 59

    def invoke(environment, action, args, **kwargs):
        if service.now:
            service.now = 60
            raise error
        return original(environment, action, args, **kwargs)

    service.invoke = invoke
    monkeypatch.setattr(service, "wait", notify)
    handle = CommandHandle("cmd-active", service, "environment")
    with pytest.raises(type(error)) as raised:
        if asynchronous:
            asyncio.run(handle.wait_async(60))
        else:
            handle.wait(60)
    assert raised.value is error


@pytest.mark.parametrize("asynchronous", [False, True])
def test_expired_watch_notification_does_not_start_another_read(service, asynchronous):
    service.finishes_at = 8
    handle = CommandHandle("cmd-active", service, "environment")

    result = asyncio.run(handle.wait_async(8)) if asynchronous else handle.wait(8)

    assert result.error_code == "WAIT_TIMEOUT"
    assert len(service.actions) == 1


@pytest.mark.parametrize("asynchronous", [False, True])
def test_wait_zero_checks_status_once_without_watching(service, asynchronous):
    service.finishes_at = 0
    handle = CommandHandle("cmd-active", service, "environment")
    result = asyncio.run(handle.wait_async(0)) if asynchronous else handle.wait(0)

    assert result.status == CommandStatus.SUCCEEDED
    assert result.exit_code == 0
    assert [action for _, action, _, _ in service.actions] == ["process.get"]
    assert not service.waits


def test_background_submission_without_wait_does_not_start_activity_polling(service):
    handle = Commands(service, "environment").run("sleep 130", background=True, command_id="cmd-active")
    assert handle.id == "cmd-active"
    assert [action for _, action, _, _ in service.actions] == ["process.capabilities", "process.start"]
    assert not service.waits
    service.now = 61
    assert service.now - service.last_request > 60


def test_async_wait_cancellation_stops_local_wait_without_killing_command(monkeypatch):
    async def scenario():
        client = IdleCommandService()
        entered = asyncio.Event()

        async def wait_async(_environment, _command, _timeout):
            entered.set()
            await asyncio.Event().wait()

        manager = SimpleNamespace(wait_async=wait_async)
        monkeypatch.setattr(_command_watch, "manager_for", lambda _connection: manager)
        pending = asyncio.create_task(CommandHandle("cmd-active", client, "environment").wait_async())
        await entered.wait()
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending
        requests = len(client.actions)
        await asyncio.sleep(0)
        assert len(client.actions) == requests
        assert all(action == "process.get" for _, action, _, _ in client.actions)

    asyncio.run(scenario())


@pytest.mark.parametrize("during_poll", [False, True], ids=["initial-read", "poll-read"])
def test_async_wait_deadline_cancels_snapshot_queued_in_executor(monkeypatch, during_poll):
    async def scenario():
        client = IdleCommandService()
        handle = CommandHandle("cmd-active", client, "environment")
        loop = asyncio.get_running_loop()
        occupied = asyncio.Event()
        release = threading.Event()

        def occupy_worker():
            loop.call_soon_threadsafe(occupied.set)
            release.wait(5)

        with ThreadPoolExecutor(max_workers=1) as executor:
            loop.set_default_executor(executor)
            blocker = None

            async def occupy_executor(*_args):
                nonlocal blocker
                blocker = loop.run_in_executor(None, occupy_worker)
                await asyncio.wait_for(occupied.wait(), timeout=2)

            if during_poll:
                manager = SimpleNamespace(wait_async=occupy_executor)
                monkeypatch.setattr(_command_watch, "manager_for", lambda _connection: manager)
            else:
                await occupy_executor()
            try:
                if during_poll:
                    result = await asyncio.wait_for(handle.wait_async(0.2), timeout=2)
                    assert result.status == CommandStatus.RUNNING
                    assert result.error_code == "WAIT_TIMEOUT"
                    assert result.exit_code is None
                else:
                    with pytest.raises(SDKEnvironmentError) as raised:
                        await asyncio.wait_for(handle.wait_async(0.2), timeout=2)
                    assert raised.value.code == "COMMAND_STATE_UNAVAILABLE"
                    assert raised.value.retry == "same_operation"
                    assert raised.value.outcome == "unknown"
                assert blocker is not None
                assert not blocker.done()
            finally:
                release.set()
                if blocker is not None:
                    await blocker
            await loop.run_in_executor(None, lambda: None)

        assert [action for _, action, _, _ in client.actions] == (["process.get"] if during_poll else [])

    asyncio.run(scenario())


def test_async_wait_preserves_timeout_raised_by_snapshot_worker():
    error = TimeoutError("snapshot worker failed")
    client = IdleCommandService()
    client.invoke = Mock(side_effect=error)

    with pytest.raises(TimeoutError, match="snapshot worker failed"):
        asyncio.run(CommandHandle("cmd-active", client, "environment").wait_async(1))


@pytest.mark.parametrize("asynchronous", [False, True])
def test_wait_notification_failure_preserves_original_error(service, monkeypatch, asynchronous):
    error = RuntimeError("checkpoint reconnect budget exhausted")
    manager = SimpleNamespace(wait=Mock(side_effect=error))

    async def wait_async(*_args):
        raise error

    manager.wait_async = wait_async
    monkeypatch.setattr(_command_watch, "manager_for", lambda _connection: manager)
    handle = CommandHandle("cmd-active", service, "environment")
    with pytest.raises(RuntimeError) as raised:
        if asynchronous:
            asyncio.run(handle.wait_async(180))
        else:
            handle.wait(180)
    assert raised.value is error
    assert len(service.actions) == 1


@pytest.mark.parametrize("asynchronous", [False, True])
def test_temporary_checkpoint_read_failure_is_retried_without_replaying_command(service, monkeypatch, asynchronous):
    original = service.invoke
    unavailable = True

    def invoke(environment, action, args, **kwargs):
        nonlocal unavailable
        if service.now >= 20 and unavailable:
            unavailable = False
            raise SDKEnvironmentError("checkpoint temporarily unavailable", retry="same_operation")
        return original(environment, action, args, **kwargs)

    service.invoke = invoke
    monkeypatch.setattr(commands, "_POLL_RETRY_DELAY", 0)
    handle = CommandHandle("cmd-active", service, "environment")
    result = asyncio.run(handle.wait_async(180)) if asynchronous else handle.wait(180)
    assert result.exit_code == 0
    assert not unavailable
    assert all(action == "process.get" for _, action, _, _ in service.actions)


@pytest.mark.parametrize("asynchronous", [False, True])
def test_retryable_read_outage_is_bounded_and_keeps_error_identity(service, monkeypatch, asynchronous):
    original = service.invoke
    error = SDKEnvironmentError("checkpoint did not return", retry="after_backoff", request_id="read-failed")

    def invoke(environment, action, args, **kwargs):
        if service.now >= 10:
            service.now += 1
            raise error
        return original(environment, action, args, **kwargs)

    service.invoke = invoke
    monkeypatch.setattr(commands, "_POLL_RETRY_DELAY", 0)
    handle = CommandHandle("cmd-active", service, "environment")
    with pytest.raises(SDKEnvironmentError) as raised:
        if asynchronous:
            asyncio.run(handle.wait_async(180))
        else:
            handle.wait(180)
    assert raised.value is error
    assert service.now <= 41
    assert all(action == "process.get" for _, action, _, _ in service.actions)
