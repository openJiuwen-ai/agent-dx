"""Recoverable command execution for environment v1.

The public identity is ``command_id``.  A pid is exposed for diagnostics only
and is never required to recover a handle after the SDK process restarts.
"""

import asyncio
import logging
import random
import re
import time
import uuid
from datetime import datetime, timezone
from functools import partial
from typing import Callable, Dict, List, Optional, TypeVar, Union

import httpx

from ._command_metrics import increment, observe_wait
from ._http_pool import EnvironmentClientClosedError
from ._transport import EnvironmentClient, EnvironmentError, EnvironmentHTTPError
from .types import CommandInfo, CommandResult, CommandStatus

logger = logging.getLogger(__name__)

_POLL_THRESHOLD = 30
_POLL_INTERVAL = 10
_POLL_RETRY_DELAY = 1  # seconds between failed wait calls
_WAIT_READ_RETRY_BUDGET = 30.0
_WAIT_INITIAL_READ_ATTEMPTS = 3
_COMMAND_ID = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
_WaitResult = TypeVar("_WaitResult")


def _forwarded_processing_timeout(error: EnvironmentError) -> bool:
    if not isinstance(error, EnvironmentHTTPError) or error.status_code != 504:
        return False
    if error.code != "PROCESSING_DEADLINE_EXCEEDED" or error.request_forwarded is not True:
        return False
    # Direct invoke normalizes 504 outcomes to unknown. Only an explicit
    # unknown in the response qualifies for the extra status read.
    detail = error.payload.get("error")
    return error.outcome == "unknown" and isinstance(detail, dict) and detail.get("outcome") == "unknown"


def _retryable_wait_read(error: Union[httpx.TransportError, EnvironmentError]) -> bool:
    if isinstance(error, httpx.TransportError):
        return True
    # A forwarded invoke cannot be replayed. A wait can issue a fresh
    # read for the same command without repeating the original submission.
    if _forwarded_processing_timeout(error):
        return True
    if error.outcome == "terminal" or error.retry not in ("after_backoff", "same_operation"):
        return False
    return error.code not in (
        "ENVIRONMENT_EXITED", "SCHEDULE_FAILED", "ENVIRONMENT_SCHEDULE_FAILED", "SCHEDULING_FAILED", "INSTANCE_FAILED",
    )


def _wait_read_reached_deadline(
    error: Union[httpx.TransportError, EnvironmentError], deadline: Optional[float]
) -> bool:
    if deadline is None or time.monotonic() < deadline:
        return False
    return _retryable_wait_read(error)


class CommandSubmissionError(RuntimeError):
    """Submission outcome is unknown, but the stable ID remains recoverable."""

    def __init__(
        self,
        message: str,
        command_id: str,
        may_have_started: bool,
        *,
        environment_id: str = "",
        request_id: Optional[str] = None,
    ):
        super().__init__(message)
        self.command_id = command_id
        self.may_have_started = may_have_started
        self.environment_id = environment_id
        self.request_id = request_id


class CommandNotFound(LookupError):
    def __init__(
        self,
        message: str,
        *,
        environment_id: str = "",
        command_id: str = "",
        request_id: Optional[str] = None,
    ):
        super().__init__(message)
        self.environment_id = environment_id
        self.command_id = command_id
        self.request_id = request_id


class CommandConflict(RuntimeError):
    def __init__(
        self,
        message: str,
        *,
        environment_id: str = "",
        command_id: str = "",
        request_id: Optional[str] = None,
    ):
        super().__init__(message)
        self.environment_id = environment_id
        self.command_id = command_id
        self.request_id = request_id


class CommandExpired(CommandNotFound):
    pass


class CommandWaitTimeout(TimeoutError):
    def __init__(self, environment_id: str, command_id: str, timeout: Optional[float]):
        super().__init__(f"command {command_id} did not finish within {timeout} seconds")
        self.environment_id = environment_id
        self.command_id = command_id
        self.timeout = timeout


class CommandUnavailable(RuntimeError):
    def __init__(
        self,
        message: str,
        *,
        environment_id: str = "",
        command_id: str = "",
        request_id: Optional[str] = None,
    ):
        super().__init__(message)
        self.environment_id = environment_id
        self.command_id = command_id
        self.request_id = request_id


class UnsupportedFeature(RuntimeError):
    def __init__(
        self,
        message: str,
        *,
        environment_id: str = "",
        command_id: str = "",
        request_id: Optional[str] = None,
    ):
        super().__init__(message)
        self.environment_id = environment_id
        self.command_id = command_id
        self.request_id = request_id


class ResourceExhausted(EnvironmentError):
    def __init__(
        self,
        message: str,
        *,
        environment_id: str = "",
        command_id: str = "",
        request_id: Optional[str] = None,
        response: Optional[EnvironmentHTTPError] = None,
    ):
        super().__init__(
            message, environment_id=environment_id, request_id=request_id,
            code=response.code if response is not None else "RESOURCE_EXHAUSTED",
            retry=response.retry if response is not None else None,
            outcome=response.outcome if response is not None else None,
            operation_id=response.operation_id if response is not None else None,
            request_forwarded=response.request_forwarded if response is not None else None,
        )
        self.status_code = response.status_code if response is not None else None
        self.command_id = command_id


def _validate_command_id(command_id: str) -> str:
    if not isinstance(command_id, str) or _COMMAND_ID.fullmatch(command_id) is None:
        raise ValueError("command_id must contain 1..128 ASCII letters, digits, '.', '_', ':', or '-'")
    return command_id


def _incomplete_terminal_result(snapshot: dict) -> bool:
    if str(snapshot.get("status", "")).upper() not in ("SUCCEEDED", "FAILED"):
        return False
    return (
        snapshot.get("exit_code") is None
        and not snapshot.get("error_code")
        and snapshot.get("exit_signal") is None
    )


def _raise_observation_error(
    snapshot: dict, environment_id: str, command_id: str = "", request_id: Optional[str] = None
) -> None:
    if snapshot.get("error_code") == "COMMAND_STATE_UNAVAILABLE":
        raise EnvironmentError(
            str(snapshot.get("error") or snapshot.get("error_message") or "command state is unavailable"),
            code="COMMAND_STATE_UNAVAILABLE",
            retry="same_operation",
            outcome="unknown",
            operation_id=command_id or str(snapshot.get("operation_id") or snapshot.get("command_id") or ""),
            environment_id=environment_id,
            request_id=getattr(snapshot, "request_id", None) or request_id,
        )


def _invoke_command(
    client: EnvironmentClient, environment_id: str, action: str, args: dict, **kwargs
) -> dict:
    try:
        return client.invoke(environment_id, action, args, **kwargs)
    except EnvironmentHTTPError as error:
        if error.payload.get("error_code") == "COMMAND_STATE_UNAVAILABLE":
            # Execd returns flat action errors on non-2xx responses. Preserve
            # the original HTTP exception, payload and request identity while
            # exposing the same semantics as a successful HTTP error body.
            error.code = "COMMAND_STATE_UNAVAILABLE"
            error.retry = "same_operation"
            error.outcome = "unknown"
            operation_id = args.get("command_id") or error.payload.get("operation_id")
            error.operation_id = str(operation_id or error.payload.get("command_id") or "")
            error.environment_id = environment_id
        raise


def _result(snapshot: dict) -> CommandResult:
    raw_status = snapshot.get("status")
    if raw_status is None:
        raw_status = "SUCCEEDED" if int(snapshot.get("exit_code", -1)) == 0 else "FAILED"
    status_text = str(raw_status).upper()
    if status_text in ("DONE", "FINISHED"):
        status_text = "SUCCEEDED" if int(snapshot.get("exit_code", 0)) == 0 else "FAILED"
    status = CommandStatus(status_text)
    stdout_truncated = bool(snapshot.get("stdout_truncated", False))
    stderr_truncated = bool(snapshot.get("stderr_truncated", False))
    exit_code = snapshot.get("exit_code")
    return CommandResult(
        stdout=str(snapshot.get("stdout", "")),
        stderr=str(snapshot.get("stderr", "")),
        exit_code=int(exit_code) if exit_code is not None else None,
        status=status,
        truncated=bool(snapshot.get("truncated", stdout_truncated or stderr_truncated)),
        error_code=snapshot.get("error_code"),
        error_message=snapshot.get("error_message"),
        stdout_truncated=stdout_truncated,
        stderr_truncated=stderr_truncated,
        exit_signal=snapshot.get("exit_signal"),
        output_complete=snapshot.get("output_complete"),
        stdout_end_reason=snapshot.get("stdout_end_reason"),
        stderr_end_reason=snapshot.get("stderr_end_reason"),
    )


def _wait_deadline_error(
    environment_id: str, command_id: str, *, request_id: Optional[str] = None,
) -> EnvironmentError:
    return EnvironmentError(
        f"command {command_id} state could not be observed before the wait deadline",
        code="COMMAND_STATE_UNAVAILABLE",
        retry="same_operation",
        outcome="unknown",
        operation_id=command_id,
        environment_id=environment_id,
        request_id=request_id,
    )


def _wait_timeout_result(snapshot: dict) -> CommandResult:
    """End the local wait without inferring a terminal result or stopping the command."""
    timeout_snapshot = dict(snapshot)
    timeout_snapshot["status"] = "RUNNING"
    timeout_snapshot["error_code"] = "WAIT_TIMEOUT"
    timeout_snapshot["error_message"] = str(
        timeout_snapshot.get("error") or timeout_snapshot.get("error_message") or "command wait timed out"
    )
    timeout_snapshot.pop("exit_code", None)
    return _result(timeout_snapshot)


def _kill_command(client: EnvironmentClient, environment_id: str, key: dict) -> bool:
    try:
        response = client.invoke(environment_id, "process.kill", key)
    except EnvironmentHTTPError as error:
        if error.status_code in (400, 404) and error.payload.get("error_code") in (
            "COMMAND_NOT_FOUND",
            "COMMAND_NOT_RUNNING",
        ):
            return False
        raise
    if response.get("error_code") in ("COMMAND_NOT_FOUND", "COMMAND_NOT_RUNNING"):
        return False
    if response.get("error"):
        raise EnvironmentError(str(response["error"]), request_id=getattr(response, "request_id", None))
    return bool(response["killed"])


def _info(snapshot: dict) -> CommandInfo:
    if "status" in snapshot:
        status_text = str(snapshot["status"]).upper()
    else:
        status_text = "RUNNING" if bool(snapshot.get("running", False)) else "SUCCEEDED"
    if status_text == "DONE":
        status_text = "SUCCEEDED" if int(snapshot.get("exit_code", 0)) == 0 else "FAILED"
    status = CommandStatus(status_text)
    finished_at = snapshot.get("finished_at_ms")
    created_at = snapshot.get("created_at_ms")
    started_at = snapshot.get("started_at_ms")
    pid = snapshot.get("pid")
    return CommandInfo(
        pid=int(pid) if pid not in (None, -1) else None,
        command=str(snapshot.get("cmd", "")),
        running=status in (CommandStatus.PENDING, CommandStatus.RUNNING),
        id=str(snapshot.get("command_id", "")),
        status=status,
        exit_code=int(snapshot["exit_code"]) if snapshot.get("exit_code") is not None else None,
        created_at=datetime.fromtimestamp(int(created_at) / 1000, timezone.utc) if created_at is not None else None,
        started_at=datetime.fromtimestamp(int(started_at) / 1000, timezone.utc) if started_at is not None else None,
        finished_at=datetime.fromtimestamp(int(finished_at) / 1000, timezone.utc) if finished_at is not None else None,
        exit_signal=snapshot.get("exit_signal"),
    )


class CommandHandle:
    """A recoverable reference to one command in one environment."""

    def __init__(
        self,
        command_id: str,
        client: EnvironmentClient,
        environment_id: str,
        pid: int = 0,
    ):
        self.command_id = _validate_command_id(command_id)
        self.pid = pid
        self._client = client
        self._sid = environment_id

    @property
    def id(self) -> str:
        return self.command_id

    @property
    def environment_id(self) -> str:
        return self._sid

    def _snapshot(self) -> CommandInfo:
        return _info(self._raw_snapshot())

    def _fetch_snapshot(self, *, deadline: Optional[float] = None) -> dict:
        options = {} if deadline is None else {"_deadline": deadline}
        try:
            snapshot = _invoke_command(
                self._client, self._sid, "process.get", {"command_id": self.command_id}, **options
            )
        except EnvironmentHTTPError as error:
            if error.status_code == 404:
                raise CommandNotFound(
                    str(error.payload.get("error", error)),
                    environment_id=self._sid,
                    command_id=self.command_id,
                    request_id=error.request_id,
                ) from error
            raise
        status = str(snapshot.get("status", "")).upper()
        if status in ("NOT_FOUND", "EXPIRED"):
            error_type = CommandExpired if status == "EXPIRED" else CommandNotFound
            raise error_type(
                snapshot.get("error", f"command {self.command_id} not found"),
                environment_id=self._sid,
                command_id=self.command_id,
                request_id=getattr(snapshot, "request_id", None),
            )
        return snapshot

    def _checked_snapshot(self, snapshot: dict, *, deadline: Optional[float] = None) -> dict:
        _raise_observation_error(snapshot, self._sid, self.command_id)
        if _incomplete_terminal_result(snapshot):
            # Older Execd can observe completion between copying the exit code
            # and serializing status. Read the same stable command once more;
            # never infer exit zero or submit the command again.
            snapshot = self._fetch_snapshot(deadline=deadline)
            _raise_observation_error(snapshot, self._sid, self.command_id)
            if _incomplete_terminal_result(snapshot):
                raise EnvironmentError(
                    f"command {self.command_id} has a terminal status without an exit code after reread",
                    code="COMMAND_RESULT_INCONSISTENT",
                    retry="never",
                    outcome="unknown",
                    operation_id=self.command_id,
                    environment_id=self._sid,
                    request_id=getattr(snapshot, "request_id", None),
                )
        return snapshot

    def _raw_snapshot(self, *, deadline: Optional[float] = None) -> dict:
        snapshot = self._checked_snapshot(self._fetch_snapshot(deadline=deadline), deadline=deadline)
        info = _info(snapshot)
        if info.pid:
            self.pid = info.pid
        return snapshot

    def poll(self) -> CommandStatus:
        return self._snapshot().status

    async def _wait_in_worker(self, work: Callable[[], _WaitResult], deadline: Optional[float]) -> _WaitResult:
        if deadline is None:
            return await asyncio.to_thread(work)

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise _wait_deadline_error(self._sid, self.command_id)

        def run() -> _WaitResult:
            if time.monotonic() >= deadline:
                raise _wait_deadline_error(self._sid, self.command_id)
            return work()

        task = asyncio.create_task(asyncio.to_thread(run))
        try:
            completed, _ = await asyncio.wait((task,), timeout=remaining)
            if completed:
                return task.result()
            raise _wait_deadline_error(self._sid, self.command_id)
        finally:
            task.cancel()

    def _wait_snapshot(self, deadline: Optional[float], *, max_attempts: Optional[int] = None) -> dict:
        retry_deadline = time.monotonic() + _WAIT_READ_RETRY_BUDGET
        if deadline is not None:
            retry_deadline = min(retry_deadline, deadline)
        attempts = 0
        while True:
            attempts += 1
            try:
                return self._raw_snapshot(deadline=min(time.monotonic() + _POLL_INTERVAL, retry_deadline))
            except (httpx.TransportError, EnvironmentError) as error:
                if not _retryable_wait_read(error):
                    raise
                if max_attempts is not None and attempts >= max_attempts:
                    raise
                remaining = retry_deadline - time.monotonic()
                if remaining <= 0:
                    raise
                time.sleep(min(_POLL_RETRY_DELAY, remaining))
                if time.monotonic() >= retry_deadline:
                    raise

    async def _wait_snapshot_async(self, deadline: Optional[float], *, max_attempts: Optional[int] = None) -> dict:
        retry_deadline = time.monotonic() + _WAIT_READ_RETRY_BUDGET
        if deadline is not None:
            retry_deadline = min(retry_deadline, deadline)
        attempts = 0
        while True:
            attempts += 1
            try:
                read_deadline = min(time.monotonic() + _POLL_INTERVAL, retry_deadline)
                return await self._wait_in_worker(partial(self._raw_snapshot, deadline=read_deadline), read_deadline)
            except (httpx.TransportError, EnvironmentError) as error:
                if not _retryable_wait_read(error):
                    raise
                if max_attempts is not None and attempts >= max_attempts:
                    raise
                remaining = retry_deadline - time.monotonic()
                if remaining <= 0:
                    raise
                await asyncio.sleep(min(_POLL_RETRY_DELAY, remaining))
                if time.monotonic() >= retry_deadline:
                    raise

    def _initial_wait_error(
        self, error: EnvironmentHTTPError, deadline: Optional[float], *, final: bool = False,
    ) -> CommandResult:
        if deadline is None or time.monotonic() < deadline or not _forwarded_processing_timeout(error):
            raise error
        increment("command_wait_initial_504_total")
        logger.warning(
            "process.get HTTP 504 at wait deadline (command_id=%s request_id=%s code=%s)",
            self.command_id, error.request_id, error.code,
        )
        if final:
            raise error
        # No snapshot was obtained in this wait. RUNNING is the existing
        # WAIT_TIMEOUT convention, not an observation of the remote process.
        return _wait_timeout_result({"error_message": "Command status query exceeded wait deadline"})

    def wait(self, timeout: Optional[float] = None) -> CommandResult:
        """Wait with periodic activity reads without killing the command.

        A forwarded processing timeout (HTTP 504) at the wait deadline
        returns ``WAIT_TIMEOUT`` even on the initial read, with empty output.
        A retryable periodic read at the deadline preserves the last observed
        output. A zero timeout remains a one-shot status query.
        """
        return self._wait(timeout, final=False)

    def wait_for_final_result(self) -> CommandResult:
        """Allow one observation interval for publication of a terminal result.

        Raise COMMAND_STATE_UNAVAILABLE if the interval expires without a
        terminal result. Preserve the cause when a read exhausts the interval.
        """
        deadline = time.monotonic() + _POLL_INTERVAL
        try:
            result = self._wait(_POLL_INTERVAL, final=True)
        except (httpx.TransportError, EnvironmentError) as error:
            if not _wait_read_reached_deadline(error, deadline):
                raise error
            request_id = getattr(error, "request_id", None)
            raise _wait_deadline_error(self._sid, self.id, request_id=request_id) from error
        if result.status in (CommandStatus.PENDING, CommandStatus.RUNNING):
            raise _wait_deadline_error(self._sid, self.id)
        return result

    def _wait(self, timeout: Optional[float], *, final: bool) -> CommandResult:
        """Let the final foreground wait chain read errors instead of returning WAIT_TIMEOUT."""
        increment("command_wait_total")
        started = time.monotonic()
        connection = getattr(self._client, "_connection", None)
        deadline = None if timeout is None else started + max(0, timeout)
        # A zero-duration wait is a one-shot status query.
        read_deadline = started + _POLL_INTERVAL if deadline == started else deadline
        try:
            try:
                if connection is None or deadline == started:
                    snapshot = self._raw_snapshot(deadline=read_deadline if connection is not None else None)
                else:
                    snapshot = self._wait_snapshot(deadline, max_attempts=_WAIT_INITIAL_READ_ATTEMPTS)
            except EnvironmentHTTPError as error:
                if deadline == started:
                    raise
                return self._initial_wait_error(error, deadline, final=final)
            if str(snapshot.get("status", "")).upper() in ("PENDING", "RUNNING"):
                if connection is None:
                    try:
                        snapshot = _invoke_command(
                            self._client,
                            self._sid,
                            "process.wait",
                            {"command_id": self.command_id, "timeout": timeout},
                            timeout=-1 if timeout is None else max(1, int(timeout) + 1),
                        )
                    except EnvironmentHTTPError as error:
                        if error.status_code == 400 and error.payload.get("error_code") == "WAIT_TIMEOUT":
                            return _wait_timeout_result(error.payload)
                        raise
                    if snapshot.get("error_code") == "WAIT_TIMEOUT":
                        return _wait_timeout_result(snapshot)
                    snapshot = self._checked_snapshot(snapshot)
                else:
                    from ._command_watch import manager_for

                    manager = manager_for(connection)
                    while str(snapshot.get("status", "")).upper() in ("PENDING", "RUNNING"):
                        remaining = None if deadline is None else max(0, deadline - time.monotonic())
                        if remaining == 0:
                            return _wait_timeout_result(snapshot)
                        interval = _POLL_INTERVAL if remaining is None else min(_POLL_INTERVAL, remaining)
                        try:
                            manager.wait(self._sid, self.command_id, interval)
                        except CommandWaitTimeout:
                            if remaining is not None and remaining <= _POLL_INTERVAL:
                                return _wait_timeout_result(snapshot)
                        if deadline is not None and time.monotonic() >= deadline:
                            return _wait_timeout_result(snapshot)
                        # Watch connections are passive. A bounded registry read
                        # keeps an explicit caller wait active without replaying work.
                        try:
                            snapshot = self._wait_snapshot(deadline)
                        except (httpx.TransportError, EnvironmentError) as error:
                            if final or not _wait_read_reached_deadline(error, deadline):
                                raise error
                            return _wait_timeout_result(snapshot)
            return _result(snapshot)
        finally:
            observe_wait(time.monotonic() - started)

    async def wait_async(self, timeout: Optional[float] = None) -> CommandResult:
        """Wait without blocking the caller's event loop.

        Watch notifications wake the wait early. Periodic registry reads keep
        caller activity visible while the remote command is still running.
        A retryable periodic read reaching the wait deadline returns the last
        observed running state with ``WAIT_TIMEOUT``, as in :meth:`wait`.
        Initial reads follow :meth:`wait` for forwarded processing timeouts,
        bounded retries and one-shot zero-timeout queries.
        """
        started = time.monotonic()
        deadline = None if timeout is None else started + max(0, timeout)
        read_deadline = started + _POLL_INTERVAL if deadline == started else deadline
        connection = getattr(self._client, "_connection", None)
        if connection is None:
            return await self._wait_in_worker(partial(self.wait, timeout), read_deadline)

        increment("command_wait_total")
        try:
            if deadline == started:
                snapshot = await self._wait_in_worker(
                    partial(self._raw_snapshot, deadline=read_deadline), read_deadline,
                )
            else:
                try:
                    snapshot = await self._wait_snapshot_async(
                        deadline, max_attempts=_WAIT_INITIAL_READ_ATTEMPTS,
                    )
                except EnvironmentHTTPError as error:
                    return self._initial_wait_error(error, deadline)
            if str(snapshot.get("status", "")).upper() in ("PENDING", "RUNNING"):
                from ._command_watch import manager_for

                manager = manager_for(connection)
                while str(snapshot.get("status", "")).upper() in ("PENDING", "RUNNING"):
                    remaining = None if deadline is None else max(0, deadline - time.monotonic())
                    if remaining == 0:
                        return _wait_timeout_result(snapshot)
                    interval = _POLL_INTERVAL if remaining is None else min(_POLL_INTERVAL, remaining)
                    try:
                        await manager.wait_async(self._sid, self.command_id, interval)
                    except CommandWaitTimeout:
                        if remaining is not None and remaining <= _POLL_INTERVAL:
                            return _wait_timeout_result(snapshot)
                    if deadline is not None and time.monotonic() >= deadline:
                        return _wait_timeout_result(snapshot)
                    try:
                        snapshot = await self._wait_snapshot_async(deadline)
                    except (httpx.TransportError, EnvironmentError) as error:
                        if not _wait_read_reached_deadline(error, deadline):
                            raise
                        return _wait_timeout_result(snapshot)
            return _result(snapshot)
        finally:
            observe_wait(time.monotonic() - started)

    def kill(self) -> bool:
        """Return whether a live command was signalled (False if absent or finished)."""
        return _kill_command(self._client, self._sid, {"command_id": self.command_id})

    def send_stdin(self, data: str, eof: bool = False) -> None:
        response = self._client.invoke(
            self._sid,
            "process.send_stdin",
            {"command_id": self.command_id, "data": data, "eof": eof},
        )
        if response.get("error"):
            raise RuntimeError(f"Failed to send stdin: {response['error']}")

    def close_stdin(self) -> None:
        self.send_stdin("", eof=True)


class Commands:
    """Command collection belonging to one environment."""

    def __init__(self, client: EnvironmentClient, environment_id: str, default_cwd: Optional[str] = None):
        self._client = client
        self._sid = environment_id
        self._default_cwd = default_cwd
        self._capabilities_checked = False

    def _require_recovery_capability(self, command_id: str = "") -> None:
        if self._capabilities_checked:
            return
        # A failed query says nothing about runtime support. Keep the original
        # transport/domain error and its retry, outcome and request metadata.
        response = self._client.invoke(self._sid, "process.capabilities", {})
        capabilities = set(response.get("capabilities", ()))
        required = {"stable-command-id", "recoverable-command-result", "multiplexed-command-watch"}
        if response.get("protocol_version") != 1 or not required.issubset(capabilities):
            raise UnsupportedFeature(
                "environment runtime does not support command recovery protocol v1",
                environment_id=self._sid,
                command_id=command_id,
                request_id=getattr(response, "request_id", None),
            )
        self._capabilities_checked = True

    def run(
        self,
        cmd: str,
        background: bool = False,
        envs: Optional[Dict[str, str]] = None,
        cwd: Optional[str] = None,
        timeout: Optional[int] = None,
        stdin: bool = False,
        *,
        command_id: Optional[str] = None,
    ) -> Union[CommandResult, CommandHandle]:
        """Run a command, with a default 60-second foreground deadline.

        Background commands have no execution deadline unless ``timeout`` is
        supplied explicitly. If a foreground command's final observation
        interval expires without a terminal result, ``COMMAND_STATE_UNAVAILABLE``
        carries the command ID in ``operation_id`` for recovery via ``get()``.
        """
        if stdin and not background:
            raise ValueError("stdin is only supported when background=True")
        effective_cwd = cwd if cwd is not None else self._default_cwd
        if background:
            increment("command_submit_total")
            stable_id = _validate_command_id(command_id or f"cmd-{uuid.uuid4()}")
            self._require_recovery_capability(stable_id)
            request = {
                "command_id": stable_id,
                "command": cmd,
                "envs": envs,
                "cwd": effective_cwd,
                "want_stdin": stdin,
            }
            if timeout is not None:
                request["timeout"] = timeout
            try:
                response = self._client.invoke(self._sid, "process.start", request)
            except EnvironmentHTTPError as error:
                if error.status_code == 410 and error.payload.get("error_code") == "COMMAND_EXPIRED":
                    raise CommandExpired(
                        str(error.payload.get("error", error)),
                        environment_id=self._sid,
                        command_id=stable_id,
                        request_id=error.request_id,
                    ) from error
                if error.status_code == 409:
                    raise CommandConflict(
                        str(error.payload.get("error", error)),
                        environment_id=self._sid,
                        command_id=stable_id,
                        request_id=error.request_id,
                    ) from error
                if error.code == "RESOURCE_EXHAUSTED" and error.status_code in (429, 503):
                    raise ResourceExhausted(
                        str(error.payload.get("error", error)),
                        response=error,
                        environment_id=self._sid,
                        command_id=stable_id,
                        request_id=error.request_id,
                    ) from error
                if error.status_code == 501:
                    raise UnsupportedFeature(
                        str(error.payload.get("error", error)),
                        environment_id=self._sid,
                        command_id=stable_id,
                        request_id=error.request_id,
                    ) from error
                raise error
            except Exception as error:
                if (
                    isinstance(error, EnvironmentError)
                    and error.code in {"ENVIRONMENT_OOM", "ENVIRONMENT_FAILED"}
                    and error.outcome == "terminal"
                ):
                    raise
                raise CommandSubmissionError(
                    f"command submission outcome is unknown: {error}",
                    command_id=stable_id,
                    may_have_started=True,
                    environment_id=self._sid,
                    request_id=getattr(error, "request_id", None),
                ) from error
            if response.get("error"):
                error_code = str(response.get("error_code", ""))
                if error_code == "COMMAND_EXPIRED":
                    raise CommandExpired(
                        str(response["error"]),
                        environment_id=self._sid,
                        command_id=stable_id,
                        request_id=getattr(response, "request_id", None),
                    )
                if error_code == "COMMAND_CONFLICT":
                    raise CommandConflict(
                        str(response["error"]),
                        environment_id=self._sid,
                        command_id=stable_id,
                        request_id=getattr(response, "request_id", None),
                    )
                if error_code == "RESOURCE_EXHAUSTED":
                    raise ResourceExhausted(
                        str(response["error"]),
                        environment_id=self._sid,
                        command_id=stable_id,
                        request_id=getattr(response, "request_id", None),
                    )
                raise RuntimeError(f"Failed to start command: {response['error']}")
            return CommandHandle(stable_id, self._client, self._sid, int(response.get("pid", 0)))

        timeout = 60 if timeout is None else timeout
        if timeout > _POLL_THRESHOLD:
            return self._run_with_poll(cmd, envs, effective_cwd, timeout)
        response = _invoke_command(
            self._client,
            self._sid,
            "process.exec",
            {"cmd": cmd, "envs": envs, "cwd": effective_cwd, "timeout": timeout},
            timeout=timeout,
        )
        _raise_observation_error(response, self._sid)
        return _result(response)

    def _run_with_poll(
        self, cmd: str, envs: Optional[Dict[str, str]], cwd: Optional[str], timeout: int
    ) -> CommandResult:
        handle = self.run(
            cmd,
            background=True,
            envs=envs,
            cwd=cwd,
            timeout=timeout,
        )
        if not (isinstance(handle, CommandHandle)):
            raise AssertionError()
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                try:
                    killed = handle.kill()
                except EnvironmentHTTPError as error:
                    if error.status_code != 400 or error.payload.get("error_code") != "COMMAND_NOT_RUNNING":
                        raise
                    killed = False
                if not killed:
                    return handle.wait_for_final_result()
                return CommandResult(
                    "",
                    f"Command timed out after {timeout} seconds",
                    None,
                    status=CommandStatus.TIMED_OUT,
                )
            wait = min(_POLL_INTERVAL * (0.7 + random.random() * 0.6), remaining)
            try:
                result = handle.wait(wait)
                if result.error_code == "WAIT_TIMEOUT" and result.status == CommandStatus.RUNNING:
                    continue
                return result
            except EnvironmentClientClosedError:
                raise
            except TimeoutError:
                continue
            except (httpx.TransportError, EnvironmentError) as error:
                if not _retryable_wait_read(error):
                    raise
                logger.warning(
                    "command wait failed (command_id=%s request_id=%s error=%s)",
                    handle.id, getattr(error, "request_id", None), getattr(error, "code", None) or type(error).__name__,
                )
                retry_delay = min(_POLL_RETRY_DELAY, deadline - time.monotonic())
                if retry_delay > 0:
                    time.sleep(retry_delay)

    def get(self, command_id: str) -> CommandHandle:
        """Read an existing EXECD command record and return its handle."""
        increment("command_get_total")
        stable_id = _validate_command_id(command_id)
        self._require_recovery_capability(stable_id)
        handle = CommandHandle(stable_id, self._client, self._sid)
        handle._snapshot()
        return handle

    def list(self) -> List[CommandInfo]:
        response = _invoke_command(self._client, self._sid, "process.list", {})
        _raise_observation_error(response, self._sid)
        processes = response.get("processes")
        if not isinstance(processes, list):
            return []
        for item in processes:
            if isinstance(item, dict):
                _raise_observation_error(item, self._sid, request_id=getattr(response, "request_id", None))
        return [_info(item) for item in processes if isinstance(item, dict)]

    def kill(self, command: Union[str, int]) -> bool:
        """Return whether a live command was signalled (False if absent or finished)."""
        key = {"command_id": command} if isinstance(command, str) else {"pid": command}
        return _kill_command(self._client, self._sid, key)

    def send_stdin(self, command: Union[str, int], data: str, eof: bool = False) -> None:
        key = {"command_id": command} if isinstance(command, str) else {"pid": command}
        response = self._client.invoke(self._sid, "process.send_stdin", {**key, "data": data, "eof": eof})
        if response.get("error"):
            raise RuntimeError(f"Failed to send stdin: {response['error']}")

    def close_stdin(self, command: Union[str, int]) -> None:
        self.send_stdin(command, "", eof=True)
