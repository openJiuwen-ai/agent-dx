"""SDK + real Execd HTTP regressions, without Gateway, sandboxd or gVisor.

Set ADX_EXECD_BIN to a Linux Execd executable. The fixture supplies Execd's
X-Auth header and adapts the Gateway HTTP/watch envelopes to Execd. SDK request
budgets, result decoding and command APIs run unchanged. The existing wait-budget
tests also support the previous SDK on PYTHONPATH for compatibility checks.
"""
import asyncio
import hashlib
import json
import logging
import os
import shlex
import signal
import socket
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
import pytest
import websockets.asyncio.client as ws_client
from adx_environment._transport import EnvironmentClient, EnvironmentError
from adx_environment.commands import Commands
from adx_environment.types import CommandStatus, ConnectionConfig

LOGGER = logging.getLogger(__name__)
pytestmark = pytest.mark.skipif(not os.environ.get("ADX_EXECD_BIN"), reason="requires a Linux Execd binary")


class ExecdTransport(httpx.HTTPTransport):
    """Preserve real HTTP I/O while adapting only the deployment route prefix."""

    def handle_request(self, request):
        operation = request.url.path.rsplit("/", 1)[-1]
        assert operation in ("invoke", "download")
        request.url = request.url.copy_with(path=f"/{operation}")
        return super().handle_request(request)


class ExecdWatch:
    """Translate Gateway watch envelopes; all command states come from Execd."""

    def __init__(self, websocket):
        self.websocket = websocket
        self.ready = False

    async def send(self, message):
        frame = json.loads(message)
        await self.websocket.send(json.dumps({
            "op": frame["op"], "commandIds": [item["commandId"] for item in frame["commands"]],
        }))

    async def recv(self):
        if not self.ready:
            self.ready = True
            return json.dumps({"op": "ready", "protocolVersion": 1, "capabilities": ["multiplexed-command-watch"]})
        frame = json.loads(await self.websocket.recv())
        return json.dumps({**frame, "environmentId": "output-regression"})


class Runtime:
    """Own the test daemon and its still-live command process groups."""

    def __init__(self, origin, http, client):
        self.origin = origin
        self.http = http
        self.groups = []
        self.commands = Commands(client, "output-regression")
        self.client = client

    def start(self, script, timeout=None, **options):
        handle = self.commands.run(script, background=True, timeout=timeout, **options)
        self.groups.append(handle.pid)
        return handle

    @staticmethod
    def exited(handle):
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            if not Path(f"/proc/{handle.pid}").exists():
                return
            time.sleep(0.02)
        pytest.fail("command did not exit")

    def invoke(self, action, args, timeout=3):
        return self.http.post(f"{self.origin}/invoke", json={"action": action, "args": args}, timeout=timeout).json()

    def metrics(self):
        response = self.http.get(f"{self.origin}/metrics")
        response.raise_for_status()
        return {line.split()[0]: int(line.split()[1]) for line in response.text.splitlines()}

    def stop_groups(self):
        for pgid in self.groups:
            try:
                os.killpg(pgid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        self.groups.clear()


@pytest.fixture(name="runtime")
def execd_runtime(tmp_path, monkeypatch, request):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    origin = f"http://127.0.0.1:{port}"
    output_directory = tmp_path / "output"
    output_directory.mkdir()
    config = {
        "EXECD_HTTP_ONLY": "1", "EXECD_HTTP_PORT": str(port), "EXECD_HTTP_TOKEN": "output-test",
        "ADX_EXECD_CONTROL_SOCKET_PATH": "",
        "ADX_ENVIRONMENT_ID": "output-regression", "ADX_RUNTIME_ID": "output-regression-1",
        "ADX_OWNERSHIP_GENERATION": "1", "TMPDIR": str(output_directory),
    }
    config.update(getattr(request, "param", {}))
    connect = ws_client.connect

    @asynccontextmanager
    async def watch_connect(uri, **kwargs):
        async with connect(uri.replace("/api/environment/v1/commands/watch", "/commands/watch"), **kwargs) as websocket:
            yield ExecdWatch(websocket)

    monkeypatch.setattr(ws_client, "connect", watch_connect)
    with (tmp_path / "execd.log").open("wb") as log:
        process = subprocess.Popen(
            [str(Path(os.environ["ADX_EXECD_BIN"]).resolve())],
            env={**os.environ, **config}, stdout=log, stderr=log, start_new_session=True,
        )
        with httpx.Client(headers={"X-Auth": "output-test"}, timeout=10) as http:
            with httpx.Client(transport=ExecdTransport(), headers={"X-Auth": "output-test"}) as sdk_http:
                monkeypatch.setattr("adx_environment._transport.acquire_shared_http_client", lambda *args: sdk_http)
                client = EnvironmentClient(connection=ConnectionConfig(
                    server_address=f"127.0.0.1:{port}", token="output-test", use_tls=False,
                ))
                service = Runtime(origin, http, client)
                try:
                    deadline = time.monotonic() + 10
                    while time.monotonic() < deadline:
                        assert process.poll() is None, (tmp_path / "execd.log").read_text()
                        try:
                            if http.get(f"{origin}/healthz").status_code == 200:
                                break
                        except httpx.TransportError:
                            pass
                        time.sleep(0.05)
                    else:
                        pytest.fail("Execd did not become ready")
                    yield service
                finally:
                    service.stop_groups()
                    process.terminate()
                    process.wait(timeout=5)
                    for output_file in output_directory.glob("adx-command-output-*"):
                        output_file.unlink(missing_ok=True)


@pytest.mark.parametrize("asynchronous", [False, True])
def test_inherited_pipes_return_through_sdk_with_original_read_budget(runtime, asynchronous):
    handle = runtime.start("printf retained; printf err >&2; sleep 30 &", timeout=1)
    runtime.exited(handle)
    assert runtime.http.get(f"{runtime.origin}/control/v1/status").json()["active_commands"] == 1
    started = time.monotonic()
    assert handle.poll() == CommandStatus.RUNNING
    pending = asyncio.run(handle.wait_async(0.1)) if asynchronous else handle.wait(0.1)
    assert time.monotonic() - started < 0.5
    assert pending.status == CommandStatus.RUNNING and pending.error_code == "WAIT_TIMEOUT"
    assert pending.exit_code is None
    result = asyncio.run(handle.wait_async(3)) if asynchronous else handle.wait(3)
    first_elapsed = time.monotonic() - started
    assert first_elapsed < 2
    assert result.status == CommandStatus.SUCCEEDED and result.exit_code == 0
    assert result.stdout == "retained" and result.stderr == "err"
    assert result.truncated and result.error_code is None
    if hasattr(result, "output_complete"):
        assert result.output_complete is False
        assert result.stdout_end_reason == "deadline"
    started = time.monotonic()
    for _ in range(3):
        assert handle.wait(10) == result
    repeated_elapsed = time.monotonic() - started
    assert repeated_elapsed < 1
    assert runtime.http.get(f"{runtime.origin}/control/v1/status").json()["active_commands"] == 0
    LOGGER.info("SDK %s: first=%.3fs, three repeated reads=%.3fs", asynchronous, first_elapsed, repeated_elapsed)


@pytest.mark.parametrize("timeout", [12, None])
def test_sdk_retains_output_beyond_five_seconds(runtime, timeout):
    handle = runtime.start(
        "printf head; sleep 30 >/dev/null 2>&1 & (sleep 6; printf tail; printf err >&2) &",
        timeout=timeout,
    )
    runtime.exited(handle)
    started = time.monotonic()
    result = handle.wait(10)
    assert time.monotonic() - started < 8
    assert result.status == CommandStatus.SUCCEEDED and result.exit_code == 0
    assert result.stdout == "headtail" and result.stderr == "err"
    assert not result.truncated


def test_foreground_returns_terminal_at_capture_deadline(runtime, tmp_path):
    marker = tmp_path / "pgid"
    script = f"printf retained; printf '%s' $$ > '{marker}'; sleep 120 &"
    started = time.monotonic()
    try:
        result = runtime.commands.run(script, timeout=31)
    finally:
        if marker.exists():
            runtime.groups.append(int(marker.read_text()))
    assert result.status == CommandStatus.SUCCEEDED and result.exit_code == 0
    assert result.stdout == "retained" and result.truncated
    LOGGER.info("Foreground result observed after %.3fs", time.monotonic() - started)


@pytest.mark.parametrize("runtime", [{
    "EXECD_COMMAND_RESULT_TTL_SECS": "1", "EXECD_COMMAND_REGISTRY_MAX_RECORDS": "2",
}], indirect=True)
def test_expired_results_release_memory_and_admission_before_pipe_eof(runtime):
    for _ in range(2):
        runtime.start("head -c 16384 /dev/zero; sleep 30 &")
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        metrics = runtime.metrics()
        if metrics["command_records"] == 0 and metrics["command_result_bytes"] == 0:
            break
        time.sleep(0.05)
    assert metrics["command_records"] == 0
    assert metrics["command_result_bytes"] == 0
    assert runtime.metrics()["command_output_pipes"] == 4
    handle = runtime.start("printf accepted; sleep 30 >/dev/null 2>&1 &")
    runtime.exited(handle)
    assert handle.wait(10).stdout == "accepted"
    runtime.stop_groups()
    deadline = time.monotonic() + 3
    while runtime.metrics()["command_output_pipes"] and time.monotonic() < deadline:
        time.sleep(0.02)
    assert runtime.metrics()["command_output_pipes"] == 0


def wait_for(condition, timeout=3):
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() >= deadline:
            pytest.fail("expected asynchronous condition was not reached")
        time.sleep(0.02)


@pytest.mark.parametrize("parent_exited", [True, False])
def test_stdin_does_not_block_other_commands(runtime, tmp_path, parent_exited):
    marker = tmp_path / "stdin-consumed"
    if parent_exited:
        program = "import os,time; child=os.fork(); time.sleep(30) if child == 0 else os._exit(0)"
    else:
        program = (
            "import sys,time; from pathlib import Path; sys.stdin.buffer.read(1); "
            f"Path({str(marker)!r}).touch(); time.sleep(30)"
        )
    handle = runtime.start(f"exec {shlex.quote(sys.executable)} -c {shlex.quote(program)}", stdin=True)
    if parent_exited:
        runtime.exited(handle)
    other = runtime.start("printf healthy; sleep 30 >/dev/null 2>&1 &")
    runtime.exited(other)
    with ThreadPoolExecutor(max_workers=1) as pool:
        writer = pool.submit(runtime.invoke, "process.send_stdin", {"command_id": handle.id, "data": "x" * 1048576}, 5)
        try:
            if parent_exited:
                assert writer.result(timeout=2)["error_code"] == "COMMAND_NOT_RUNNING"
            else:
                # The child consumes one byte, then stops reading. The remaining
                # payload fills its stdin pipe before the unrelated query.
                wait_for(marker.exists)
            assert runtime.invoke("process.get", {"command_id": other.id}, timeout=1)["stdout"] == "healthy"
            if not parent_exited:
                assert runtime.commands.kill(handle.id)
                assert writer.result(timeout=3)["error_code"] == "STDIN_WRITE_FAILED"
        finally:
            runtime.stop_groups()


@pytest.mark.parametrize("action", ["process.wait", "process.poll"])
@pytest.mark.parametrize("runtime", [
    {"EXECD_COMMAND_RESULT_TTL_SECS": "6", "EXECD_COMMAND_REGISTRY_MAX_BYTES": "65536"},
    {"EXECD_COMMAND_REGISTRY_MAX_RECORDS": "1", "EXECD_COMMAND_REGISTRY_MAX_BYTES": "65536"},
], indirect=True, ids=["ttl", "capacity"])
def test_eviction_releases_output_with_concurrent_waiters(runtime, action, request):
    handle = runtime.start("head -c 65536 /dev/zero; sleep 30 &")
    runtime.exited(handle)
    wait_for(lambda: runtime.metrics()["command_result_bytes"] == 65536)
    timeout_key = "timeout" if action == "process.wait" else "wait_timeout"
    with ThreadPoolExecutor(max_workers=1) as pool:
        waiter = pool.submit(runtime.invoke, action, {"command_id": handle.id, timeout_key: 20}, 25)
        try:
            wait_for(lambda: runtime.http.get(f"{runtime.origin}/control/v1/status").json()["active_requests"] == 1)
            if "EXECD_COMMAND_REGISTRY_MAX_RECORDS" in request.node.callspec.params["runtime"]:
                # This creates a result with no output, evicting the previous
                # record before the next command needs its released byte budget.
                evictor = runtime.start("sleep 30 >/dev/null 2>&1 &")
                runtime.exited(evictor)
            else:
                wait_for(lambda: runtime.metrics()["command_records"] == 0, timeout=9)
            assert waiter.result(timeout=2)["status"] == "EXPIRED"
            wait_for(lambda: runtime.metrics()["command_result_bytes"] == 0)
            fresh = runtime.start("printf accepted; sleep 30 >/dev/null 2>&1 &")
            result = fresh.wait(3)
            assert result.stdout == "accepted" and not result.truncated
        finally:
            runtime.stop_groups()


@pytest.mark.parametrize("timeout", [10, 60], ids=["synchronous", "default-start-get"])
@pytest.mark.parametrize("runtime", [{"EXECD_COMMAND_OUTPUT_LIMIT_BYTES": "1024"}], indirect=True)
def test_output_files_are_transparent_to_foreground_sdk(runtime, timeout):
    command = "head -c 4096 /dev/zero; head -c 2048 /dev/zero >&2; exit 7"
    result = runtime.commands.run(command, timeout=timeout)
    assert result.exit_code == 7
    assert result.stdout == "\0" * 4096 and result.stderr == "\0" * 2048
    assert not result.truncated
    assert result.stdout_file.size == 4096 and result.stderr_file.size == 2048
    raw = runtime.commands.run(command, timeout=timeout, download_output=False)
    assert len(raw.stdout) == 1024 and raw.stdout_truncated
    from adx_environment.filesystem import Filesystem
    with Filesystem(runtime.client, "output-regression").stream_file(raw.stdout_file.path) as stream:
        assert b"".join(stream) == b"\0" * 4096


@pytest.mark.skipif(not os.environ.get("ADX_EXECD_LARGE_OUTPUT_TEST"), reason="explicit 300MiB regression")
@pytest.mark.parametrize("timeout", [30, 60], ids=["synchronous", "default-start-get"])
def test_300mib_output_is_complete_through_sdk_and_streamed_file(runtime, timeout):
    size = 314572800
    result = runtime.commands.run(f"yes | head -c {size}", timeout=timeout)
    assert result.exit_code == 0 and result.stderr == ""
    assert len(result.stdout) == size and not result.truncated
    assert result.stdout_file.size == size
    expected = "2a12b276aa254f5a20b0ec9dd841dd6ee449bd753bbdb5cfe43cadc44eb02cb7"
    assert hashlib.sha256(result.stdout.encode()).hexdigest() == expected
    reference = result.stdout_file
    del result
    from adx_environment.filesystem import Filesystem
    digest = hashlib.sha256()
    count = 0
    with Filesystem(runtime.client, "output-regression").stream_file(reference.path) as stream:
        for chunk in stream:
            count += len(chunk)
            digest.update(chunk)
    assert count == size and digest.hexdigest() == expected


@pytest.mark.parametrize("timeout", [10, 60], ids=["synchronous", "default-start-get"])
@pytest.mark.parametrize("runtime", [{"EXECD_COMMAND_OUTPUT_LIMIT_BYTES": "1024"}], indirect=True)
def test_missing_output_storage_reports_capture_error(runtime, timeout, tmp_path):
    marker = tmp_path / "executed"
    command = f'rmdir "$TMPDIR"; printf once >> {shlex.quote(str(marker))}; head -c 8192 /dev/zero'
    with pytest.raises(EnvironmentError) as raised:
        runtime.commands.run(command, timeout=timeout)
    assert raised.value.code == "COMMAND_OUTPUT_CAPTURE_FAILED"
    assert raised.value.status_code == 500
    assert raised.value.payload["exit_code"] == 0
    assert "No such file" in str(raised.value)
    assert marker.read_text() == "once"


@pytest.mark.parametrize("runtime", [{"EXECD_COMMAND_OUTPUT_LIMIT_BYTES": "1024"}], indirect=True)
def test_missing_retained_file_does_not_succeed_with_only_preview(runtime):
    from adx_environment.filesystem import Filesystem
    handle = runtime.start("head -c 8192 /dev/zero")
    result = handle.wait(3, download_output=False)
    Filesystem(runtime.client, "output-regression").remove(result.stdout_file.path)
    with pytest.raises(EnvironmentError) as raised:
        handle.wait(3)
    assert raised.value.code == "COMMAND_OUTPUT_DOWNLOAD_FAILED"


def test_stable_spawn_failure_preserves_existing_http_contract(runtime):
    response = runtime.http.post(f"{runtime.origin}/invoke", json={
        "action": "process.start", "args": {"command_id": "failed-spawn", "cmd": "true",
                                              "cwd": "/missing-adx-output-regression-directory"},
    })
    assert response.status_code == 200
    result = response.json()
    assert result["status"] == "FAILED" and result["error_code"] == "SPAWN_FAILED"
    assert result["error"] is None and result["exit_code"] is None


@pytest.mark.parametrize("runtime", [{"EXECD_COMMAND_OUTPUT_LIMIT_BYTES": "1024"}], indirect=True)
def test_synchronous_timeout_preserves_diagnostic_with_large_stderr(runtime):
    result = runtime.commands.run("head -c 8192 /dev/zero >&2; sleep 10", timeout=1)
    assert result.exit_code == -1
    assert result.stderr == "Command timed out after 1 seconds"
    assert result.stderr_file is None


@pytest.mark.parametrize("runtime", [{"EXECD_COMMAND_OUTPUT_LIMIT_BYTES": "1024"}], indirect=True)
def test_file_retention_starts_after_command_completion_not_early_eof(runtime):
    handle = runtime.start(
        "exec python3 -c 'import os,time; os.write(1,b\"x\"*8192); os.close(1); time.sleep(1)'",
        timeout=5,
    )
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        snapshot = handle._raw_snapshot()
        if snapshot["stdout_end_reason"] == "eof":
            break
        time.sleep(0.01)
    assert snapshot["status"] == "RUNNING"
    assert snapshot["stdout_file"] is None
    result = handle.wait(5)
    assert result.stdout == "x" * 8192
    finished = handle._raw_snapshot()["finished_at_ms"]
    assert result.stdout_file.expires_at_ms >= finished + 30 * 60 * 1000
