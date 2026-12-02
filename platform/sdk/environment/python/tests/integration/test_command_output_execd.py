"""SDK + real Execd HTTP regressions, without Gateway, sandboxd or gVisor.

Set ADX_EXECD_BIN to a Linux Execd executable. The fixture supplies Execd's
X-Auth header and maps /direct/{environment}/invoke to /invoke. SDK request
budgets, result decoding and command APIs run unchanged. Also runnable with
the previous SDK on PYTHONPATH to verify server-first upgrades.
"""
import asyncio
import logging
import os
import signal
import socket
import subprocess
import time
from pathlib import Path

import httpx
import pytest
from adx_environment._transport import EnvironmentClient
from adx_environment.commands import Commands
from adx_environment.types import CommandStatus, ConnectionConfig

LOGGER = logging.getLogger(__name__)
pytestmark = pytest.mark.skipif(not os.environ.get("ADX_EXECD_BIN"), reason="requires a Linux Execd binary")


class ExecdTransport(httpx.HTTPTransport):
    """Preserve real HTTP I/O while adapting only the deployment route prefix."""

    def handle_request(self, request):
        assert request.url.path.endswith("/invoke")
        request.url = request.url.copy_with(path="/invoke")
        return super().handle_request(request)


class Runtime:
    """Own the test daemon and its still-live command process groups."""

    def __init__(self, process, origin, http, client):
        self.process = process
        self.origin = origin
        self.http = http
        self.client = client
        self.groups = []
        self.commands = Commands(client, "output-regression")

    def start(self, script):
        handle = self.commands.run(script, background=True)
        self.groups.append(handle.pid)
        return handle

    def exited(self, handle):
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            for info in self.commands.list():
                if info.id == handle.id and not info.running:
                    return
            time.sleep(0.02)
        pytest.fail("command did not exit")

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
    config = {
        "EXECD_HTTP_ONLY": "1", "EXECD_HTTP_PORT": str(port), "EXECD_HTTP_TOKEN": "output-test",
        "ADX_EXECD_CONTROL_SOCKET_PATH": "",
        "ADX_ENVIRONMENT_ID": "output-regression", "ADX_RUNTIME_ID": "output-regression-1",
        "ADX_OWNERSHIP_GENERATION": "1",
    }
    config.update(getattr(request, "param", {}))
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
                service = Runtime(process, origin, http, client)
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


@pytest.mark.parametrize("asynchronous", [False, True])
def test_inherited_pipes_return_through_sdk_with_original_read_budget(runtime, asynchronous):
    handle = runtime.start("printf retained; printf err >&2; sleep 30 &")
    runtime.exited(handle)
    started = time.monotonic()
    result = asyncio.run(handle.wait_async(30)) if asynchronous else handle.wait(30)
    first_elapsed = time.monotonic() - started
    assert first_elapsed < 7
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
    LOGGER.info("SDK %s: first=%.3fs, three repeated reads=%.3fs", asynchronous, first_elapsed, repeated_elapsed)


def test_tail_output_and_real_nonzero_exit_are_preserved(runtime):
    handle = runtime.start("printf head; sleep 30 >/dev/null 2>&1 & (sleep 0.2; printf tail) & exit 17")
    runtime.exited(handle)
    result = handle.wait(10)
    assert result.exit_code == 17 and result.status == CommandStatus.FAILED
    assert result.stdout == "headtail" and not result.truncated
    if hasattr(result, "output_complete"):
        assert result.output_complete is True


@pytest.mark.parametrize("runtime", [{"EXECD_COMMAND_RESULT_TTL_SECS": "1"}], indirect=True)
def test_eviction_frees_memory_without_per_pipe_threads_and_eof_releases_fds(runtime):
    proc = Path(f"/proc/{runtime.process.pid}")
    initial_threads = len(list((proc / "task").iterdir()))
    initial_fds = len(list((proc / "fd").iterdir()))
    for _ in range(40):
        runtime.start("head -c 16384 /dev/zero; sleep 30 &")
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        metrics = runtime.metrics()
        if metrics["command_records"] == 0 and metrics["command_result_bytes"] == 0:
            break
        time.sleep(0.05)
    assert metrics["command_records"] == 0
    assert metrics["command_result_bytes"] == 0
    assert metrics["command_output_pipes"] == 80
    threads_with_pipes = len(list((proc / "task").iterdir()))
    assert threads_with_pipes <= initial_threads + 10
    runtime.stop_groups()
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        if runtime.metrics()["command_output_pipes"] == 0:
            break
        time.sleep(0.02)
    assert runtime.metrics()["command_output_pipes"] == 0
    final_fds = len(list((proc / "fd").iterdir()))
    # At most eight collectors retain one wakeup socket pair each.
    assert final_fds <= initial_fds + 18
    LOGGER.info("40 commands: threads %s -> %s; FDs %s -> %s; retained bytes=0",
                initial_threads, threads_with_pipes, initial_fds, final_fds)


@pytest.mark.parametrize("runtime", [{
    "EXECD_COMMAND_RESULT_TTL_SECS": "1", "EXECD_COMMAND_REGISTRY_MAX_RECORDS": "2",
}], indirect=True)
def test_record_limit_does_not_limit_inherited_pipes_after_expiry(runtime):
    runtime.start("sleep 30 &")
    runtime.start("sleep 30 &")
    deadline = time.monotonic() + 5
    while runtime.metrics()["command_records"] and time.monotonic() < deadline:
        time.sleep(0.05)
    assert runtime.metrics()["command_records"] == 0
    assert runtime.metrics()["command_output_pipes"] == 4
    handle = runtime.start("printf accepted; sleep 30 >/dev/null 2>&1 &")
    runtime.exited(handle)
    assert handle.wait(10).stdout == "accepted"
    runtime.stop_groups()
    deadline = time.monotonic() + 3
    while runtime.metrics()["command_output_pipes"] and time.monotonic() < deadline:
        time.sleep(0.02)
    assert runtime.metrics()["command_output_pipes"] == 0
    handle = runtime.start("printf recovered; sleep 30 >/dev/null 2>&1 &")
    runtime.exited(handle)
    assert handle.wait(10).stdout == "recovered"
