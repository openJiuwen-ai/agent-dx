"""Real Execd/SDK/SSE concurrency acceptance; EXECD_RUNTIME selects the binary."""

import argparse
import asyncio
import contextlib
import logging
import os
import socket
from pathlib import Path

import httpx

from adx_environment.tunnel_client import TunnelClient

LOG = logging.getLogger(__name__)


def reserve_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


class StreamingUpstream:
    def __init__(self):
        self.arrived = 0
        self.active = 0
        self.peak = 0
        self.release = asyncio.Event()
        self.changed = asyncio.Condition()

    async def wait_for(self, predicate):
        async with self.changed:
            await asyncio.wait_for(self.changed.wait_for(predicate), 15)

    async def handle(self, reader, writer):
        registered = False
        try:
            await reader.readuntil(b"\r\n\r\n")
            async with self.changed:
                self.arrived += 1
                self.active += 1
                self.peak = max(self.peak, self.active)
                registered = True
                self.changed.notify_all()
            writer.write(
                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                b"Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
            )
            while True:
                chunk = b"data: token\n\n"
                writer.write(f"{len(chunk):x}\r\n".encode() + chunk + b"\r\n")
                await writer.drain()
                if self.release.is_set():
                    break
                try:
                    await asyncio.wait_for(self.release.wait(), 0.1)
                except asyncio.TimeoutError:
                    pass
            writer.write(b"0\r\n\r\n")
            await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()
            with contextlib.suppress(ConnectionError):
                await writer.wait_closed()
            if registered:
                async with self.changed:
                    self.active -= 1
                    self.changed.notify_all()


async def wait_for_runtime(port, process):
    for _ in range(150):
        if process.returncode is not None:
            raise RuntimeError(f"Execd exited during startup: {process.returncode}")
        try:
            _, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.close()
            await writer.wait_closed()
            return
        except OSError:
            await asyncio.sleep(0.1)
    raise TimeoutError("Execd did not listen within 15 seconds")


async def consume(client, url):
    count = 0
    async with client.stream("GET", url) as response:
        response.raise_for_status()
        async for line in response.aiter_lines():
            if line.startswith("data:"):
                count += 1
    if count == 0:
        raise AssertionError("SSE stream returned no tokens")
    return count


async def run_case(binary, output, name, server_limit, client_limit, duration):
    upstream = StreamingUpstream()
    ws_port, http_port = reserve_port(), reserve_port()
    while ws_port == http_port:
        http_port = reserve_port()
    expected = min(server_limit or 32, client_limit or 32)
    environment = {**os.environ, "EXECD_TUNNEL_ONLY": "1",
                   "EXECD_TUNNEL_WS_PORT": str(ws_port), "EXECD_TUNNEL_HTTP_PORT": str(http_port)}
    environment.pop("ADX_TUNNEL_MAX_INFLIGHT", None)
    if server_limit is not None:
        environment["ADX_TUNNEL_MAX_INFLIGHT"] = str(server_limit)
    tasks = []
    tunnel = None
    async with await asyncio.start_server(upstream.handle, "127.0.0.1", 0) as server:
        with (output / f"{name}-execd.log").open("wb") as runtime_log:
            process = await asyncio.create_subprocess_exec(
                str(binary), env=environment, stdout=runtime_log, stderr=runtime_log,
            )
            try:
                await wait_for_runtime(http_port, process)
                tunnel = TunnelClient(
                    f"127.0.0.1:{server.sockets[0].getsockname()[1]}", max_inflight=client_limit,
                )
                connected = await asyncio.to_thread(tunnel.start, f"ws://127.0.0.1:{ws_port}", 10)
                if not connected:
                    raise RuntimeError("TunnelClient did not connect")
                async with httpx.AsyncClient(
                    limits=httpx.Limits(max_connections=expected + 2), timeout=20, trust_env=False,
                ) as downstream:
                    url = f"http://127.0.0.1:{http_port}/llm"
                    tasks = [asyncio.create_task(consume(downstream, url)) for _ in range(expected)]
                    await upstream.wait_for(lambda: upstream.arrived == expected)
                    response = await downstream.get(url)
                    if response.status_code != 429:
                        raise AssertionError(f"expected 429 at capacity, got {response.status_code}")
                    LOG.info("%s: %d SSE streams active; extra request rejected with 429", name, expected)
                    await asyncio.sleep(duration)
                    if any(task.done() for task in tasks):
                        raise AssertionError("SSE request ended before release")
                    tasks[0].cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await tasks[0]
                    await upstream.wait_for(lambda: upstream.active == expected - 1)
                    tasks.append(asyncio.create_task(consume(downstream, url)))
                    await upstream.wait_for(lambda: upstream.arrived == expected + 1)
                    upstream.release.set()
                    tokens = await asyncio.wait_for(asyncio.gather(*tasks[1:]), 20)
                    await upstream.wait_for(lambda: upstream.active == 0)
                    followup = await downstream.get(url)
                    if followup.status_code != 200:
                        raise AssertionError(f"request after release failed: {followup.status_code}")
                    LOG.info("PASS %s: peak=%d completed=%d tokens=%d duration=%ss; cancellation freed slot",
                             name, upstream.peak, len(tokens), sum(tokens), duration)
            finally:
                upstream.release.set()
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                if tunnel is not None:
                    await asyncio.to_thread(tunnel.stop)
                if process.returncode is None:
                    process.terminate()
                await asyncio.wait_for(process.wait(), 10)


async def reject_invalid_runtime_config(binary, output):
    for value in ("0", "65", "1024", "invalid"):
        environment = {**os.environ, "EXECD_TUNNEL_ONLY": "1", "ADX_TUNNEL_MAX_INFLIGHT": value,
                       "EXECD_TUNNEL_WS_PORT": str(reserve_port()),
                       "EXECD_TUNNEL_HTTP_PORT": str(reserve_port())}
        with (output / f"invalid-{value}-execd.log").open("wb") as runtime_log:
            process = await asyncio.create_subprocess_exec(
                str(binary), env=environment, stdout=runtime_log, stderr=runtime_log,
            )
            try:
                code = await asyncio.wait_for(process.wait(), 10)
                if code == 0:
                    raise AssertionError(f"Execd accepted invalid concurrency {value}")
            finally:
                if process.returncode is None:
                    process.kill()
                    await process.wait()
        message = (output / f"invalid-{value}-execd.log").read_text()
        if "ADX_TUNNEL_MAX_INFLIGHT must be an integer between 1 and 64" not in message:
            raise AssertionError(f"Execd failed for an unrelated reason: {message}")
    LOG.info("PASS invalid runtime configuration rejected")


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duration", type=float, default=60)
    parser.add_argument("--output", type=Path, default=Path("out/tunnel-concurrency/acceptance"))
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    binary = Path(os.environ["EXECD_RUNTIME"]).resolve(strict=True)
    await reject_invalid_runtime_config(binary, args.output)
    for limit in (16, 32, 64):
        configured = None if limit == 32 else limit
        await run_case(binary, args.output, f"limit-{limit}", configured, configured, args.duration)
    await run_case(binary, args.output, "peer-lower", 64, 16, 1)
    await run_case(binary, args.output, "server-lower", 16, 64, 1)
    await run_case(binary, args.output, "default-server-peer-16", None, 16, 1)
    await run_case(binary, args.output, "default-client-server-16", 16, None, 1)
    await asyncio.gather(*(
        run_case(binary, args.output, f"multi-{index}", 32, 32, args.duration) for index in range(3)
    ))
    LOG.info("PASS all tunnel concurrency acceptance cases")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    asyncio.run(main())
