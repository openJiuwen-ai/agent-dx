"""Real Execd/SDK recovery, byte integrity, and failed-stream cleanup checks."""

import argparse
import asyncio
import contextlib
import hashlib
import logging
import os
from pathlib import Path
from urllib.parse import urljoin

import httpx

from adx_environment.tunnel_client import TunnelClient
from tunnel_concurrency import reserve_port, wait_for_runtime

LOG = logging.getLogger(__name__)
CHUNKS = 256


def payload(index):
    return f"{index:08d}".encode() * 8192


async def wait_until(predicate):
    async def check():
        while not await predicate():
            await asyncio.sleep(0.05)
    await asyncio.wait_for(check(), 20)


class ObservedTunnelClient(TunnelClient):
    async def inspect(self):
        async def snapshot():
            state = self._resume_state
            return {
                "connection": self._ws,
                "connected": self._connected.is_set(),
                "states": len(state["response_credits"]),
                "http_tasks": len(state["http_tasks"]),
                "inflight": len(state["inflight"]),
                "unacked": sum(len(value["unacked"]) for value in state["response_credits"].values()),
                "blocked": sum(
                    not value["ended"] and value["credits"].empty()
                    for value in state["response_credits"].values()
                ),
            }

        return await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(snapshot(), self._loop))


async def run(binary, output):
    release_readers = asyncio.Event()
    stream_arrivals = 0

    async def upstream(reader, writer):
        nonlocal stream_arrivals
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            path = head.split(b" ", 2)[1]
            if path == b"/health":
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                await writer.drain()
                return
            writer.write(
                b"HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\n"
                b"Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
            )
            if path == b"/stream":
                stream_arrivals += 1
            for index in range(CHUNKS if path == b"/stream" else 1):
                body = payload(index)
                writer.write(f"{len(body):x}\r\n".encode() + body + b"\r\n")
                await writer.drain()
            if path != b"/broken":
                writer.write(b"0\r\n\r\n")
                await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()
            with contextlib.suppress(ConnectionError):
                await writer.wait_closed()

    ws_port, http_port = reserve_port(), reserve_port()
    while ws_port == http_port:
        http_port = reserve_port()
    environment = {**os.environ, "EXECD_TUNNEL_ONLY": "1", "ADX_TUNNEL_MAX_INFLIGHT": "16",
                   "EXECD_TUNNEL_WS_PORT": str(ws_port), "EXECD_TUNNEL_HTTP_PORT": str(http_port)}
    tasks = []
    tunnel = None
    async with await asyncio.start_server(upstream, "127.0.0.1", 0) as server:
        with (output / "recovery-execd.log").open("wb") as runtime_log:
            process = await asyncio.create_subprocess_exec(
                str(binary), env=environment, stdout=runtime_log, stderr=runtime_log,
            )
            try:
                await wait_for_runtime(http_port, process)
                tunnel = ObservedTunnelClient(
                    f"127.0.0.1:{server.sockets[0].getsockname()[1]}", ping_interval=0.5, ping_timeout=2,
                )
                if not await asyncio.to_thread(tunnel.start, f"ws://127.0.0.1:{ws_port}", 10):
                    raise RuntimeError("TunnelClient did not connect")

                async with httpx.AsyncClient(timeout=30, trust_env=False) as downstream:
                    base_url = f"http://127.0.0.1:{http_port}"

                    async def consume():
                        checksum = hashlib.sha256()
                        size = 0
                        async with downstream.stream("GET", urljoin(base_url, "/stream")) as response:
                            response.raise_for_status()
                            async for chunk in response.aiter_bytes():
                                checksum.update(chunk)
                                size += len(chunk)
                                await release_readers.wait()
                        return size, checksum.hexdigest()

                    tasks = [asyncio.create_task(consume()) for _ in range(2)]

                    async def both_blocked():
                        return (await tunnel.inspect())["blocked"] == 2

                    await wait_until(both_blocked)
                    if not (await tunnel.inspect())["unacked"]:
                        raise AssertionError("test did not retain unacknowledged data before disconnect")
                    for attempt in range(3):
                        old_connection = (await tunnel.inspect())["connection"]
                        tunnel.reconnect()

                        async def reconnected(previous=old_connection):
                            state = await tunnel.inspect()
                            return state["connected"] and state["connection"] is not previous

                        await wait_until(reconnected)
                        await wait_until(both_blocked)
                        response = await downstream.get(urljoin(base_url, "/health"))
                        if response.status_code != 200 or response.content != b"ok":
                            raise AssertionError(f"probe failed after reconnect: {response.status_code}")
                        LOG.info(
                            "Reconnection %d: two backpressured streams retained; health probe passed", attempt + 1,
                        )

                    release_readers.set()
                    actual = await asyncio.wait_for(asyncio.gather(*tasks), 30)
                    expected_hash = hashlib.sha256()
                    for index in range(CHUNKS):
                        expected_hash.update(payload(index))
                    expected = (CHUNKS * len(payload(0)), expected_hash.hexdigest())
                    if actual != [expected, expected] or stream_arrivals != 2:
                        raise AssertionError(
                            f"response corruption or upstream replay: {actual}, arrivals={stream_arrivals}",
                        )
                    LOG.info("PASS byte integrity: two %d-byte streams, SHA-256 %s, three reconnects, upstream calls=2",
                             *expected)

                    for _ in range(20):
                        try:
                            await downstream.get(urljoin(base_url, "/broken"))
                        except httpx.RemoteProtocolError:
                            continue
                        raise AssertionError("truncated upstream response unexpectedly succeeded")

                    async def cleaned():
                        state = await tunnel.inspect()
                        return state["states"] == state["http_tasks"] == state["inflight"] == 0

                    await wait_until(cleaned)
                    response = await downstream.get(urljoin(base_url, "/health"))
                    if response.status_code != 200:
                        raise AssertionError("request after failed streams did not recover")
                    LOG.info("PASS cleanup: 20 truncated responses, zero response states / HTTP tasks / inflight")
            finally:
                release_readers.set()
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                if tunnel is not None:
                    await asyncio.to_thread(tunnel.stop)
                if process.returncode is None:
                    process.terminate()
                await asyncio.wait_for(process.wait(), 10)


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("out/tunnel-recovery/process"))
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    await run(Path(os.environ["EXECD_RUNTIME"]).resolve(strict=True), args.output)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    asyncio.run(main())
