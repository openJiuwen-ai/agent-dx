#!/usr/bin/env python3
"""Linux independent API process acceptance; uses only Python's standard library.

Build directory_process_scale and adx-apiserver first. Run inside an isolated
container with CAP_NET_RAW; outputs contain complete process and request logs.
"""

import argparse
import asyncio
import collections
import csv
import ctypes
import hashlib
import json
import logging
import math
import multiprocessing
import os
from pathlib import Path
import signal
import socket
import struct
import subprocess
import time
import urllib.parse

LOG = logging.getLogger(__name__)


def dump(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def capture(output, ports, stop, ready):
    """Count each loopback packet once; L3 bytes include ACKs/retransmissions.

    Store packet headers in PCAP (96-byte snaplen); never store fixture bodies.
    The recvmsg MSG_TRUNC length is unused: IPv4 total_length is authoritative.
    """
    totals = collections.Counter()
    packet = socket.socket(socket.AF_PACKET, socket.SOCK_RAW, socket.htons(3))
    # SO_RCVBUFFORCE applies only to this socket; CAP_NET_ADMIN is needed.
    packet.setsockopt(socket.SOL_SOCKET, 33, 32 * 1024 * 1024)

    # Classic BPF RET 96 truncates in the kernel, so large loopback/GRO packets
    # do not consume full payload-sized queue slots before recvfrom(96).
    class Filter(ctypes.Structure):
        _fields_ = [("code", ctypes.c_ushort), ("jt", ctypes.c_ubyte), ("jf", ctypes.c_ubyte), ("k", ctypes.c_uint)]

    class Program(ctypes.Structure):
        _fields_ = [("length", ctypes.c_ushort), ("filter", ctypes.POINTER(Filter))]

    instruction = Filter(6, 0, 0, 96)
    program = Program(1, ctypes.pointer(instruction))
    packet.setsockopt(socket.SOL_SOCKET, 26, bytes(program))
    packet.bind(("lo", 0))
    packet.settimeout(0.1)
    with (output / "network.csv").open("w", encoding="utf-8") as samples, (output / "headers.pcap").open("wb") as pcap:
        writer = csv.writer(samples)
        writer.writerow(["monotonic", "api", "direction", "l3_bytes", "packets"])
        pcap.write(struct.pack("<IHHIIII", 0xA1B2C3D4, 2, 4, 0, 0, 96, 1))
        last = time.monotonic()
        ready.set()
        while not stop.is_set():
            try:
                data, address = packet.recvfrom(96)
            except socket.timeout:
                data, address = b"", (None, None, 4)
            inbound = len(data) >= 38 and address[2] != 4
            if inbound and data[12:14] == b"\x08\x00" and data[23] == 6:
                header = 14 + (data[14] & 15) * 4
                source, dest = struct.unpack_from("!HH", data, header)
                port = source if source in ports else dest
                if port in ports:
                    direction = "down" if source == port else "up"
                    size = struct.unpack_from("!H", data, 16)[0]
                    totals[(ports.index(port), direction, "bytes")] += size
                    totals[(ports.index(port), direction, "packets")] += 1
                    now = time.time()
                    pcap.write(struct.pack("<IIII", int(now), int(now % 1 * 1e6), len(data), size + 14))
                    pcap.write(data)
            now = time.monotonic()
            if now - last >= 0.1 or stop.is_set():
                for index in range(len(ports)):
                    for direction in ("down", "up"):
                        writer.writerow(
                            [
                                now,
                                index,
                                direction,
                                totals[index, direction, "bytes"],
                                totals[index, direction, "packets"],
                            ]
                        )
                samples.flush()
                last = now
        stats = struct.unpack("II", packet.getsockopt(263, 6, 8))
        dump(
            output / "capture.json",
            {
                "kernel_packets": stats[0],
                "kernel_drops": stats[1],
                "receive_buffer": packet.getsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF),
            },
        )
    packet.close()


class Proxy:
    """Transparent TCP proxy measuring actual stream bytes, not protobuf size."""

    def __init__(self, target, events):
        self.target = target
        self.events = events
        self.writers = set()
        self.bytes = [0, 0]
        self.accepted = 0

    async def accept(self, reader, writer):
        upstream = None
        self.accepted += 1
        self.events.append({"time": time.monotonic(), "event": "accept"})
        self.writers.add(writer)
        try:
            remote, upstream = await asyncio.open_connection(*self.target)
            self.writers.add(upstream)

            async def copy(source, dest, direction):
                while True:
                    chunk = await source.read(256 * 1024)
                    if not chunk:
                        break
                    self.bytes[direction] += len(chunk)
                    dest.write(chunk)
                    await dest.drain()

            tasks = [asyncio.create_task(copy(reader, upstream, 0)), asyncio.create_task(copy(remote, writer, 1))]
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        except OSError:
            pass
        finally:
            for stream in (writer, upstream):
                if stream is not None:
                    self.writers.discard(stream)
                    stream.close()

    def disconnect(self):
        self.events.append({"time": time.monotonic(), "event": "disconnect", "connections": len(self.writers)})
        for writer in list(self.writers):
            writer.transport.abort()


async def http(port, path):
    """One new HTTP/1.1 connection per request, including connect time."""
    writer = None
    try:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(f"GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".encode())
        await writer.drain()
        header = await reader.readuntil(b"\r\n\r\n")
        status = int(header.split(b" ", 2)[1])
        headers = dict(line.split(b":", 1) for line in header.lower().split(b"\r\n")[1:] if b":" in line)
        if b"content-length" in headers:
            body = await reader.readexactly(int(headers[b"content-length"]))
        elif b"chunked" in headers.get(b"transfer-encoding", b""):
            chunks = []
            while True:
                size = int((await reader.readline()).strip().split(b";", 1)[0], 16)
                if not size:
                    break
                chunks.append(await reader.readexactly(size))
                await reader.readexactly(2)
            body = b"".join(chunks)
        else:
            body = await reader.read()
        return status, body
    finally:
        if writer:
            writer.close()
            await writer.wait_closed()


async def metrics(port):
    status, body = await http(port, "/metrics")
    if not (status == 200):
        raise AssertionError()
    return {
        line.split()[0]: float(line.split()[1])
        for line in body.decode().splitlines()
        if line.startswith("adx_api_directory_") and "{" not in line
    }


async def synchronized(ports, previous):
    async with asyncio.timeout(180):
        while True:
            values = await asyncio.gather(*(metrics(port) for port in ports))
            if all(
                value.get("adx_api_directory_unsynchronized") == 0
                and value.get("adx_api_directory_applied_frames_total", 0) > before
                for value, before in zip(values, previous)
            ):
                return values
            await asyncio.sleep(0.05)


async def validate(port, count):
    token, index = "", 0
    digest = hashlib.sha256()
    while True:
        path = "/api/instances?pageSize=1000"
        if token:
            path += "&pageToken=" + urllib.parse.quote(token)
        status, body = await http(port, path)
        if not (status == 200):
            raise AssertionError((status, body[:300]))
        page = json.loads(body)
        for item in page["items"]:
            if not (item["id"] == f"environment-{index:06}"):
                raise AssertionError(item)
            if not (item["node_id"] == f"node-{index % min(count, 1000):04}"):
                raise AssertionError(item)
            if not (item["generation"] == index + 1 and item["revision"] == 1):
                raise AssertionError(item)
            digest.update(json.dumps(item, sort_keys=True).encode())
            index += 1
        token = page["nextPageToken"]
        if not token:
            break
    if not (index == count):
        raise AssertionError((index, count))
    return {"count": index, "sha256": digest.hexdigest()}


def process_sample(pid):
    stat = Path(f"/proc/{pid}/stat").read_text().split(") ", 1)[1].split()
    status = Path(f"/proc/{pid}/status").read_text().splitlines()
    high = next(int(line.split()[1]) * 1024 for line in status if line.startswith("VmHWM:"))
    return {
        "cpu_seconds": (int(stat[11]) + int(stat[12])) / os.sysconf("SC_CLK_TCK"),
        "rss_bytes": int(stat[21]) * os.sysconf("SC_PAGE_SIZE"),
        "hwm_bytes": high,
    }


def percentile(values, fraction):
    return sorted(values)[max(0, math.ceil(len(values) * fraction) - 1)] if values else None


def summarize_http(requests, phase, index, endpoint):
    """Keep all requests by start time; assert steady success only before the next phase."""
    selected = []
    for row in requests:
        if row["api"] != index or row["endpoint"] != endpoint:
            continue
        if phase["start"] <= row["start"] < phase["end"]:
            selected.append(row)
    completed = [row for row in selected if row["end"] <= phase["end"]]
    successful = [row for row in selected if row["status"] == 200]
    if phase["name"] == "baseline" or phase["name"].startswith("steady-"):
        if not completed or any(row["status"] != 200 for row in completed):
            raise AssertionError((phase["name"], index, endpoint, completed))
    if any(row["status"] not in (200, 503) for row in selected):
        raise AssertionError((phase["name"], index, endpoint))
    return {
        "statuses": dict(collections.Counter(row["status"] for row in selected)),
        "completed_within_phase_statuses": dict(collections.Counter(row["status"] for row in completed)),
        "cross_boundary_requests": len(selected) - len(completed),
        "success_p95_ms": percentile([(row["end"] - row["start"]) * 1000 for row in successful], 0.95),
        "success_p99_ms": percentile([(row["end"] - row["start"]) * 1000 for row in successful], 0.99),
        "scheduled_p99_ms": percentile([(row["end"] - row["scheduled"]) * 1000 for row in successful], 0.99),
        "dispatch_lag_p99_ms": percentile([(row["start"] - row["scheduled"]) * 1000 for row in selected], 0.99),
    }


async def run(args):
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    children, servers, background = [], [], []
    capture_stop, capture_ready = multiprocessing.Event(), multiprocessing.Event()
    capture_process = None
    samples, requests, phases, events = [], [], [], [[], [], []]
    sdk_reads = []
    pids = {"driver": os.getpid()}

    def start(name, command, env=None):
        with (output / f"{name}.log").open("w", encoding="utf-8") as handle:
            child = subprocess.Popen(command, stdout=handle, stderr=subprocess.STDOUT, env=env)
        children.append(child)
        pids[name] = child.pid
        return child

    async def sample():
        with (output / "resources.jsonl").open("w", encoding="utf-8") as resource_log:
            while True:
                value = {
                    "time": time.monotonic(),
                    "processes": {name: process_sample(pid) for name, pid in pids.items()},
                }
                samples.append(value)
                resource_log.write(json.dumps(value) + "\n")
                resource_log.flush()
                await asyncio.sleep(0.1)

    async def request(index, endpoint, scheduled):
        started = time.monotonic()
        try:
            status, body = await asyncio.wait_for(http(api_ports[index], endpoints[endpoint]), 35)
            error = "" if status == 200 else body[:200].decode(errors="replace")
        except (OSError, asyncio.IncompleteReadError) as exc:
            status, error = 0, str(exc)
        requests.append(
            {
                "api": index,
                "endpoint": endpoint,
                "scheduled": scheduled,
                "start": started,
                "end": time.monotonic(),
                "status": status,
                "error": error,
            }
        )

    async def load():
        pending = set()
        scheduled = time.monotonic()
        try:
            while True:
                for index in range(3):
                    for endpoint in endpoints:
                        task = asyncio.create_task(request(index, endpoint, scheduled))
                        pending.add(task)
                        task.add_done_callback(pending.discard)
                scheduled += 1 / args.rate
                await asyncio.sleep(max(0, scheduled - time.monotonic()))
        finally:
            await asyncio.gather(*pending)

    api_ports = [free_port() for _ in range(3)]
    metric_ports = [free_port() for _ in range(3)]
    proxy_ports = [free_port() for _ in range(3)]
    endpoints = {"list": "/api/instances?pageSize=100", "scheduler": "/global-scheduler/scheduling_queue"}
    try:
        redis_port = free_port()
        start(
            "redis", [args.redis, "--port", str(redis_port), "--bind", "127.0.0.1", "--save", "", "--appendonly", "no"]
        )
        await asyncio.sleep(0.5)
        env = dict(
            os.environ,
            ADX_DIRECTORY_SCALE_OUTPUT=str(output),
            ADX_DIRECTORY_SCALE_REDIS=f"redis://127.0.0.1:{redis_port}/",
            ADX_DIRECTORY_SCALE_RECORDS=str(args.records),
        )
        fixture = start(
            "coordinator", [args.fixture, "serve_persistent_directory", "--ignored", "--exact", "--nocapture"], env
        )
        async with asyncio.timeout(180):
            while not (output / "coordinator.json").exists():
                if fixture.poll() is not None:
                    raise AssertionError("fixture exited; see coordinator.log")
                await asyncio.sleep(0.2)
        coordinator = json.loads((output / "coordinator.json").read_text())
        host, port = coordinator["address"].split(":")
        proxies = [Proxy((host, int(port)), event) for event in events]
        for proxy, port in zip(proxies, proxy_ports):
            servers.append(await asyncio.start_server(proxy.accept, "127.0.0.1", port))
        capture_process = multiprocessing.Process(
            target=capture, args=(output, proxy_ports, capture_stop, capture_ready)
        )
        capture_process.start()
        pids["capture"] = capture_process.pid
        async with asyncio.timeout(10):
            while not capture_ready.is_set():
                await asyncio.sleep(0.05)
        background.append(asyncio.create_task(sample()))
        initial_start = time.monotonic()
        for index in range(3):
            config = {
                "listen": f"127.0.0.1:{api_ports[index]}",
                "metrics_listen": f"127.0.0.1:{metric_ports[index]}",
                "coordinator_address": f"http://127.0.0.1:{proxy_ports[index]}",
                "internal_security": "network",
                "loopback_http": True,
                "unauthenticated_tenant": "tenant",
                "ingress_mode": "standalone",
                "rpc_timeout_seconds": 30,
                "cache_entries": 4096,
                "auth_cache_ttl_seconds": 1,
                "shutdown_timeout_seconds": 2,
            }
            config_path = output / f"api-{index}.json"
            dump(config_path, config)
            start(
                f"api-{index}",
                [args.apiserver, "--config", str(config_path)],
                dict(os.environ, TOKIO_WORKER_THREADS="2", RUST_LOG="warn"),
            )
        await asyncio.sleep(1)
        current = await synchronized(metric_ports, [0, 0, 0])
        phases.append({"name": "startup", "start": initial_start, "end": time.monotonic(), "metrics": current})
        before = await asyncio.gather(*(validate(port, args.records) for port in api_ports))
        if not (len({item["sha256"] for item in before}) == 1):
            raise AssertionError()
        load_task = asyncio.create_task(load())
        background.append(load_task)
        start_time = time.monotonic()
        await asyncio.sleep(args.seconds)
        phases.append({"name": "baseline", "start": start_time, "end": time.monotonic()})
        for index in range(args.rounds):
            previous = [value["adx_api_directory_applied_frames_total"] for value in current]
            byte_before = [proxy.bytes.copy() for proxy in proxies]
            start_time = time.monotonic()
            for proxy in proxies:
                proxy.disconnect()
            sdk_task = None
            if args.sdk_read_retries:
                from directory_sdk_reads import reconnect_reads
                sdk_task = asyncio.create_task(reconnect_reads(api_ports, start_time, output, index + 1))
            current = await synchronized(metric_ports, previous)
            phases.append(
                {
                    "name": f"reconnect-{index + 1}",
                    "start": start_time,
                    "end": time.monotonic(),
                    "socket_bytes": [
                        [after - old for after, old in zip(proxy.bytes, prior)]
                        for proxy, prior in zip(proxies, byte_before)
                    ],
                    "metrics": current,
                }
            )
            start_time = time.monotonic()
            await asyncio.sleep(args.seconds)
            phases.append({"name": f"steady-{index + 1}", "start": start_time, "end": time.monotonic()})
            if sdk_task is not None:
                sdk_reads.extend(await sdk_task)
        load_task.cancel()
        await asyncio.gather(load_task, return_exceptions=True)
        background.remove(load_task)
        after = await asyncio.gather(*(validate(port, args.records) for port in api_ports))
        if not (before == after):
            raise AssertionError()
        if not (all(child.poll() is None for child in children)):
            raise AssertionError("service process exited")
        await asyncio.sleep(0.2)
        capture_stop.set()
        await asyncio.to_thread(capture_process.join, 5)
        if not (capture_process.exitcode == 0):
            raise AssertionError()
        if not (json.loads((output / "capture.json").read_text())["kernel_drops"] == 0):
            raise AssertionError("capture dropped packets")
        with (output / "requests.jsonl").open("w", encoding="utf-8") as request_log:
            request_log.writelines(json.dumps(row) + "\n" for row in sorted(requests, key=lambda row: row["start"]))
        dump(output / "phases.json", phases)
        dump(output / "connections.json", events)
        dump(output / "validation.json", {"before": before, "after": after, "pids": pids})
        summaries = []
        with (output / "network.csv").open(encoding="utf-8") as network_log:
            network = list(csv.DictReader(network_log))
        for phase in phases:
            duration = phase["end"] - phase["start"]
            summary = {**phase, "duration_seconds": duration, "http": {}, "resources": {}, "network": {}}
            for index in range(3):
                for endpoint in endpoints:
                    summary["http"][f"api-{index}/{endpoint}"] = summarize_http(requests, phase, index, endpoint)
            relevant = [row for row in samples if phase["start"] <= row["time"] <= phase["end"]]
            if len(relevant) >= 2:
                interval = relevant[-1]["time"] - relevant[0]["time"]
                for name in pids:
                    values = [row["processes"][name] for row in relevant if name in row["processes"]]
                    summary["resources"][name] = {
                        "cpu_percent_one_core": (values[-1]["cpu_seconds"] - values[0]["cpu_seconds"]) / interval * 100,
                        "max_sampled_rss_bytes": max(value["rss_bytes"] for value in values),
                        "hwm_bytes": values[-1]["hwm_bytes"],
                    }
            for index in range(3):
                for direction in ("up", "down"):
                    entries = [row for row in network if int(row["api"]) == index and row["direction"] == direction]
                    left = [row for row in entries if float(row["monotonic"]) <= phase["start"]]
                    right = [row for row in entries if float(row["monotonic"]) <= phase["end"]]
                    size = int(right[-1]["l3_bytes"]) - (int(left[-1]["l3_bytes"]) if left else 0) if right else 0
                    summary["network"][f"api-{index}/{direction}"] = {
                        "l3_bytes": size,
                        "mbit_per_second": size * 8 / duration / 1e6,
                    }
            summaries.append(summary)
        frames = [json.loads(line) for line in (output / "directory-frames.jsonl").read_text().splitlines()]
        groups = collections.defaultdict(list)
        for frame in frames:
            groups[frame["subscription"]].append(frame)
        if not (len(groups) == 3 * (args.rounds + 1)):
            raise AssertionError(len(groups))
        for group in groups.values():
            if not ({(frame["epoch"], frame["revision"]) for frame in group} == {
                (coordinator["epoch"], coordinator["revision"])
            }):
                raise AssertionError()
            if not ([frame["index"] for frame in group] == list(range(len(group)))):
                raise AssertionError()
            if not (sum(frame["upserts"] for frame in group) == args.records):
                raise AssertionError()
            if not (max(frame["encoded_bytes"] for frame in group) <= 2 * 1024 * 1024):
                raise AssertionError()
            if args.records == 100000:
                if not (sum(frame["encoded_bytes"] for frame in group) > 64 * 1024 * 1024):
                    raise AssertionError()
        dump(
            output / "summary.json",
            {
                "arguments": vars(args) | {"output": str(output)},
                "http_window": "Grouped by request start; steady checks require completion within the same phase",
                "phases": summaries,
                "subscriptions": len(groups),
                "frames_per_subscription": len(next(iter(groups.values()))),
                "max_frame_bytes": max(frame["encoded_bytes"] for frame in frames),
                "encoded_bytes_per_subscription": sum(
                    frame["encoded_bytes"] for frame in frames if frame["subscription"] == 0
                ),
                "result": "passed",
            },
        )
        if args.sdk_read_retries:
            from directory_sdk_reads import summarize
            summarize(sdk_reads, output)
        LOG.info("PASS: %s", output / "summary.json")
    finally:
        dump(output / "phases.json", phases)
        dump(output / "connections.json", events)
        with (output / "requests.jsonl").open("w", encoding="utf-8") as request_log:
            request_log.writelines(json.dumps(row) + "\n" for row in sorted(requests, key=lambda row: row["start"]))
        for task in background:
            task.cancel()
        await asyncio.gather(*background, return_exceptions=True)
        capture_stop.set()
        if capture_process:
            await asyncio.to_thread(capture_process.join, 5)
        for server in servers:
            server.close()
        for child in reversed(children):
            if child.poll() is None:
                child.send_signal(signal.SIGTERM)
        for child in children:
            try:
                await asyncio.to_thread(child.wait, timeout=5)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixture", required=True)
    parser.add_argument("--apiserver", required=True)
    parser.add_argument("--redis", default="/usr/local/bin/redis-server")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--records", type=int, default=100000)
    parser.add_argument("--sdk-read-retries", action="store_true", help="also measure real SDK list retries")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--seconds", type=float, default=10)
    parser.add_argument("--rate", type=float, default=50, help="requests/sec per endpoint per API process")
    arguments = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    asyncio.run(run(arguments))


if __name__ == "__main__":
    main()
