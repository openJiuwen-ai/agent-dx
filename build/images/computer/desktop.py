"""Authenticated ingress is the only network peer of the desktop service."""

import asyncio
import contextlib
import json
import logging
import re
import secrets
import signal
import sys
import time
from collections import OrderedDict
from dataclasses import dataclass
from pathlib import Path

from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

from protocol import MAX_AGE, SCREEN, Geometry, Invalid, Journal, check_action, identifier, require
from x11 import Screen, capture

ROOT = Path("/tmp/adx-workload")
ROUTES = {9224: "/v1/actions", 9225: "/v1/frames"}


@dataclass
class Frame:
    geometry: Geometry
    focus: int
    refs: dict
    created: float


class Desktop:
    def __init__(self, sources):
        self.sources = sources
        self.screen = Screen()
        self.frames = OrderedDict()
        self.journal = Journal()
        self.clients = {}
        self.tasks = set()
        self.paused = False
        self.epoch = None
        self.capturing = asyncio.Lock()
        self.capture_task = None
        self.control = asyncio.Lock()

    def authorize(self, connection, request):
        port = connection.local_address[1]
        epochs = request.headers.get_all("X-ADX-Execution")
        valid = len(epochs) == 1 and re.fullmatch("[a-f0-9]{64}", epochs[0])
        if connection.remote_address[0] not in self.sources or "Origin" in request.headers:
            return connection.respond(403, "untrusted peer")
        if not valid or request.path != ROUTES[port] or self.paused:
            return connection.respond(403, "inactive service")
        if self.epoch and self.epoch != epochs[0]:
            return connection.respond(403, "stale execution")
        if port in self.clients:
            return connection.respond(409, "service busy")
        self.epoch = epochs[0]
        return None

    async def observe(self, connection, data):
        require(data.get("type") in ("screenshot", "zoom"), "unsupported_observation")
        require(data.keys() <= {"id", "region", "type", "maxSide"})
        require(data["type"] != "zoom" or "region" in data)
        geometry = Geometry(data)
        async with self.capturing:
            start = time.monotonic()
            focus = self.screen.active()
            # A disconnected receiver can cancel the coroutine, but not a
            # running Xlib call. Bound it to one and drain it before freezing.
            await self.drain_capture()
            self.capture_task = asyncio.create_task(asyncio.to_thread(capture, geometry))
            image, cost = await asyncio.shield(self.capture_task)
            self.capture_task = None
            require(focus == self.screen.active(), "focus_changed")
            refs = self.screen.windows()
            frame_id = secrets.token_hex(16)
            self.frames[frame_id] = Frame(geometry, focus, refs, start)
            if len(self.frames) > 32:
                self.frames.popitem(last=False)
            windows = [{"ref": ref, "class": name, "active": wid == focus} for ref, (wid, name) in refs.items()]
            meta = {
                "id": data["id"],
                "frameId": frame_id,
                "execution": self.epoch,
                "screen": SCREEN,
                "size": geometry.size,
                "region": geometry.region,
                "focus": focus,
                "format": "png",
                "expiresInMs": max(0, int((MAX_AGE + start - time.monotonic()) * 1000)),
                "windows": windows,
                "accessibility": "window_only",
                "bytes": len(image),
                **cost,
            }
            await connection.send(json.dumps(meta))
            await connection.send(image)

    def recent(self, frame):
        require(frame and time.monotonic() - frame.created < MAX_AGE, "stale_frame")

    async def execute(self, data):
        result = self.journal.lookup(data)
        if result:
            return result
        if data.get("type") == "receipt":
            raise Invalid("receipt_unknown")
        require(set(data) == {"id", "frameId", "actions"})
        frame = self.frames.get(identifier(data["frameId"]))
        self.recent(frame)
        steps = data["actions"]
        require(isinstance(steps, list) and 1 <= len(steps) <= 16)
        for step in steps:
            check_action(frame.geometry, step)
        result = {"id": data["id"], "status": "unknown", "completed": []}
        self.journal.record(data, result)
        try:
            async with asyncio.timeout(5):
                for step in steps:
                    self.recent(frame)
                    require(not self.paused, "paused")
                    start = time.monotonic()
                    receipt = await self.screen.step(frame, step)
                    elapsed = round((time.monotonic() - start) * 1000, 2)
                    result["completed"].append({"type": step["type"], "ms": elapsed, **receipt})
                    logging.info("action=%s effect=%s ms=%s", step["type"], receipt["effect"], elapsed)
            result["status"] = "completed"
        except Invalid as exc:
            result.update(status="stopped", error=str(exc))
        except TimeoutError:
            result["error"] = "action_timeout"
        finally:
            self.screen.release()
        return result

    async def dispatch(self, connection, raw, port):
        request_id = None
        try:
            require(isinstance(raw, str))
            data = json.loads(raw)
            require(isinstance(data, dict))
            request_id = identifier(data.get("id"))
            require(not self.paused, "paused")
            if port == 9225:
                await self.observe(connection, data)
                return
            response = await self.execute(data)
        except (RecursionError, ValueError) as exc:
            code = str(exc) if isinstance(exc, Invalid) else "invalid_request"
            response = {"id": request_id, "status": "rejected", "error": code}
        await connection.send(json.dumps(response))

    async def receive(self, connection, port):
        async for raw in connection:
            if self.paused:
                return
            await self.dispatch(connection, raw, port)

    async def handle(self, connection):
        port = connection.local_address[1]
        if self.paused or port in self.clients:
            await connection.close(1013)
            return
        if connection.request.headers.get_all("X-ADX-Execution") != [self.epoch]:
            await connection.close(1008)
            return
        self.clients[port] = connection
        reader = asyncio.create_task(self.receive(connection, port))
        self.tasks.add(reader)
        closed = asyncio.create_task(connection.wait_closed())
        try:
            await asyncio.wait([reader, closed], return_when=asyncio.FIRST_COMPLETED)
        finally:
            reader.cancel()
            closed.cancel()
            try:
                with contextlib.suppress(asyncio.CancelledError, ConnectionClosed):
                    await reader
            finally:
                if port == 9224:
                    self.screen.release()
                    self.screen.clear_clipboard()
                self.tasks.discard(reader)
                self.clients.pop(port, None)

    async def drain_capture(self):
        if self.capture_task is not None:
            await asyncio.shield(self.capture_task)
            self.capture_task = None

    async def quiesce(self):
        self.paused = True
        for task in self.tasks:
            task.cancel()
        for connection in list(self.clients.values()):
            connection.transport.abort()
        async with asyncio.timeout(3):
            await self.drain_capture()
            while self.clients:
                await asyncio.sleep(0.01)
        self.screen.release()
        self.screen.clear_clipboard()
        self.frames.clear()

    async def checkpoint(self, reader, writer):
        try:
            async with self.control:
                command = await asyncio.wait_for(reader.readline(), 1)
                if command == b"prepare\n":
                    await self.quiesce()
                elif command in (b"restore\n", b"continue\n"):
                    self.frames.clear()
                    self.screen.release()
                    if command == b"restore\n":
                        self.epoch = None
                    await asyncio.to_thread(capture, Geometry({"region": [0, 0, 1, 1]}))
                    self.paused = False
                else:
                    return
                logging.info(
                    "checkpoint=%s held=%d connections=%d",
                    command.strip().decode(),
                    len(self.screen.held),
                    len(self.clients),
                )
                writer.write(b"ok\n")
                await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    async def run(self):
        stop = asyncio.Event()
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)
        self.screen.move((640, 400))
        await asyncio.to_thread(capture, Geometry({}))
        async with contextlib.AsyncExitStack() as stack:
            control = await asyncio.start_unix_server(self.checkpoint, ROOT / "checkpoint.sock")
            await stack.enter_async_context(control)
            for port in ROUTES:
                server = await serve(
                    self.handle,
                    "0.0.0.0",
                    port,
                    process_request=self.authorize,
                    compression=None,
                    max_size=32768,
                    max_queue=1,
                    close_timeout=1,
                )
                await stack.enter_async_context(server)
            (ROOT / "ready").touch()
            while not stop.is_set():
                try:
                    await asyncio.wait_for(stop.wait(), 2)
                except TimeoutError:
                    self.screen.active()
            await self.quiesce()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    logging.getLogger("websockets").setLevel(logging.ERROR)
    asyncio.run(Desktop(set(sys.argv[1].split(","))).run())
