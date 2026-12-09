"""ACP adapter tests against a real local WebSocket server (websockets lib)."""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(1, str(Path(__file__).resolve().parents[1] / "src"))

import httpx  # noqa: E402
from websockets.asyncio.server import serve  # noqa: E402
from websockets.exceptions import ConnectionClosed  # noqa: E402

from adx_run import (  # noqa: E402
    AdxRun,
    BindingOptions,
    ConnectionConfig,
    HarnessConfig,
    RunConfig,
    TemplateRef,
)
from adx_run.adapters import AdapterRequest  # noqa: E402
from adx_run.adapters.acp import AcpAdapter  # noqa: E402
from adx_run.errors import (  # noqa: E402
    InvalidStateError,
    OutcomeUnknownError,
    PlanValidationError,
    TransportError,
)
from adx_run.transport import BindingGuardrail, DataPlaneTransport  # noqa: E402

TOKEN = "tenant-token-abcdef0123456789"
#: JSON-RPC id of the permission request the harness sends mid-turn.
PERMISSION_REQUEST_ID = 10_000


def _frame(message_id, result):
    return json.dumps({"jsonrpc": "2.0", "id": message_id, "result": result})


class AcpHarness:
    """A minimal ACP v1 server: initialize, session/new, prompt turns, cancel.

    A prompt turn follows the protocol: ``session/update`` notifications
    first, then the ``session/prompt`` response carrying its ``stopReason``;
    the connection then stays open for the next turn. ``late_updates`` models
    the deviation of an agent that answers first and keeps sending after.
    """

    def __init__(
        self,
        *,
        updates=0,
        delay_seconds=0.0,
        delay_from=1,
        fail_prompt=False,
        stop_reason="end_turn",
        late_updates=0,
        close_on_handshake=False,
        close_on_prompt=False,
        close_after_answer=False,
        never_answer=False,
        silent_prompt=False,
        cancel_stops=False,
        ask_permission=False,
        handshake_delay=0.0,
        raw_frames=(),
    ):
        self.updates = updates
        self.delay_seconds = delay_seconds
        #: First turn (1-based) the delay applies to: earlier turns answer at once.
        self.delay_from = delay_from
        self.fail_prompt = fail_prompt
        self.stop_reason = stop_reason
        self.late_updates = late_updates
        #: Frames sent verbatim before the prompt answer: a broken peer.
        self.raw_frames = tuple(raw_frames)
        self.close_on_handshake = close_on_handshake
        #: Seconds the agent takes to answer each handshake request.
        self.handshake_delay = handshake_delay
        self.close_on_prompt = close_on_prompt
        #: Close the connection shortly after answering a prompt: a server
        #: that drops the session while the client drains the turn boundary.
        self.close_after_answer = close_after_answer
        #: Stream the updates but never answer the prompt: an abandoned turn
        #: the agent leaves unresolved forever.
        self.never_answer = never_answer
        self.silent_prompt = silent_prompt
        self.cancel_stops = cancel_stops
        self.ask_permission = ask_permission
        #: Set once the client answered the permission request of the current turn.
        self.permission_answered = asyncio.Event()
        self.received: list[dict] = []
        self.prompts: list[dict] = []
        self.cancel_received = False
        self.session_id = "sess-1"
        #: Request path of the latest WebSocket handshake.
        self.request_path = ""
        self.port: int = 0
        #: JSON-RPC id of the prompt currently being answered, if any.
        self._answer_pending: int | None = None
        self._server = None

    async def start(self):
        self._server = await serve(self._handler, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def stop(self):
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    async def _update(self, websocket, turn: int, index: int):
        await websocket.send(json.dumps({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": self.session_id,
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": f"turn{turn}-part-{index}"},
                },
            },
        }))

    async def _answer(self, websocket, message_id: int):
        await websocket.send(_frame(message_id, {"stopReason": self.stop_reason}))

    async def _handler(self, websocket):
        self.request_path = websocket.request.path
        async for raw in websocket:
            message = json.loads(raw)
            self.received.append(message)
            if message.get("id") == PERMISSION_REQUEST_ID:
                self.permission_answered.set()
                continue
            if "id" not in message:
                if message.get("method") == "session/cancel":
                    self.cancel_received = True
                    if self.cancel_stops and self._answer_pending is not None:
                        pending, self._answer_pending = self._answer_pending, None
                        await websocket.send(_frame(pending, {"stopReason": "cancelled"}))
                continue
            method = message.get("method")
            if method in ("initialize", "session/new") and self.handshake_delay:
                await asyncio.sleep(self.handshake_delay)
            if method == "initialize":
                if self.close_on_handshake:
                    await websocket.close()
                    return
                await websocket.send(_frame(message["id"], {
                    "protocolVersion": 1,
                    "agentCapabilities": {"loadSession": False},
                }))
            elif method == "session/new":
                await websocket.send(
                    _frame(message["id"], {"sessionId": self.session_id, "mode": "primary"})
                )
            elif method == "session/prompt":
                self.prompts.append(message)
                if self.close_on_prompt:
                    await websocket.close()
                    return
                if self.raw_frames:
                    for frame in self.raw_frames:
                        await websocket.send(frame)
                    if self.silent_prompt:
                        continue  # the violation stands: no answer ever comes
                    await self._answer(websocket, message["id"])
                    continue
                if self.silent_prompt:
                    continue  # received, but never answered
                if self.fail_prompt:
                    await websocket.send(json.dumps({
                        "jsonrpc": "2.0",
                        "id": message["id"],
                        "error": {"code": -32601, "message": "session/prompt not available"},
                    }))
                    continue
                turn = len(self.prompts)
                if self.late_updates:
                    await self._answer(websocket, message["id"])
                    await asyncio.sleep(max(self.delay_seconds, 0.05))
                    for index in range(self.late_updates):
                        await self._update(websocket, turn, index)
                    continue
                # The turn runs beside the read loop, so a cancel (or any other
                # frame) sent while the agent streams is still received.
                asyncio.create_task(self._run_turn(websocket, message["id"], turn))

    async def _run_turn(self, websocket, message_id: int, turn: int):
        try:
            self._answer_pending = message_id
            if self.ask_permission:
                await self._ask_permission(websocket)
            for index in range(self.updates):
                if self.delay_seconds and turn >= self.delay_from:
                    await asyncio.sleep(self.delay_seconds)
                if self._answer_pending is None:
                    return  # cancelled: the answer already went out
                await self._update(websocket, turn, index)
            if self._answer_pending is not None:
                self._answer_pending = None
                if not self.never_answer:
                    await self._answer(websocket, message_id)
            if self.close_after_answer:
                await asyncio.sleep(0.05)
                await websocket.close()
        except ConnectionClosed:
            pass  # the client closed the connection mid-turn

    async def _ask_permission(self, websocket):
        """Ask the client for a permission, as an agent does before a tool call.

        Like a real agent, the turn waits for the reply. The bound only keeps
        a client that never answers from hanging the test.
        """
        await websocket.send(json.dumps({
            "jsonrpc": "2.0",
            "id": PERMISSION_REQUEST_ID,
            "method": "session/request_permission",
            "params": {"sessionId": self.session_id, "toolCall": {"toolCallId": "call-1"}, "options": []},
        }))
        try:
            await asyncio.wait_for(self.permission_answered.wait(), timeout=1.0)
        except asyncio.TimeoutError:
            return  # never answered: the turn stays unfinished

    def make_connector(self, headers_capture: list | None = None):
        async def connector(url: str, headers: dict[str, str]):
            from websockets.asyncio.client import connect

            if headers_capture is not None:
                headers_capture.append((url, dict(headers)))
            return await connect(f"ws://127.0.0.1:{self.port}/")

        return connector

    def bound_transport(self, binding_id=None, timeout_seconds=30.0, connector=None):
        """A transport whose WebSocket connector targets this harness unless one is given."""
        client = httpx.AsyncClient(
            base_url="http://gateway.example:8443",
            transport=httpx.MockTransport(lambda request: httpx.Response(200, json={})),
            follow_redirects=False,
        )
        return (
            DataPlaneTransport(
                client,
                template="assistant",
                reference="prod",
                timeout_seconds=timeout_seconds,
                token=TOKEN,
                guardrail=BindingGuardrail(binding_id) if binding_id else None,
                ws_connector=connector or self.make_connector(),
            ),
            client,
        )


def make_transport(ws_connector, reference="prod"):
    client = httpx.AsyncClient(
        base_url="http://gateway.example:8443",
        transport=httpx.MockTransport(lambda request: httpx.Response(200, json={})),
        follow_redirects=False,
    )
    transport = DataPlaneTransport(
        client,
        template="assistant",
        reference=reference,
        timeout_seconds=30.0,
        token=TOKEN,
        ws_connector=ws_connector,
    )
    return transport, client


def texts(events):
    return [event.data["update"]["content"]["text"] for event in events]


class ProxyFreeTestCase(unittest.IsolatedAsyncioTestCase):
    """A test case whose WebSocket connections ignore the proxy environment.

    The WebSocket client honors the proxy variables; these tests connect to a
    local harness and must not depend on (or be routed away by) whatever proxy
    the machine running them declares.
    """

    def setUp(self):
        # NO_PROXY rides along: an inherited "[::1]" entry makes httpx's
        # proxy-bypass parsing fail before any connection is attempted.
        names = (
            "HTTP_PROXY",
            "HTTPS_PROXY",
            "ALL_PROXY",
            "NO_PROXY",
            "http_proxy",
            "https_proxy",
            "all_proxy",
            "no_proxy",
        )
        patcher = mock.patch.dict(os.environ, {name: "" for name in names})
        patcher.start()
        self.addCleanup(patcher.stop)


class AcpInvokeTests(ProxyFreeTestCase):
    async def test_initialize_prompt_and_updates_flow(self):
        harness = await AcpHarness(updates=3).start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            result = await adapter.invoke(transport, AdapterRequest(input={"prompt": "hello"}, request_id="req-1"))
            await adapter.close()
            await client.aclose()
            self.assertEqual(result.status, "succeeded")
            self.assertEqual(result.output, {"stopReason": "end_turn"})
            self.assertEqual(result.metadata["session_id"], "sess-1")
            self.assertEqual(result.ids.invocation_id, "req-1")
            # Every update that preceded the response is delivered with it.
            self.assertEqual(texts(result.events), ["turn1-part-0", "turn1-part-1", "turn1-part-2"])
            methods = [message.get("method") for message in harness.received]
            self.assertEqual(methods[:3], ["initialize", "session/new", "session/prompt"])
            self.assertEqual(harness.received[0]["params"]["protocolVersion"], 1)
        finally:
            await harness.stop()

    async def test_standard_turn_ends_at_the_response_on_a_kept_open_connection(self):
        # Nothing follows the response (no stream/finish, no close): the turn
        # is over at the terminal response, not at some later signal.
        harness = await AcpHarness(updates=5, delay_seconds=0.02).start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            result = await asyncio.wait_for(
                adapter.invoke(transport, AdapterRequest(input={"prompt": "hello"})), timeout=2
            )
            events = [
                event
                async for event in adapter.stream(transport, AdapterRequest(input={"prompt": "again"}))
            ]
            await adapter.close()
            await client.aclose()
            self.assertEqual(len(result.events), 5)
            self.assertEqual(texts(events), [f"turn2-part-{index}" for index in range(5)])
        finally:
            await harness.stop()

    async def test_turn_without_updates_returns_no_events(self):
        harness = await AcpHarness(updates=0).start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            result = await asyncio.wait_for(
                adapter.invoke(transport, AdapterRequest(input={"prompt": "x"})), timeout=2
            )
            await adapter.close()
            await client.aclose()
            self.assertEqual(result.status, "succeeded")
            self.assertEqual(result.events, ())
        finally:
            await harness.stop()

    async def test_consecutive_turns_keep_their_own_events(self):
        harness = await AcpHarness(updates=2).start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            first = await adapter.invoke(transport, AdapterRequest(input={"prompt": "one"}))
            second = await adapter.invoke(transport, AdapterRequest(input={"prompt": "two"}))
            await adapter.close()
            await client.aclose()
            self.assertEqual(texts(first.events), ["turn1-part-0", "turn1-part-1"])
            self.assertEqual(texts(second.events), ["turn2-part-0", "turn2-part-1"])
        finally:
            await harness.stop()

    async def test_updates_after_the_response_belong_to_no_turn(self):
        # A non-compliant agent answers first and sends its updates afterwards.
        harness = await AcpHarness(late_updates=2).start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            with self.assertLogs("adx_run.adapters.acp", level="WARNING") as logs:
                first = await asyncio.wait_for(
                    adapter.invoke(transport, AdapterRequest(input={"prompt": "one"})), timeout=2
                )
                await asyncio.sleep(0.3)  # the late frames of turn 1 arrive here
                second = await adapter.invoke(transport, AdapterRequest(input={"prompt": "two"}))
            await adapter.close()
            await client.aclose()
            self.assertEqual(first.events, ())
            # Turn 2 never inherits what the agent sent after turn 1's response.
            self.assertEqual(second.events, ())
            self.assertEqual(sum("outside a prompt turn" in line for line in logs.output), 2)
        finally:
            await harness.stop()

    async def test_prompt_error_maps_to_failed_result(self):
        harness = await AcpHarness(fail_prompt=True).start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            result = await adapter.invoke(transport, AdapterRequest(input={"prompt": "x"}))
            await adapter.close()
            await client.aclose()
            self.assertEqual(result.status, "failed")
            self.assertEqual(result.error.code, "acp.method_not_found")
            self.assertIn("not available", result.error.message)
        finally:
            await harness.stop()

    async def test_agent_permission_request_is_answered_cancelled_and_reported(self):
        # The agent asks for permission mid-turn and waits: the SDK answers at
        # once, fail closed, instead of leaving the agent to time out.
        harness = await AcpHarness(ask_permission=True).start()
        try:
            transport, client = harness.bound_transport(binding_id="demo", timeout_seconds=3.0)
            adapter = AcpAdapter()
            result = await adapter.invoke(transport, AdapterRequest(input={"prompt": "x"}))
            await adapter.close()
            await client.aclose()
        finally:
            await harness.stop()
        self.assertEqual(result.status, "succeeded")
        self.assertEqual([event.kind for event in result.events], ["acp.session/request_permission"])
        reply = next(message for message in harness.received if message.get("id") == PERMISSION_REQUEST_ID)
        self.assertEqual(reply["result"], {"outcome": {"outcome": "cancelled"}})

    async def test_session_reuse_across_invocations(self):
        harness = await AcpHarness(updates=1).start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            first = await adapter.invoke(transport, AdapterRequest(input={"prompt": "one"}))
            second = await adapter.invoke(transport, AdapterRequest(input={"prompt": "two"}))
            await adapter.close()
            await client.aclose()
            self.assertEqual(first.status, second.status, "succeeded")
            # One initialize + one session/new, then two prompts.
            methods = [message.get("method") for message in harness.received]
            self.assertEqual(
                [m for m in methods if m in ("initialize", "session/new", "session/prompt")],
                ["initialize", "session/new", "session/prompt", "session/prompt"],
            )
        finally:
            await harness.stop()

    async def test_input_cannot_point_the_prompt_at_another_session(self):
        # The session is the one this adapter opened: a prompt naming another
        # session id is refused before anything is sent.
        harness = await AcpHarness(updates=0).start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            other = AdapterRequest(input={"prompt": "x", "sessionId": "someone-elses"})
            with self.assertRaises(PlanValidationError):
                await adapter.invoke(transport, other)
            with self.assertRaises(PlanValidationError):
                async for _event in adapter.stream(transport, other):
                    pass
            await adapter.close()
            await client.aclose()
            self.assertEqual(harness.received, [])
        finally:
            await harness.stop()

    async def test_input_validation_fails_closed(self):
        harness = await AcpHarness().start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            with self.assertRaises(PlanValidationError):
                await adapter.invoke(transport, AdapterRequest(input={"no": "prompt"}))
            await adapter.close()
            await client.aclose()
        finally:
            await harness.stop()

    async def test_transport_headers_reach_the_ws_connection(self):
        harness = await AcpHarness(updates=0).start()
        captured: list = []
        try:
            transport, client = make_transport(harness.make_connector(captured))
            adapter = AcpAdapter()
            await adapter.invoke(transport, AdapterRequest(input={"prompt": "x"}))
            await adapter.close()
            await client.aclose()
            url, headers = captured[0]
            self.assertEqual(headers["x-adx-auth"], f"Bearer {TOKEN}")
        finally:
            await harness.stop()

    async def test_handshake_uses_the_request_path_and_business_headers(self):
        harness = await AcpHarness(updates=0).start()
        captured: list = []
        try:
            transport, client = make_transport(harness.make_connector(captured))
            adapter = AcpAdapter()
            await adapter.invoke(
                transport,
                AdapterRequest(input={"prompt": "x"}, path="/my/ws", headers=(("X-Demo", "hi"),)),
            )
            await adapter.close()
            await client.aclose()
            url, headers = captured[0]
            self.assertEqual(
                url, "ws://gateway.example:8443/agent/ws/my/ws?target=urn%3Aadx%3Atemplate%3Aassistant%3Aprod"
            )
            self.assertEqual(headers["X-Demo"], "hi")
        finally:
            await harness.stop()

    async def test_reused_connection_rejects_another_path_or_headers(self):
        harness = await AcpHarness(updates=0).start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            first = AdapterRequest(input={"prompt": "x"}, path="/my/ws", headers=(("X-Demo", "hi"),))
            await adapter.invoke(transport, first)
            for changed in (
                AdapterRequest(input={"prompt": "y"}, path="/other", headers=(("X-Demo", "hi"),)),
                AdapterRequest(input={"prompt": "y"}, path="/my/ws"),
            ):
                with self.assertRaises(PlanValidationError):
                    await adapter.invoke(transport, changed)
            # The handshake values themselves may be reused for later prompts.
            self.assertEqual(
                (
                    await adapter.invoke(
                        transport,
                        AdapterRequest(input={"prompt": "z"}, path="/my/ws", headers=(("X-Demo", "hi"),)),
                    )
                ).status,
                "succeeded",
            )
            await adapter.close()
            await client.aclose()
        finally:
            await harness.stop()

    async def test_session_runs_over_the_default_connector(self):
        # No custom connector: the production path, plaintext allowed explicitly.
        harness = await AcpHarness(updates=1).start()
        client = httpx.AsyncClient(base_url=f"http://127.0.0.1:{harness.port}")
        try:
            transport = DataPlaneTransport(client, template="assistant", reference="prod", timeout_seconds=30.0)
            adapter = AcpAdapter()
            try:
                result = await adapter.invoke(transport, AdapterRequest(input={"prompt": "x"}))
            finally:
                await adapter.close()
            self.assertEqual(result.status, "succeeded")
            self.assertEqual(texts(result.events), ["turn1-part-0"])
            # The gateway route and the one-piece target value reach the server.
            path, _, query = harness.request_path.partition("?")
            self.assertEqual(path, "/agent/ws/")
            self.assertIn("target=urn%3Aadx%3Atemplate%3Aassistant%3Aprod", query)
        finally:
            await client.aclose()
            await harness.stop()


class AcpCancelTests(ProxyFreeTestCase):
    async def test_confirmed_cancel_is_reported_as_cancelled(self):
        # The agent acknowledges session/cancel by answering the prompt with
        # stopReason=cancelled: that is a confirmed cancellation, not a success.
        harness = await AcpHarness(updates=20, delay_seconds=0.05, cancel_stops=True).start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            task = asyncio.create_task(adapter.invoke(transport, AdapterRequest(input={"prompt": "long"})))
            while not harness.prompts:
                await asyncio.sleep(0.01)
            await adapter.cancel(transport)
            result = await asyncio.wait_for(task, timeout=2)
            await adapter.close()
            await client.aclose()
            self.assertEqual(result.status, "cancelled")
            self.assertEqual(result.output, {"stopReason": "cancelled"})
            self.assertIsNone(result.error)
            self.assertLess(len(result.events), 20)
        finally:
            await harness.stop()

    async def test_refusal_is_a_business_failure(self):
        harness = await AcpHarness(stop_reason="refusal").start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            result = await adapter.invoke(transport, AdapterRequest(input={"prompt": "x"}))
            await adapter.close()
            await client.aclose()
            self.assertEqual(result.status, "failed")
            self.assertEqual(result.error.code, "acp.refusal")
        finally:
            await harness.stop()

    async def test_only_end_turn_is_a_successful_turn(self):
        # ACP v1: a turn cut at max_tokens or max_turn_requests is incomplete,
        # and a reason this SDK does not know is not a success either.
        cases = (
            ("max_tokens", "acp.max_tokens"),
            ("max_turn_requests", "acp.max_turn_requests"),
            ("paused", "acp.paused"),
        )
        for stop_reason, code in cases:
            with self.subTest(stop_reason=stop_reason):
                harness = await AcpHarness(updates=1, stop_reason=stop_reason).start()
                try:
                    transport, client = make_transport(harness.make_connector())
                    adapter = AcpAdapter()
                    result = await adapter.invoke(transport, AdapterRequest(input={"prompt": "x"}))
                    await adapter.close()
                    await client.aclose()
                finally:
                    await harness.stop()
                self.assertEqual(result.status, "failed")
                self.assertEqual(result.error.code, code)
                self.assertEqual((result.error.retry, result.error.outcome), ("never", "terminal"))
                # The events received before the response still belong to the turn.
                self.assertEqual(len(result.events), 1)

    async def test_cancel_sends_session_cancel_notification(self):
        harness = await AcpHarness(updates=5, delay_seconds=0.1).start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            task = asyncio.create_task(adapter.invoke(transport, AdapterRequest(input={"prompt": "long"})))
            while not harness.prompts:
                await asyncio.sleep(0.01)
            await adapter.cancel(transport)
            await asyncio.wait_for(task, timeout=5)  # this harness ignores the cancel
            await adapter.close()
            await client.aclose()
            self.assertTrue(harness.cancel_received)
            cancel_message = [m for m in harness.received if m.get("method") == "session/cancel"]
            self.assertEqual(len(cancel_message), 1)
            self.assertNotIn("id", cancel_message[0])  # notifications have no id
            self.assertEqual(cancel_message[0]["params"]["sessionId"], "sess-1")
        finally:
            await harness.stop()

    async def test_cancel_without_session_fails_closed(self):
        harness = await AcpHarness().start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            with self.assertRaises(InvalidStateError):
                await adapter.cancel(transport)
            await adapter.close()
            await client.aclose()
        finally:
            await harness.stop()


class AcpStreamTests(ProxyFreeTestCase):
    async def test_stream_yields_updates_then_completes(self):
        harness = await AcpHarness(updates=3, delay_seconds=0.02).start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            events = [
                event
                async for event in adapter.stream(transport, AdapterRequest(input={"prompt": "hi"}))
            ]
            await adapter.close()
            await client.aclose()
            self.assertEqual([event.kind for event in events], ["acp.agent_message_chunk"] * 3)
            self.assertEqual(texts(events), ["turn1-part-0", "turn1-part-1", "turn1-part-2"])
        finally:
            await harness.stop()

    async def test_prompt_error_ends_the_stream_at_once_and_keeps_the_connection(self):
        harness = await AcpHarness(fail_prompt=True).start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            stream = adapter.stream(transport, AdapterRequest(input={"prompt": "x"}))

            async def collect():
                return [event async for event in stream]

            with self.assertRaisesRegex(Exception, "not available"):
                await asyncio.wait_for(collect(), timeout=2)
            # The error ended the stream; the connection stays usable.
            harness.fail_prompt = False
            result = await adapter.invoke(transport, AdapterRequest(input={"prompt": "again"}))
            await adapter.close()
            await client.aclose()
            self.assertEqual(result.status, "succeeded")
            methods = [message.get("method") for message in harness.received]
            self.assertEqual(methods.count("initialize"), 1)
        finally:
            await harness.stop()

    async def test_stream_does_not_spin_once_the_prompt_resolved(self):
        harness = await AcpHarness(updates=3, delay_seconds=0.05).start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            stream = adapter.stream(transport, AdapterRequest(input={"prompt": "hi"}))
            first = await stream.__anext__()
            # Every wait of the stream loop goes through wait_for: count them.
            with mock.patch("asyncio.wait_for", wraps=asyncio.wait_for) as waited:
                rest = [event async for event in stream]
            await adapter.close()
            await client.aclose()
            kinds = [first.kind] + [event.kind for event in rest]
            self.assertEqual(kinds, ["acp.agent_message_chunk"] * 3)
            # A handful of waits for three delayed updates and the response: a
            # resolved prompt must not wake the loop in a busy spin instead.
            self.assertLessEqual(waited.call_count, 10)
        finally:
            await harness.stop()

    async def test_closing_the_stream_reclaims_pending_tasks(self):
        harness = await AcpHarness(updates=3, delay_seconds=0.1).start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            stream = adapter.stream(transport, AdapterRequest(input={"prompt": "long"}))
            await stream.__anext__()
            await stream.aclose()
            # Let the harness finish the turn before the connection goes away.
            await asyncio.sleep(0.4)
            # No queue getter or prompt waiter is left behind.
            names = [
                task.get_coro().__qualname__
                for task in asyncio.all_tasks()
                if task is not asyncio.current_task()
            ]
            self.assertNotIn("Queue.get", names)
            self.assertNotIn("AcpAdapter._request", names)
            await adapter.close()
            await client.aclose()
        finally:
            await harness.stop()

    async def test_an_abandoned_stream_does_not_leak_into_the_next_prompt(self):
        # The consumer leaves mid-turn; the prompt still holds the session
        # until the agent answers it, and the next prompt waits for that.
        harness = await AcpHarness(updates=3, delay_seconds=0.1).start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            stream = adapter.stream(transport, AdapterRequest(input={"prompt": "abandoned"}))
            await stream.__anext__()
            await stream.aclose()
            result = await asyncio.wait_for(
                adapter.invoke(transport, AdapterRequest(input={"prompt": "next"})), timeout=5
            )
            await adapter.close()
            await client.aclose()
            self.assertEqual(result.status, "succeeded")
            self.assertEqual(texts(result.events), [f"turn2-part-{index}" for index in range(3)])
        finally:
            await harness.stop()

    async def test_connection_lost_mid_stream_is_outcome_unknown(self):
        harness = await AcpHarness(updates=1, close_on_prompt=True).start()
        try:
            transport, _client = harness.bound_transport(binding_id="demo")
            adapter = AcpAdapter()
            with self.assertRaises(OutcomeUnknownError) as caught:
                async for _event in adapter.stream(transport, AdapterRequest(input={"prompt": "x"})):
                    pass
            self.assertEqual(caught.exception.binding_id, "demo")
            await adapter.close()
        finally:
            await harness.stop()


class AcpConnectionLossTests(ProxyFreeTestCase):
    """Nothing delivered is retry-safe; delivered without an answer is unknown."""

    async def test_handshake_failure_is_a_retry_safe_transport_error(self):
        harness = await AcpHarness(close_on_handshake=True).start()
        try:
            transport, client = harness.bound_transport()
            adapter = AcpAdapter()
            with self.assertRaises(TransportError):
                await adapter.invoke(transport, AdapterRequest(input={"prompt": "x"}))
            # No session existed: the same adapter may attempt the handshake again.
            harness.close_on_handshake = False
            result = await adapter.invoke(transport, AdapterRequest(input={"prompt": "x"}))
            await adapter.close()
            await client.aclose()
            self.assertEqual(result.status, "succeeded")
        finally:
            await harness.stop()

    async def test_handshake_steps_share_one_deadline(self):
        # Each handshake answer alone fits in the run's timeout; the whole
        # handshake (connection, initialize, session/new) still ends at it.
        harness = await AcpHarness(updates=0, handshake_delay=0.2).start()
        try:
            transport, client = harness.bound_transport(binding_id="demo", timeout_seconds=0.3)
            adapter = AcpAdapter()
            started = time.monotonic()
            with self.assertRaises(TransportError):
                await adapter.invoke(transport, AdapterRequest(input={"prompt": "x"}))
            elapsed = time.monotonic() - started
            await adapter.close()
            await client.aclose()
            self.assertLess(elapsed, 0.6)
            self.assertNotIn("session/prompt", [message.get("method") for message in harness.received])
        finally:
            await harness.stop()

    async def test_connection_time_counts_toward_the_handshake_deadline(self):
        async def never_connects(url: str, headers: dict[str, str]):
            await asyncio.sleep(5)

        harness = await AcpHarness(updates=0).start()
        try:
            transport, client = harness.bound_transport(timeout_seconds=0.2, connector=never_connects)
            adapter = AcpAdapter()
            started = time.monotonic()
            with self.assertRaises(TransportError):
                await adapter.invoke(transport, AdapterRequest(input={"prompt": "x"}))
            self.assertLess(time.monotonic() - started, 2.0)
            await adapter.close()
            await client.aclose()
        finally:
            await harness.stop()

    async def test_delivered_then_disconnected_is_outcome_unknown(self):
        harness = await AcpHarness(close_on_prompt=True).start()
        try:
            transport, client = harness.bound_transport(binding_id="demo")
            adapter = AcpAdapter()
            with self.assertRaises(OutcomeUnknownError) as caught:
                await adapter.invoke(
                    transport, AdapterRequest(input={"prompt": "x"}, request_id="req-1")
                )
            self.assertEqual(caught.exception.binding_id, "demo")
            self.assertIn("'demo'", str(caught.exception))
            # A lost session is never treated as a ready one.
            with self.assertRaises(InvalidStateError):
                await adapter.invoke(transport, AdapterRequest(input={"prompt": "again"}))
            await adapter.close()
            await client.aclose()
        finally:
            await harness.stop()

    async def test_silent_prompt_times_out_as_outcome_unknown(self):
        # The turn ends at the run's deadline (the transport's timeout_seconds),
        # not at a fixed one of the adapter's own.
        harness = await AcpHarness(silent_prompt=True).start()
        try:
            transport, client = harness.bound_transport(binding_id="demo", timeout_seconds=0.2)
            adapter = AcpAdapter()
            started = time.monotonic()
            with self.assertRaises(OutcomeUnknownError):
                await adapter.invoke(transport, AdapterRequest(input={"prompt": "x"}))
            self.assertLess(time.monotonic() - started, 5.0)
            with self.assertRaises(InvalidStateError):
                await adapter.invoke(transport, AdapterRequest(input={"prompt": "again"}))
            await adapter.close()
            await client.aclose()
        finally:
            await harness.stop()

    async def test_runtime_reports_the_unknown_outcome_with_its_identity(self):
        # Through AgentRuntime over the default connector: a structured result
        # that keeps the original binding and the caller's request id.
        harness = await AcpHarness(close_on_prompt=True).start()
        adx = AdxRun(
            ConnectionConfig(endpoint=f"http://127.0.0.1:{harness.port}", allow_http=True)
        )
        runtime = await adx.start_runtime(
            RunConfig(
                template=TemplateRef.version("assistant", "1"),
                binding=BindingOptions(binding_id="demo"),
                adapter=HarnessConfig(name="acp"),
            )
        )
        try:
            result = await runtime.invoke({"prompt": "x"}, request_id="req-1")
            self.assertEqual(result.status, "outcome_unknown")
            self.assertEqual(result.ids.binding_id, "demo")
            self.assertEqual(result.ids.invocation_id, "req-1")
            self.assertEqual(result.error.retry, "same_operation")
            self.assertEqual(result.error.outcome, "unknown")
            with self.assertRaises(InvalidStateError):
                await runtime.invoke({"prompt": "again"})
        finally:
            await runtime.stop(delete=False)
            await adx.close()
            await harness.stop()

    async def test_completed_turn_is_succeeded_through_the_runtime(self):
        harness = await AcpHarness(updates=2).start()
        adx = AdxRun(
            ConnectionConfig(endpoint=f"http://127.0.0.1:{harness.port}", allow_http=True)
        )
        runtime = await adx.start_runtime(
            RunConfig(
                template=TemplateRef.version("assistant", "1"),
                binding=BindingOptions(binding_id="demo"),
                adapter=HarnessConfig(name="acp"),
            )
        )
        try:
            result = await runtime.invoke({"prompt": "x"}, request_id="req-1")
            self.assertEqual(result.status, "succeeded")
            self.assertEqual(result.ids.binding_id, "demo")
            self.assertEqual(len(result.events), 2)
        finally:
            await runtime.stop(delete=False)
            await adx.close()
            await harness.stop()


class AcpRegistryTests(unittest.TestCase):
    def test_registry_creates_acp_with_alias(self):
        from adx_run.adapters import default_registry

        registry = default_registry()
        self.assertIn("acp", registry.names())
        self.assertEqual(registry.create("agent_client_protocol").name, "acp")

    def test_capabilities_declare_ws_native_features(self):
        adapter = AcpAdapter()
        self.assertEqual(adapter.capabilities.transports, ("ws",))
        self.assertTrue(adapter.capabilities.cancel)
        self.assertTrue(adapter.capabilities.multi_turn_native)
        self.assertTrue(adapter.capabilities.streaming)


class AcpFidelityTests(ProxyFreeTestCase):
    """Regressions for a full re-review: stream terminal mapping, turn
    boundaries, the cancellation state machine and protocol hardening.
    """

    async def test_stream_reports_failed_stop_reasons(self):
        # A stream never ends clean on a non-success stopReason: the same
        # terminal mapping as invoke, as a business_error notice.
        for stop_reason in ("refusal", "max_tokens", "paused", "cancelled"):
            with self.subTest(stop_reason=stop_reason):
                harness = await AcpHarness(stop_reason=stop_reason).start()
                try:
                    transport, client = make_transport(harness.make_connector())
                    adapter = AcpAdapter()
                    stream = adapter.stream(transport, AdapterRequest(input={"prompt": "x"}))
                    events = [event async for event in stream]
                    await adapter.close()
                    await client.aclose()
                finally:
                    await harness.stop()
                self.assertEqual([(event.kind, event.name) for event in events], [("notice", "business_error")])
                self.assertEqual(events[0].data["code"], f"acp.{stop_reason}")

    async def test_late_frames_never_attach_to_the_next_turn(self):
        # Two consecutive turns without any sleep between them: stragglers of
        # the answered turn are dropped, not adopted by the next prompt.
        harness = await AcpHarness(late_updates=2).start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            first = await adapter.invoke(transport, AdapterRequest(input={"prompt": "one"}))
            second = await adapter.invoke(transport, AdapterRequest(input={"prompt": "two"}))
            await adapter.close()
            await client.aclose()
        finally:
            await harness.stop()
        self.assertEqual(first.status, "succeeded")
        self.assertEqual(first.events, ())
        self.assertEqual(second.status, "succeeded")
        self.assertEqual(second.events, ())

    async def test_invoke_cancelled_mid_wait_leaves_a_clean_state_error(self):
        # A caller cancelling its own wait must not poison the adapter: the
        # next call gets a clean state error, never a stray CancelledError.
        harness = await AcpHarness(silent_prompt=True).start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            task = asyncio.create_task(
                adapter.invoke(transport, AdapterRequest(input={"prompt": "x"}))
            )
            while not harness.prompts:
                await asyncio.sleep(0.01)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            with self.assertRaises(InvalidStateError):
                await adapter.invoke(transport, AdapterRequest(input={"prompt": "y"}))
            await adapter.close()
            await client.aclose()
        finally:
            await harness.stop()

    async def test_handshake_cancelled_is_never_reused_half_initialized(self):
        # A handshake cancelled mid-way leaves no reusable connection: the
        # next call redoes it, and its prompt carries a real sessionId.
        harness = await AcpHarness(handshake_delay=0.5).start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            task = asyncio.create_task(
                adapter.invoke(transport, AdapterRequest(input={"prompt": "x"}))
            )
            # Wait for the initialize to be on the wire (not a fixed sleep):
            # the cancel must land while the handshake is answered, wherever
            # the connection setup itself falls under suite load.
            while not any(message.get("method") == "initialize" for message in harness.received):
                await asyncio.sleep(0.01)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertIsNone(adapter.session_id)
            result = await adapter.invoke(transport, AdapterRequest(input={"prompt": "x"}))
            await adapter.close()
            await client.aclose()
        finally:
            await harness.stop()
        self.assertEqual(result.status, "succeeded")
        self.assertEqual(harness.prompts[0]["params"]["sessionId"], "sess-1")
        # The half-initialized connection was dropped, not reused: the next
        # call redid the whole handshake on a fresh connection.
        methods = [message.get("method") for message in harness.received]
        self.assertEqual(methods.count("initialize"), 2)

    async def test_close_settles_an_inflight_invoke_at_once(self):
        # close() during an unanswered prompt fails the waiting invoke now,
        # not at its full deadline.
        harness = await AcpHarness(silent_prompt=True).start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            task = asyncio.create_task(
                adapter.invoke(transport, AdapterRequest(input={"prompt": "x"}))
            )
            while not harness.prompts:
                await asyncio.sleep(0.01)
            await adapter.close()
            with self.assertRaises(OutcomeUnknownError):
                await asyncio.wait_for(task, timeout=1)
            await client.aclose()
        finally:
            await harness.stop()

    async def test_protocol_violations_fail_the_turn(self):
        # Undecodable, non-JSON-RPC or malformed error frames never read as a
        # successful turn, whatever the stopReason says.
        cases = (
            ("not json at all",),
            ('["an", "array"]',),
            ('{"id": 3, "error": "boom"}',),
        )
        for raw_frames in cases:
            with self.subTest(raw_frames=raw_frames):
                harness = await AcpHarness(raw_frames=raw_frames).start()
                try:
                    transport, client = make_transport(harness.make_connector())
                    adapter = AcpAdapter()
                    result = await adapter.invoke(
                        transport, AdapterRequest(input={"prompt": "x"})
                    )
                    await adapter.close()
                    await client.aclose()
                finally:
                    await harness.stop()
                self.assertEqual(result.status, "failed")
                self.assertEqual(result.error.code, "acp.protocol_error")

    async def test_a_string_prompt_is_wrapped_as_one_content_block(self):
        # ACP v1: the prompt is an array of content blocks; a bare string is
        # this SDK's convenience spelling of one text block.
        harness = await AcpHarness().start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            result = await adapter.invoke(transport, AdapterRequest(input={"prompt": "hello"}))
            await adapter.close()
            await client.aclose()
        finally:
            await harness.stop()
        self.assertEqual(result.status, "succeeded")
        self.assertEqual(
            harness.prompts[0]["params"]["prompt"], [{"type": "text", "text": "hello"}]
        )

    async def test_input_and_query_are_validated_before_any_connection(self):
        for request in (
            AdapterRequest(input="bare string"),
            AdapterRequest(input={"no": "prompt"}),
            AdapterRequest(input={"prompt": "x", "sessionId": "other"}),
            AdapterRequest(input={"prompt": "x"}, query=(("lang", "zh"),)),
        ):
            with self.subTest(input=request.input):
                adapter = AcpAdapter()
                with self.assertRaises(PlanValidationError):
                    adapter.validate_request(request)

    async def test_concurrent_direct_adapter_invokes_are_serialized(self):
        # AcpAdapter is a public L2 export that promises one turn at a time:
        # two concurrent invokes queue instead of racing — the server sees the
        # prompts one after the other, and neither result carries the other's
        # events.
        harness = await AcpHarness(updates=2, delay_seconds=0.02).start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            warm = await adapter.invoke(transport, AdapterRequest(input={"prompt": "warm"}))
            first, second = await asyncio.gather(
                adapter.invoke(transport, AdapterRequest(input={"prompt": "a"})),
                adapter.invoke(transport, AdapterRequest(input={"prompt": "b"})),
            )
            await adapter.close()
            await client.aclose()
        finally:
            await harness.stop()
        self.assertEqual(warm.status, "succeeded")
        self.assertEqual((first.status, second.status), ("succeeded", "succeeded"))
        self.assertEqual(texts(first.events), ["turn2-part-0", "turn2-part-1"])
        self.assertEqual(texts(second.events), ["turn3-part-0", "turn3-part-1"])
        self.assertEqual(len(harness.prompts), 3)

    async def test_the_turn_drain_stays_inside_the_timeout_budget(self):
        # The straggler drain is capped by the turn's remaining budget: a call
        # on an instant local server never pays a full drain window on top of
        # its own response time.
        harness = await AcpHarness(updates=0).start()
        try:
            transport, client = harness.bound_transport(timeout_seconds=0.1)
            adapter = AcpAdapter()
            for _turn in range(3):
                started = time.monotonic()
                result = await asyncio.wait_for(
                    adapter.invoke(transport, AdapterRequest(input={"prompt": "x"})), timeout=5
                )
                self.assertLess(time.monotonic() - started, 0.15)
                self.assertEqual(result.status, "succeeded")
            await adapter.close()
            await client.aclose()
        finally:
            await harness.stop()

    async def test_a_protocol_violation_fails_the_turn_without_waiting_out_the_deadline(self):
        # The peer breaks the wire and then stays silent: the turn fails as a
        # terminal protocol error as soon as the violation lands, not as an
        # outcome-unknown timeout at the deadline.
        harness = await AcpHarness(raw_frames=('{"id": 3, "error": "boom"}',), silent_prompt=True).start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            started = time.monotonic()
            result = await asyncio.wait_for(
                adapter.invoke(transport, AdapterRequest(input={"prompt": "x"})), timeout=5
            )
            self.assertLess(time.monotonic() - started, 2.0)
            self.assertEqual(result.status, "failed")
            self.assertEqual(result.error.code, "acp.protocol_error")
            self.assertEqual((result.error.retry, result.error.outcome), ("never", "terminal"))
            await adapter.close()
            await client.aclose()
        finally:
            await harness.stop()

    async def test_a_protocol_violation_ends_a_stream_with_the_failure_notice(self):
        # The stream gets the same immediate terminal failure, as the
        # business_error notice, not a spin until its deadline.
        harness = await AcpHarness(raw_frames=('["an", "array"]',), silent_prompt=True).start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            events = [
                event
                async for event in adapter.stream(transport, AdapterRequest(input={"prompt": "x"}))
            ]
            await adapter.close()
            await client.aclose()
        finally:
            await harness.stop()
        self.assertEqual([(event.kind, event.name) for event in events], [("notice", "business_error")])
        self.assertEqual(events[0].data["code"], "acp.protocol_error")

    async def test_a_cancelled_prompt_send_fails_closed_on_the_next_call(self):
        # Cancellation landing on the session/prompt send itself: the unsent
        # turn is abandoned, so the next call fails closed at once instead of
        # waiting a full deadline for a prompt that never went out.
        harness = await AcpHarness(silent_prompt=True).start()
        sent: list[dict] = []
        gate = asyncio.Event()

        async def connector(url: str, headers: dict[str, str]):
            from websockets.asyncio.client import connect

            inner = await connect(f"ws://127.0.0.1:{harness.port}/")

            class Gated:
                """A connection whose session/prompt sends block on the gate."""

                async def send(self, text: str):
                    payload = json.loads(text)
                    sent.append(payload)
                    if payload.get("method") == "session/prompt":
                        await gate.wait()
                    await inner.send(text)

                async def recv(self):
                    return await inner.recv()

                async def close(self):
                    await inner.close()

            return Gated()

        try:
            transport, client = harness.bound_transport(binding_id="demo", connector=connector)
            adapter = AcpAdapter()
            task = asyncio.create_task(
                adapter.invoke(transport, AdapterRequest(input={"prompt": "x"}))
            )
            while not any(message.get("method") == "session/prompt" for message in sent):
                await asyncio.sleep(0.01)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            started = time.monotonic()
            with self.assertRaises(InvalidStateError):
                await adapter.invoke(transport, AdapterRequest(input={"prompt": "y"}))
            self.assertLess(time.monotonic() - started, 1.0)
            await adapter.close()
            await client.aclose()
        finally:
            gate.set()
            await harness.stop()

    async def test_the_drain_and_the_response_wait_share_one_budget(self):
        # A follow-up call fixes one deadline when it starts: the straggler
        # drain and the response wait split it, so a second turn with a
        # delayed answer lands inside the single timeout instead of paying
        # a fresh one on top of the drain.
        harness = await AcpHarness(updates=1, delay_seconds=0.08, delay_from=2).start()
        try:
            transport, client = harness.bound_transport(timeout_seconds=0.15)
            adapter = AcpAdapter()
            first = await adapter.invoke(transport, AdapterRequest(input={"prompt": "one"}))
            started = time.monotonic()
            second = await asyncio.wait_for(
                adapter.invoke(transport, AdapterRequest(input={"prompt": "two"})), timeout=5
            )
            elapsed = time.monotonic() - started
            await adapter.close()
            await client.aclose()
        finally:
            await harness.stop()
        self.assertEqual((first.status, second.status), ("succeeded", "succeeded"))
        # The 80 ms answer plus no drain (the 0.2 s window would eat the whole
        # 0.15 s budget, so it collapses): well under the budget — the old bug
        # measured ~0.23 s, drain plus a fresh response budget.
        self.assertLess(elapsed, 0.13)
        self.assertEqual(len(harness.prompts), 2)

    async def test_a_disconnect_during_the_drain_fails_the_next_call_as_not_sent(self):
        # The first turn answered; the server drops the session while the
        # boundary drains. The next prompt was never sent: a clean state
        # error, never an outcome-unknown that would read as this request
        # possibly committed (nor a crash on the closed connection).
        harness = await AcpHarness(updates=0, close_after_answer=True).start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            first = await adapter.invoke(transport, AdapterRequest(input={"prompt": "one"}))
            with self.assertRaises(InvalidStateError) as caught:
                await adapter.invoke(transport, AdapterRequest(input={"prompt": "two"}))
            self.assertNotIsInstance(caught.exception, OutcomeUnknownError)
            await adapter.close()
            await client.aclose()
        finally:
            await harness.stop()
        self.assertEqual(first.status, "succeeded")
        self.assertEqual(len(harness.prompts), 1)
        self.assertIn("session ended before this prompt was sent", str(caught.exception))

    async def test_a_queued_call_whose_predecessor_was_cancelled_is_not_outcome_unknown(self):
        # Two concurrent invokes: the first is cancelled mid-wait while the
        # second waits for its turn. The second prompt never went out, so it
        # must not read as possibly committed.
        harness = await AcpHarness(silent_prompt=True).start()
        try:
            transport, client = make_transport(harness.make_connector())
            adapter = AcpAdapter()
            first = asyncio.create_task(
                adapter.invoke(transport, AdapterRequest(input={"prompt": "a"}))
            )
            await asyncio.sleep(0.05)  # the first holds the turn; the second queues
            second = asyncio.create_task(
                adapter.invoke(transport, AdapterRequest(input={"prompt": "b"}))
            )
            await asyncio.sleep(0.05)
            first.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await first
            with self.assertRaises(InvalidStateError):
                await second
            await adapter.close()
            await client.aclose()
        finally:
            await harness.stop()
        self.assertEqual(len(harness.prompts), 1)

    async def test_a_call_after_an_unanswered_abandoned_stream_is_not_outcome_unknown(self):
        # The stream closed early; the agent streamed the update but never
        # answered the prompt. The old turn times out while the next call
        # waits on it: that failure belongs to the old operation — this
        # prompt was never sent.
        harness = await AcpHarness(updates=1, delay_seconds=0.05, never_answer=True).start()
        try:
            transport, client = harness.bound_transport(timeout_seconds=0.2)
            adapter = AcpAdapter()
            stream = adapter.stream(transport, AdapterRequest(input={"prompt": "x"}))
            await stream.__anext__()
            await stream.aclose()
            with self.assertRaises(InvalidStateError) as caught:
                await adapter.invoke(transport, AdapterRequest(input={"prompt": "y"}))
            self.assertNotIsInstance(caught.exception, OutcomeUnknownError)
            await adapter.close()
            await client.aclose()
        finally:
            await harness.stop()
        self.assertEqual(len(harness.prompts), 1)
        self.assertIn("previous ACP turn failed before this prompt was sent", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
