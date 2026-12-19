"""Agent Client Protocol adapter: JSON-RPC 2.0 over one WebSocket.

The only M1 protocol with native multi-turn and protocol-level cancel. One
adapter instance owns one connection: ``initialize`` + ``session/new`` on
first use, ``session/prompt`` per invocation, ``session/update`` → ``acp.*``
events, ``session/cancel`` to cancel. JSON-RPC ids are monotonic per
connection, matched by id.

A *turn* (the ACP v1 prompt turn) starts when ``session/prompt`` is sent and
ends at that request's terminal response. The ``session/update``
notifications received before the response belong to the turn and are
returned with its result; a frame that arrives after the response, or while
no prompt is in flight, belongs to no turn and is dropped with a warning —
never attached to a later one.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Any, AsyncIterator, NoReturn

from ..errors import (
    InvalidStateError,
    OutcomeUnknownError,
    PlanValidationError,
    TransportError,
)
from ..results import (
    OUTCOME_TERMINAL,
    OUTCOME_UNKNOWN,
    CorrelationIds,
    Event,
    RETRY_NEVER,
    RETRY_SAME_OPERATION,
    RunError,
    RunResult,
)
from . import AdapterCapabilities, AdapterRequest, HarnessAdapter

_JSONRPC = "2.0"
_PROTOCOL_VERSION = 1
_REQUEST_TIMEOUT_SECONDS = 30.0
#: ``stopReason`` values that are not a successful turn.
_UNSUCCESSFUL_STOPS = {"cancelled": "cancelled", "refusal": "failed"}

_LOGGER = logging.getLogger(__name__)


def _jsonrpc_request(message_id: int, method: str, params: dict[str, Any] | None) -> str:
    payload: dict[str, Any] = {"jsonrpc": _JSONRPC, "id": message_id, "method": method}
    if params is not None:
        payload["params"] = params
    return json.dumps(payload)


def _jsonrpc_notification(method: str, params: dict[str, Any] | None) -> str:
    payload: dict[str, Any] = {"jsonrpc": _JSONRPC, "method": method}
    if params is not None:
        payload["params"] = params
    return json.dumps(payload)


class _Turn:
    """One ``session/prompt`` in flight: its events and its terminal response."""

    def __init__(self) -> None:
        self.message_id = 0
        self.events: list[Event] = []
        self.response: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        #: Set whenever an event or the response lands (the stream's wake-up).
        self.wakeup = asyncio.Event()
        #: Identity and response deadline, fixed when the prompt is sent.
        self.binding_id: str | None = None
        self.deadline = 0.0

    def remaining(self) -> float:
        """Seconds left until the response deadline (never negative)."""
        return max(0.0, self.deadline - time.monotonic())


class _AcpConnectionLost(Exception):
    """Internal: the connection went down before a response arrived."""


class AcpAdapter(HarnessAdapter):
    """ACP over WebSocket: native sessions, streaming updates, real cancel."""

    name = "acp"
    capabilities = AdapterCapabilities(
        streaming=True,
        cancel=True,
        multi_turn_native=True,
        input_required=True,
        transports=("ws",),
    )

    def __init__(self, *, path: str = "/", client_capabilities: dict[str, Any] | None = None) -> None:
        self._path = path
        #: (path, business headers) of the handshake; fixed for the connection.
        self._handshake: tuple[str, dict[str, str]] | None = None
        self._client_capabilities = client_capabilities or {
            "fs": {"readTextFile": False, "writeTextFile": False},
        }
        self._connection = None
        self._session_id: str | None = None
        self._next_id = 0
        #: Handshake requests (``initialize`` / ``session/new``) awaiting a response.
        self._pending: dict[int, asyncio.Future] = {}
        #: The latest prompt turn; its response is pending while it is in flight.
        self._turn: _Turn | None = None
        self._reader_task: asyncio.Task | None = None
        #: Set once the connection was lost or abandoned; such a session is never reused.
        self._broken: RunError | None = None
        self._agent_info: dict[str, Any] | None = None

    @property
    def binding_id(self) -> str | None:
        """The binding identity captured at the handshake."""
        return self._connection.binding_id if self._connection else None

    # ------------------------------------------------------------ lifecycle

    async def _ensure_connection(self, transport, request: AdapterRequest) -> None:
        if self._broken is not None:
            raise InvalidStateError(
                f"the ACP connection was lost ({self._broken.message}); start a new runtime"
            )
        path = request.path if request.path != "/" else self._path
        headers = dict(request.headers)
        if self._connection is not None:
            # One connection = one handshake: a reused session cannot change
            # the service path or the business headers fixed at connect time.
            if (path, headers) != self._handshake:
                raise PlanValidationError(
                    "the ACP connection is bound to its first request's path and headers; "
                    "start a new runtime for a different path or headers"
                )
            return
        connection = await transport.ws_connect(path, extra_headers=headers or None)
        try:
            await self._open_session(connection, path, headers)
        except Exception as error:
            # Nothing was delivered before the session existed: the adapter
            # stays usable and a later call may attempt the handshake again.
            await self._release()
            self._broken = None
            raise TransportError(f"ACP session handshake failed: {error}") from error

    async def _open_session(self, connection, path: str, headers: dict[str, str]) -> None:
        self._connection = connection
        self._handshake = (path, headers)
        self._reader_task = asyncio.create_task(self._read_loop())
        initialize = await self._request("initialize", {
            "protocolVersion": _PROTOCOL_VERSION,
            "clientCapabilities": self._client_capabilities,
        })
        self._agent_info = initialize
        new_session = await self._request("session/new", {"cwd": "/", "mcpServers": []})
        session_id = new_session.get("sessionId") if isinstance(new_session, dict) else None
        if not isinstance(session_id, str) or not session_id:
            raise InvalidStateError("session/new returned no sessionId")
        self._session_id = session_id

    async def _read_loop(self) -> None:
        """Route every frame to the turn that owns it; responses by JSON-RPC id."""
        try:
            while True:
                message = await self._connection.receive()
                if isinstance(message, bytes):
                    message = message.decode("utf-8", "replace")
                try:
                    payload = json.loads(message)
                except json.JSONDecodeError:
                    payload = {"method": "protocol_error", "params": {"raw": message}}
                if not isinstance(payload, dict):
                    continue
                if "id" in payload and ("result" in payload or "error" in payload):
                    self._resolve(payload)
                    continue
                turn = self._turn
                if turn is None or turn.response.done():
                    # After a terminal response, or between prompts, a frame
                    # belongs to no turn; the next prompt must not inherit it.
                    _LOGGER.warning(
                        "ACP frame %r arrived outside a prompt turn and was dropped",
                        payload.get("method"),
                    )
                    continue
                method = payload.get("method")
                kind = _update_kind(payload.get("params")) if method == "session/update" else f"acp.{method}"
                turn.events.append(Event(kind=kind, data=payload.get("params")))
                turn.wakeup.set()
        except asyncio.CancelledError:
            return
        except Exception as error:  # noqa: BLE001 - the reader must not die silently
            await self._abandon(error)

    def _resolve(self, payload: dict[str, Any]) -> None:
        message_id = payload["id"]
        if not isinstance(message_id, int):
            return
        turn = self._turn
        if turn is not None and message_id == turn.message_id and not turn.response.done():
            turn.response.set_result(payload)
            turn.wakeup.set()
        elif message_id in self._pending and not self._pending[message_id].done():
            self._pending[message_id].set_result(payload)

    async def _request(self, method: str, params: dict[str, Any] | None) -> Any:
        """One handshake request (``initialize`` / ``session/new``)."""
        self._next_id += 1
        message_id = self._next_id
        future: asyncio.Future = asyncio.get_running_loop().create_future()
        self._pending[message_id] = future
        try:
            await self._connection.send_text(_jsonrpc_request(message_id, method, params))
            payload = await asyncio.wait_for(future, _REQUEST_TIMEOUT_SECONDS)
        except _AcpConnectionLost as error:
            raise TransportError(f"connection lost: {error}") from error
        except asyncio.TimeoutError as error:
            raise TransportError(f"{method} was not answered in time") from error
        finally:
            self._pending.pop(message_id, None)
        return _checked(payload)

    async def _start_turn(self, params: dict[str, Any]) -> _Turn:
        """Send ``session/prompt``; a turn still in flight is awaited first."""
        if self._turn is not None:
            # One turn at a time. A prompt whose consumer left (a stream closed
            # early) still holds the session until the agent answers it.
            await self._await_turn(self._turn)
        turn = self._turn = _Turn()
        self._next_id += 1
        turn.message_id = self._next_id
        turn.binding_id = self.binding_id
        turn.deadline = time.monotonic() + _REQUEST_TIMEOUT_SECONDS
        try:
            await self._connection.send_text(
                _jsonrpc_request(turn.message_id, "session/prompt", params)
            )
        except Exception as error:  # noqa: BLE001 - the delivery state is what matters
            # The send broke: whether the prompt was delivered is unknown.
            await self._abandon(error)
            raise OutcomeUnknownError(
                f"ACP prompt could not be sent: {error}", binding_id=turn.binding_id
            ) from error
        return turn

    async def _await_turn(self, turn: _Turn) -> dict[str, Any]:
        """The turn's terminal response; a lost connection or silence is an unknown outcome."""
        try:
            return await asyncio.wait_for(turn.response, turn.remaining())
        except asyncio.TimeoutError as error:
            await self._abandon_for_timeout(error)
        except _AcpConnectionLost as error:
            raise _lost(turn, error) from error

    async def _abandon_for_timeout(self, error: BaseException) -> NoReturn:
        # A prompt the agent never answered may still be running: the session
        # is no longer safe to reuse.
        await self._abandon(TimeoutError("session/prompt was not answered in time"))
        raise OutcomeUnknownError(
            "ACP session/prompt was not answered in time", binding_id=self._turn.binding_id
        ) from error

    async def _abandon(self, error: BaseException) -> None:
        """The session is unusable: fail whatever waits on it, drop the connection."""
        self._broken = RunError(
            code="acp_connection_lost",
            message=str(error),
            retry=RETRY_SAME_OPERATION,
            outcome=OUTCOME_UNKNOWN,
        )
        for future in self._pending.values():
            if not future.done():
                future.set_exception(_AcpConnectionLost(str(error)))
        turn = self._turn
        if turn is not None and not turn.response.done():
            turn.response.set_exception(_AcpConnectionLost(str(error)))
            turn.wakeup.set()
        await self._release()

    async def _release(self) -> None:
        """Drop the connection and its reader; the session ends with them."""
        reader, self._reader_task = self._reader_task, None
        if reader is not None and reader is not asyncio.current_task():
            reader.cancel()
            await asyncio.gather(reader, return_exceptions=True)
        connection, self._connection = self._connection, None
        if connection is not None:
            await connection.close()
        self._session_id = None

    # ------------------------------------------------------------ contract

    def validate_request(self, request: AdapterRequest) -> None:
        if isinstance(request.input, dict) and "prompt" not in request.input:
            raise PlanValidationError("acp input must be a session/prompt body with 'prompt'")

    async def invoke(self, transport, request: AdapterRequest) -> RunResult:
        self.validate_request(request)
        await self._ensure_connection(transport, request)
        turn = await self._start_turn(self._prompt_params(request))
        payload = await self._await_turn(turn)
        ids = CorrelationIds(
            binding_id=self.binding_id,
            trace_id=self._connection.trace_id if self._connection else None,
            invocation_id=request.request_id,
        )
        metadata = {"session_id": self._session_id}
        if "error" in payload:
            return RunResult(
                status="failed",
                error=_jsonrpc_exception(payload["error"]).run_error,
                ids=ids,
                events=tuple(turn.events),
                metadata=metadata,
            )
        stop = payload.get("result")
        reason = stop.get("stopReason") if isinstance(stop, dict) else None
        status = _UNSUCCESSFUL_STOPS.get(reason, "succeeded")
        error = None
        if status == "failed":
            error = RunError(
                code=f"acp.{reason}",
                message=f"the agent stopped with stopReason {reason!r}",
                retry=RETRY_NEVER,
                outcome=OUTCOME_TERMINAL,
            )
        return RunResult(
            status=status,
            output=stop,
            error=error,
            ids=ids,
            events=tuple(turn.events),
            metadata=metadata,
        )

    async def stream(self, transport, request: AdapterRequest) -> AsyncIterator[Event]:
        """Yield this turn's ``acp.*`` events as they arrive.

        The stream ends at the turn's terminal response, after every event
        received before it; a rejected prompt raises there. Closing the stream
        early leaves the prompt with the session: the next prompt on this
        adapter waits for that answer first.
        """
        self.validate_request(request)
        await self._ensure_connection(transport, request)
        turn = await self._start_turn(self._prompt_params(request))
        position = 0
        while True:
            try:
                await asyncio.wait_for(turn.wakeup.wait(), turn.remaining())
            except asyncio.TimeoutError as error:
                await self._abandon_for_timeout(error)
            turn.wakeup.clear()
            while position < len(turn.events):
                yield turn.events[position]
                position += 1
            if turn.response.done():
                try:
                    payload = turn.response.result()
                except _AcpConnectionLost as error:
                    raise _lost(turn, error) from error
                if "error" in payload:
                    raise _jsonrpc_exception(payload["error"])
                return

    def _prompt_params(self, request: AdapterRequest) -> dict[str, Any]:
        if isinstance(request.input, dict):
            return {"sessionId": self._session_id, **request.input}
        return {"sessionId": self._session_id, "prompt": str(request.input)}

    async def cancel(self, transport) -> None:
        """Protocol-level cancel: the harness stops the active prompt."""
        if self._connection is None or self._session_id is None:
            raise InvalidStateError("cancel requires an established ACP session")
        await self._connection.send_text(
            _jsonrpc_notification("session/cancel", {"sessionId": self._session_id})
        )

    async def close(self) -> None:
        """Close the connection and the reader task."""
        await self._release()


def _lost(turn: _Turn, error: BaseException) -> OutcomeUnknownError:
    """The prompt was sent, but no terminal response will ever arrive for it."""
    return OutcomeUnknownError(
        f"ACP connection lost before the prompt response: {error}", binding_id=turn.binding_id
    )


def _update_kind(params: Any) -> str:
    """``acp.<sessionUpdate>``, the ACP v1 discriminator of a ``session/update``."""
    update = params.get("update") if isinstance(params, dict) else None
    kind = update.get("sessionUpdate") if isinstance(update, dict) else None
    return f"acp.{kind}" if isinstance(kind, str) and kind else "acp.update"


class _AcpMethodError(Exception):
    def __init__(self, run_error: RunError) -> None:
        self.run_error = run_error
        super().__init__(run_error.message)


def _checked(payload: dict[str, Any]) -> Any:
    if "error" in payload:
        raise _jsonrpc_exception(payload["error"])
    return payload.get("result")


def _jsonrpc_exception(error: dict[str, Any]) -> _AcpMethodError:
    code = error.get("code")
    message = str(error.get("message") or "JSON-RPC error")
    if code == -32601:
        return _AcpMethodError(
            RunError(code="acp.method_not_found", message=message, detail=error, outcome=OUTCOME_TERMINAL)
        )
    if code == -32700:
        return _AcpMethodError(
            RunError(code="acp.parse_error", message=message, detail=error, outcome=OUTCOME_TERMINAL)
        )
    return _AcpMethodError(
        RunError(code=f"acp.{code}", message=message, detail=error, outcome=OUTCOME_TERMINAL)
    )
