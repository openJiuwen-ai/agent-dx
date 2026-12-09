"""Agent Client Protocol adapter: JSON-RPC 2.0 over one WebSocket.

The only M1 protocol with native multi-turn and protocol-level cancel. One
adapter instance owns one connection: ``initialize`` + ``session/new`` on
first use, ``session/prompt`` per invocation, ``session/update`` → ``acp.*``
events, ``session/cancel`` to cancel. JSON-RPC ids are monotonic per
connection, matched by id. The handshake (the connection and both of its
requests together) and every turn end at the run's ``timeout_seconds``; a
request the agent sends (a permission ask above all) is answered at once and
fail closed, never left waiting.

A *turn* (the ACP v1 prompt turn) starts when ``session/prompt`` is sent and
ends at that request's terminal response. The ``session/update``
notifications received before the response belong to the turn and are
returned with its result. A frame that arrives after the response, or while
no prompt is in flight, is dropped with a warning and not kept for a later
turn — a best-effort boundary with a disclosed limit: the drop window stays
open only for a short drain (:data:`_TURN_DRAIN_SECONDS`, capped by the
call's remaining budget), so a straggler arriving after it can still be
attributed to the next turn. An agent that answers before its own updates
end is already off-protocol.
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
    ServerError,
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
#: ``stopReason`` → result status. Only ``end_turn`` ends a successful turn
#: (ACP v1): a truncated turn (``max_tokens``, ``max_turn_requests``), a
#: ``refusal``, an unknown or a missing reason is a failure, never a success.
_STOP_STATUSES = {"end_turn": "succeeded", "cancelled": "cancelled"}
#: How long the turn boundary stays open after a response: straggler frames
#: of the answered turn are dropped while it still owns ``self._turn``; the
#: next prompt sent immediately would otherwise adopt them as its own.
_TURN_DRAIN_SECONDS = 0.2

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
        self.trace_id: str | None = None
        self.deadline = 0.0
        #: Monotonic time the terminal response landed; the turn boundary
        #: drains stragglers until shortly after it.
        self.completed_at: float | None = None
        #: A protocol violation observed mid-turn: the response cannot be
        #: trusted to describe the exchange, so the turn fails closed.
        self.violation: RunError | None = None

    def remaining(self) -> float:
        """Seconds left until the response deadline (never negative)."""
        return max(0.0, self.deadline - time.monotonic())


class _AcpConnectionLost(Exception):
    """Internal: the connection went down before a response arrived."""


class AcpAdapter(HarnessAdapter):
    """ACP over WebSocket: native sessions, streaming updates, real cancel."""

    name = "acp"
    # ``input_required`` stays off: the SDK offers no interactive approval, a
    # permission ask is answered ``cancelled`` (see ``_refuse``).
    capabilities = AdapterCapabilities(
        streaming=True,
        cancel=True,
        multi_turn_native=True,
        transports=("ws",),
    )

    def __init__(self, *, path: str = "/", client_capabilities: dict[str, Any] | None = None) -> None:
        self._path = path
        #: The response byte budget; one WebSocket frame must fit it.
        self._body_budget = 0
        #: The run's deadline (``timeout_seconds``), fixed at the first connect.
        self._timeout = 0.0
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
        #: Serializes claiming a turn: the check-then-send of ``_start_turn``
        #: must be atomic, or two concurrent calls overwrite each other's turn.
        self._turn_lock = asyncio.Lock()
        self._reader_task: asyncio.Task | None = None
        #: Set once the connection was lost or abandoned; such a session is never reused.
        self._broken: RunError | None = None
        self._agent_info: dict[str, Any] | None = None

    @property
    def binding_id(self) -> str | None:
        """The binding identity captured at the handshake."""
        return self._connection.binding_id if self._connection else None

    @property
    def session_id(self) -> str | None:
        """The ACP session id of the live connection, if one is established."""
        return self._session_id

    # ------------------------------------------------------------ lifecycle

    async def _ensure_connection(self, transport, request: AdapterRequest) -> None:
        if self._broken is not None:
            raise InvalidStateError(
                f"the ACP connection was lost ({self._broken.message}); start a new runtime"
            )
        self._timeout = transport.timeout_seconds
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
        # One absolute deadline covers the connection and both handshake requests.
        deadline = time.monotonic() + self._timeout
        try:
            connection = await asyncio.wait_for(
                transport.ws_connect(
                    path, extra_headers=headers or None, max_size=self._body_budget or None
                ),
                self._timeout,
            )
        except asyncio.TimeoutError as error:
            raise TransportError("ACP WebSocket handshake was not completed in time") from error
        try:
            await self._open_session(connection, path, headers, deadline)
        except asyncio.CancelledError:
            # The handshake was cancelled mid-way: the half-initialized
            # connection must not survive as reusable — its next prompt would
            # carry a null sessionId. Nothing was delivered.
            await self._release()
            raise
        except Exception as error:
            # Nothing was delivered before the session existed: the adapter
            # stays usable and a later call may attempt the handshake again.
            await self._release()
            self._broken = None
            raise TransportError(f"ACP session handshake failed: {error}") from error

    async def _open_session(
        self, connection, path: str, headers: dict[str, str], deadline: float
    ) -> None:
        self._connection = connection
        self._handshake = (path, headers)
        self._reader_task = asyncio.create_task(self._read_loop())
        initialize = await self._request(
            "initialize",
            {"protocolVersion": _PROTOCOL_VERSION, "clientCapabilities": self._client_capabilities},
            deadline,
        )
        self._agent_info = initialize
        new_session = await self._request("session/new", {"cwd": "/", "mcpServers": []}, deadline)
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
                    await self._protocol_violation(f"undecodable frame: {message[:120]!r}")
                    continue
                if not isinstance(payload, dict) or not _frame_is_jsonrpc(payload):
                    # An array, a scalar or a dict without the JSON-RPC shape:
                    # the peer is broken, the turn never reads as succeeded.
                    await self._protocol_violation(f"not a JSON-RPC 2.0 message: {message[:120]!r}")
                    continue
                if "id" in payload and ("result" in payload or "error" in payload):
                    self._resolve(payload)
                    continue
                if "id" in payload and "method" in payload:
                    # A request from the agent. The turn sees it as an event;
                    # the reply never grants anything (see _refuse).
                    turn = self._turn
                    if turn is not None and not turn.response.done():
                        turn.events.append(
                            Event(kind=f"acp.{payload['method']}", data=payload.get("params"))
                        )
                        turn.wakeup.set()
                    await self._refuse(payload)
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

    async def _protocol_violation(self, what: str) -> None:
        """A frame the protocol cannot carry: the waiting turn fails closed."""
        error = RunError(
            code="acp.protocol_error",
            message=what,
            retry=RETRY_NEVER,
            outcome=OUTCOME_TERMINAL,
        )
        turn = self._turn
        if turn is not None and not turn.response.done():
            turn.violation = error
            # Settled now, not at the deadline: the wire is already known to be
            # untrustworthy, so waiting on would only turn a terminal protocol
            # failure into a misleading outcome-unknown timeout.
            turn.response.set_result({"result": None})
            turn.completed_at = time.monotonic()
            turn.wakeup.set()
            return
        for future in self._pending.values():
            if not future.done():
                future.set_exception(_AcpMethodError(error))
        if not self._pending:
            _LOGGER.warning("ACP protocol violation outside a turn: %s", what)

    def _resolve(self, payload: dict[str, Any]) -> None:
        message_id = payload["id"]
        if not isinstance(message_id, int):
            return
        turn = self._turn
        if turn is not None and message_id == turn.message_id and not turn.response.done():
            turn.response.set_result(payload)
            turn.completed_at = time.monotonic()
            turn.wakeup.set()
        elif message_id in self._pending and not self._pending[message_id].done():
            self._pending[message_id].set_result(payload)

    async def _refuse(self, payload: dict[str, Any]) -> None:
        """Answer a request the agent sent, fail closed: nothing is ever granted.

        A permission ask gets ACP's ``cancelled`` outcome; any other method is
        refused as unsupported, so the agent never waits on this client.
        """
        if payload["method"] == "session/request_permission":
            answer: dict[str, Any] = {"result": {"outcome": {"outcome": "cancelled"}}}
        else:
            answer = {"error": {"code": -32601, "message": "method not supported by this client"}}
        await self._connection.send_text(
            json.dumps({"jsonrpc": _JSONRPC, "id": payload["id"], **answer})
        )

    async def _request(
        self, method: str, params: dict[str, Any] | None, deadline: float
    ) -> Any:
        """One handshake request (``initialize`` / ``session/new``), due at ``deadline``."""
        self._next_id += 1
        message_id = self._next_id
        future: asyncio.Future = asyncio.get_running_loop().create_future()
        self._pending[message_id] = future
        try:
            await self._connection.send_text(_jsonrpc_request(message_id, method, params))
            payload = await asyncio.wait_for(future, max(0.0, deadline - time.monotonic()))
        except _AcpConnectionLost as error:
            raise TransportError(f"connection lost: {error}") from error
        except asyncio.TimeoutError as error:
            raise TransportError(f"{method} was not answered in time") from error
        finally:
            self._pending.pop(message_id, None)
        return _checked(payload)

    async def _start_turn(self, params: dict[str, Any]) -> _Turn:
        """Send ``session/prompt``; a turn still in flight is awaited first."""
        async with self._turn_lock:
            # One turn at a time, atomically: the lock spans the check, the
            # wait for a previous turn and the send, so two concurrent calls
            # queue instead of overwriting each other's turn. One budget
            # covers the whole call: the wait for a previous turn, the
            # straggler drain and this turn's response wait all end at the
            # deadline fixed here.
            deadline = time.monotonic() + self._timeout
            if self._turn is not None:
                # A prompt whose consumer left (a stream closed early) still
                # holds the session until the agent answers it.
                await self._wait_previous_turn(self._turn, deadline)
                await self._drain_stragglers(self._turn, deadline)
            # The previous turn's failure, or a disconnect landing while it
            # was waited for or drained, can end the session after the checks
            # above ran: this prompt is then confirmed unsent — a clean state
            # error, never an outcome-unknown for a request never on the wire.
            if self._connection is None or self._session_id is None:
                cause = f" ({self._broken.message})" if self._broken is not None else ""
                raise InvalidStateError(
                    f"the ACP session ended before this prompt was sent{cause}; start a new runtime"
                )
            turn = self._turn = _Turn()
            self._next_id += 1
            turn.message_id = self._next_id
            turn.binding_id = self.binding_id
            turn.trace_id = self._connection.trace_id
            turn.deadline = deadline
            try:
                await self._connection.send_text(
                    _jsonrpc_request(turn.message_id, "session/prompt", params)
                )
            except asyncio.CancelledError:
                # The prompt's delivery was interrupted: whether it reached the
                # agent is unknown, so the turn is abandoned (never left as a
                # pending wait for the next call to time out on) and the
                # cancellation propagates.
                await self._abandon(TimeoutError("the prompt send was cancelled"))
                raise
            except Exception as error:  # noqa: BLE001 - the delivery state is what matters
                # The send broke: whether the prompt was delivered is unknown.
                await self._abandon(error)
                raise OutcomeUnknownError(
                    f"ACP prompt could not be sent: {error}", binding_id=turn.binding_id
                ) from error
            return turn

    async def _drain_stragglers(self, previous: _Turn, deadline: float) -> None:
        """Hold the turn boundary open briefly after a response.

        A frame the agent sends after answering belongs to no turn; while the
        answered turn still owns ``self._turn`` the reader drops it. Sending
        the next prompt immediately would replace ``self._turn`` and let those
        stragglers pass as the new turn's events, so the boundary stays open
        for a short drain first. The drain shares the calling turn's budget —
        the deadline was fixed before the previous turn was awaited, so the
        drain and the response wait that follows split the remaining time and
        a call never spends a fresh ``timeout_seconds`` on top of the drain.
        A window that would consume the last of the budget collapses instead:
        the response wait ahead needs the deadline more than the boundary
        does. A straggler slower than the drain remains possible — an agent
        that answers before its own updates end is already off-protocol.
        """
        completed = previous.completed_at
        if completed is None:
            return
        elapsed = time.monotonic() - completed
        window = _TURN_DRAIN_SECONDS - elapsed
        remaining = deadline - time.monotonic()
        budget = window if window < remaining else 0.0
        if budget > 0:
            await asyncio.sleep(budget)

    async def _wait_previous_turn(self, previous: _Turn, deadline: float) -> None:
        """Settle the previous turn before this call sends; its failures are its own.

        The new prompt has not been sent when the old turn fails — a lost
        connection, silence to its deadline, an unwatched cancellation: the
        old outcome may be committed, this one is confirmed not. The caller
        gets a clean state error carrying the old failure as its cause, not
        an outcome-unknown that would read as this request possibly
        committed. This caller's own cancellation propagates unchanged.
        """
        try:
            await self._await_turn(previous, deadline)
        except OutcomeUnknownError as error:
            raise InvalidStateError(
                f"the previous ACP turn failed before this prompt was sent ({error}); "
                "start a new runtime"
            ) from error

    async def _await_turn(self, turn: _Turn, deadline: float | None = None) -> dict[str, Any]:
        """The turn's terminal response; a lost connection or silence is an unknown outcome."""
        if turn.response.done():
            # A settled future answers at once, without wait_for: its shield
            # wrapper needs a loop tick to reflect it, which a spent budget
            # (a timeout of zero) cannot spare.
            return turn.response.result()
        timeout = turn.remaining()
        if deadline is not None:
            # A wait for a previous turn ends at this call's deadline too:
            # one budget covers the whole call.
            timeout = min(timeout, deadline - time.monotonic())
        try:
            # The shared response future is shielded: a caller cancelling its
            # own wait must not cancel the protocol's wait with it.
            return await asyncio.wait_for(asyncio.shield(turn.response), timeout)
        except asyncio.TimeoutError as error:
            await self._abandon_for_timeout(error)
        except asyncio.CancelledError:
            # The waiter was cancelled, not the protocol. The turn's outcome
            # is now unwatched: abandon, so a later call gets a clean state
            # error instead of inheriting a half-cancelled wait.
            await self._abandon(TimeoutError("the invocation was cancelled while waiting"))
            raise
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
        # Whatever waits on this session fails now instead of idling to its
        # deadline: an invoke in flight sees a lost connection (an unknown
        # outcome), a close during a handshake fails it fast.
        for future in self._pending.values():
            if not future.done():
                future.set_exception(_AcpConnectionLost("the connection was closed"))
        turn = self._turn
        if turn is not None and not turn.response.done():
            turn.response.set_exception(_AcpConnectionLost("the connection was closed"))
            turn.wakeup.set()
        reader, self._reader_task = self._reader_task, None
        if reader is not None and reader is not asyncio.current_task():
            reader.cancel()
            await asyncio.gather(reader, return_exceptions=True)
        connection, self._connection = self._connection, None
        if connection is not None:
            await connection.close()
        self._session_id = None

    # ------------------------------------------------------------ contract

    def set_body_budget(self, budget: int) -> None:
        """One WebSocket frame must fit the same budget as one HTTP response."""
        self._body_budget = budget

    def validate_request(self, request: AdapterRequest) -> None:
        if not isinstance(request.input, dict) or "prompt" not in request.input:
            raise PlanValidationError("acp input must be a session/prompt body with 'prompt'")
        if not isinstance(request.input["prompt"], (str, list)):
            # ACP v1: the prompt is an array of content blocks; this SDK also
            # accepts one bare string and wraps it as a text block.
            raise PlanValidationError("acp input 'prompt' must be a string or an array of content blocks")
        if "sessionId" in request.input:
            # The session belongs to this adapter's connection: an input must
            # not point a prompt at another session over it.
            raise PlanValidationError("acp input must not carry sessionId; the adapter owns the session")
        if request.query:
            # The WebSocket route is fixed at the handshake: a per-request
            # query could not reach the agent on the established connection.
            raise PlanValidationError("acp requests cannot carry a business query")

    async def invoke(self, transport, request: AdapterRequest) -> RunResult:
        self.validate_request(request)
        try:
            await self._ensure_connection(transport, request)
        except ServerError as error:
            return _refused(error, transport, request)
        turn = await self._start_turn(self._prompt_params(request))
        payload = await self._await_turn(turn)
        ids = CorrelationIds(
            binding_id=turn.binding_id,
            trace_id=turn.trace_id,
            invocation_id=request.request_id,
        )
        metadata = {"session_id": self._session_id}
        if turn.violation is not None:
            # The wire could not be trusted during this turn: the response
            # does not read as a success whatever it says.
            return RunResult(
                status="failed",
                error=turn.violation,
                ids=ids,
                events=tuple(turn.events),
                metadata=metadata,
            )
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
        status = _STOP_STATUSES.get(reason, "failed")
        failure = _turn_failure(reason)
        return RunResult(
            status=status,
            output=stop,
            # A confirmed cancellation is its own terminal status, not a failure.
            error=None if status in ("succeeded", "cancelled") else failure,
            ids=ids,
            events=tuple(turn.events),
            metadata=metadata,
        )

    async def stream(self, transport, request: AdapterRequest) -> AsyncIterator[Event]:
        """Yield this turn's ``acp.*`` events as they arrive.

        The stream ends at the turn's terminal response, after every event
        received before it. A failed turn ends with the ``business_error``
        notice (the same terminal mapping as ``invoke``): a refusal, a
        truncation, an unknown stopReason or a protocol violation never reads
        as a clean end. A rejected prompt raises there. Closing the stream
        early leaves the prompt with the session: the next prompt on this
        adapter waits for that answer first.
        """
        self.validate_request(request)
        try:
            await self._ensure_connection(transport, request)
        except ServerError as error:
            yield Event(kind="notice", name="platform_error", data=error.kind)
            return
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
                if turn.violation is not None:
                    yield _failure_notice(turn.violation)
                    return
                if "error" in payload:
                    raise _jsonrpc_exception(payload["error"])
                stop = payload.get("result")
                reason = stop.get("stopReason") if isinstance(stop, dict) else None
                if _STOP_STATUSES.get(reason, "failed") != "succeeded":
                    yield _failure_notice(_turn_failure(reason))
                return

    def _prompt_params(self, request: AdapterRequest) -> dict[str, Any]:
        params = {"sessionId": self._session_id, **request.input}
        prompt = params.get("prompt")
        if isinstance(prompt, str):
            # ACP v1: the prompt is an array of content blocks; a bare string
            # is this SDK's convenience spelling of one text block.
            params["prompt"] = [{"type": "text", "text": prompt}]
        return params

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


def _refused(error: ServerError, transport, request: AdapterRequest) -> RunResult:
    """The gateway refused the handshake: a platform failure, as on the HTTP data plane."""
    return RunResult(
        status="outcome_unknown" if isinstance(error, OutcomeUnknownError) else "failed",
        error=RunError.from_platform(error),
        ids=CorrelationIds(
            binding_id=getattr(error, "binding_id", None) or transport.guardrail.binding_id,
            trace_id=error.trace_id,
            invocation_id=request.request_id,
        ),
        metadata={"platform_error": error},
    )


def _lost(turn: _Turn, error: BaseException) -> OutcomeUnknownError:
    """The prompt was sent, but no terminal response will ever arrive for it."""
    return OutcomeUnknownError(
        f"ACP connection lost before the prompt response: {error}", binding_id=turn.binding_id
    )


def _frame_is_jsonrpc(payload: dict[str, Any]) -> bool:
    """Whether a dict frame is a message the reader can route.

    A method call or notification (``method`` is a name), or a response whose
    ``error``, when present, is a JSON-RPC error object — a scalar or a null
    ``error`` is a broken peer, not a response.
    """
    method = payload.get("method")
    if isinstance(method, str) and method:
        return True
    if "id" not in payload:
        return False
    if "error" in payload:
        return isinstance(payload["error"], dict)
    return "result" in payload


def _turn_failure(reason: Any) -> RunError:
    """The failure a non-success terminal ``stopReason`` carries."""
    if reason == "cancelled":
        code = "acp.cancelled"
    elif reason:
        code = f"acp.{reason}"
    else:
        code = "acp.missing_stop_reason"
    return RunError(
        code=code,
        message=f"the agent stopped with stopReason {reason!r}",
        retry=RETRY_NEVER,
        outcome=OUTCOME_TERMINAL,
    )


def _failure_notice(error: RunError) -> Event:
    """A stream's failure signal: the ``business_error`` notice that ends it."""
    return Event(kind="notice", name="business_error", data=error.to_json())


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
