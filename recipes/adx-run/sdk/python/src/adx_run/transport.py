"""Data-plane transport: /agent/http and /agent/ws with binding discipline.

Owns the three mechanisms adapters must never bypass: the **identity
guardrail** (first ``X-ADX-Binding-Id`` pinned, echoed on every later
request); the **parameter first flight** (``X-ADX-Parameters`` only until the
server confirms an identity — existing bindings ignore new parameters); the
**single deadline** (one absolute timeout up to the response headers; an
established stream is never cut).

Delivery failures raise :class:`TransportError` (retry-safe); timeouts and
post-delivery failures raise :class:`OutcomeUnknownError` (may be committed;
retry with the pinned identity, never a new one).
"""

from __future__ import annotations

import asyncio
import functools
import ssl
from typing import Any, AsyncIterator, Iterable, Mapping, Sequence
from urllib.parse import urlencode

import httpx

from .encoding import (
    BINDING_ID_HEADER,
    PARAMETERS_HEADER,
    build_target_urn,
    decode_binding_id,
    encode_binding_id,
    encode_parameters,
    validate_business_path,
)
from .errors import (
    OutcomeUnknownError,
    PlanValidationError,
    ResponseLimitExceededError,
    ServerError,
    TransportError,
    UnavailableError,
    classify_platform_error,
)
from .validation import validate_identifier, validate_port

AUTH_HEADER = "x-adx-auth"
TRACE_HEADER = "x-trace-id"
#: Maximum bytes read when classifying an error body (server-side JSON limit).
ERROR_BODY_BYTES = 1024 * 1024

#: Headers the transport owns; caller-supplied values fail closed.
RESERVED_HEADERS = frozenset(
    {
        AUTH_HEADER,
        BINDING_ID_HEADER,
        PARAMETERS_HEADER,
        "host",
        "content-length",
        "transfer-encoding",
        "connection",
        "upgrade",
        "proxy-authorization",
    }
)


class BindingGuardrail:
    """The pinned binding identity: first capture wins, it is never cleared.

    A preset id is only a local *selection*; :attr:`confirmed` turns true once
    a server response carries a decodable identity header.
    """

    def __init__(self, binding_id: str | None = None) -> None:
        if binding_id is not None:
            validate_identifier(binding_id, "binding_id")
        self._binding_id = binding_id
        self._confirmed = False

    @property
    def binding_id(self) -> str | None:
        return self._binding_id

    @property
    def confirmed(self) -> bool:
        """Whether the server has acknowledged a binding identity."""
        return self._confirmed

    def capture(self, raw_header: str | None) -> str | None:
        """Decode one response header and pin it if first.

        Decoding failures are ignored (mirroring the CLI) so a malformed
        notice never hides an already received business response.
        """
        if raw_header is None:
            return self._binding_id
        try:
            decoded = decode_binding_id(raw_header)
        except PlanValidationError:
            return self._binding_id
        self._confirmed = True
        if self._binding_id is None:
            self._binding_id = decoded
        elif decoded != self._binding_id:
            # The pinned identity stays authoritative; a different server echo
            # usually means the old binding was deleted (generation isolation).
            pass
        return self._binding_id

    def header_value(self) -> str | None:
        """The encoded request header value, or ``None`` while unpinned."""
        if self._binding_id is None:
            return None
        return encode_binding_id(self._binding_id)


class ParameterFirstFlight:
    """``X-ADX-Parameters`` lives only until the binding identity is confirmed."""

    def __init__(self, parameters: Mapping[str, str] | None) -> None:
        self._header = encode_parameters(parameters) if parameters else None
        self._pinned = False

    @property
    def pinned(self) -> bool:
        return self._pinned

    def pin(self) -> None:
        self._pinned = True

    def header_value(self) -> str | None:
        if self._pinned or not self._header:
            return None
        return self._header


class BusinessResponse:
    """One business response with identity already captured.

    The body is pulled from the stream once into a cache: ``platform_error()``
    peeks for classification; ``stream_bytes()`` / ``read_all()`` replay the
    cache and continue where the peek stopped. A business error body is never
    lost to classification (httpx streams cannot be read twice).

    This object owns the underlying HTTP response: every way of finishing with
    it (``read_all``, a platform-error classification, the end of
    ``stream_bytes``) releases the response and its connection, also when the
    consumer stops early.
    """

    def __init__(self, response: httpx.Response, guardrail: BindingGuardrail, *, token: str = "") -> None:
        self._response = response
        self.status = response.status_code
        self.trace_id = response.headers.get(TRACE_HEADER)
        self.binding_id = guardrail.capture(response.headers.get(BINDING_ID_HEADER))
        #: Whether this response carried the binding identity echo. Every
        #: forwarded business response does (the gateway writes it); a plain
        #: 5xx without it was answered at the gateway edge before forwarding.
        self._identity_echoed = BINDING_ID_HEADER in response.headers
        #: The tenant token, so a body the server echoes is redacted when classified.
        self._token = token
        self._chunks: list[bytes] = []
        self._read = 0
        self._source: AsyncIterator[bytes] | None = None
        self._done = False
        #: Set only when the body ended naturally; a ``_done`` without it is
        #: an early end (failure, aclose) — the cache holds a prefix.
        self._completed = False

    @property
    def headers(self) -> httpx.Headers:
        """Raw response headers; the identity headers ride here uncopied."""
        return self._response.headers

    async def _next_chunk(self) -> bytes | None:
        """Pull the next source chunk into the cache; ``None`` once exhausted."""
        if self._done:
            return None
        if self._source is None:
            self._source = self._response.aiter_bytes()
        try:
            chunk = await self._source.__anext__()
        except StopAsyncIteration:
            self._done = True
            self._completed = True
            return None
        except (httpx.TransportError, httpx.DecodingError) as error:
            # DecodingError rides under RequestError, not TransportError: a
            # broken content encoding fails the read the same way.
            self._done = True
            raise OutcomeUnknownError(f"response stream failed: {error}") from error
        self._chunks.append(chunk)
        self._read += len(chunk)
        return chunk

    async def aclose(self) -> None:
        """Release the underlying response and its connection; safe to repeat."""
        self._done = True
        await self._response.aclose()

    async def stream_bytes(self) -> AsyncIterator[bytes]:
        """Iterate the body without any deadline; failures are outcome-unknown.

        The generator owns the response: the iteration ends (end of body,
        failure) or is closed early by a consumer, the response is released.
        """
        position = 0
        try:
            while position < len(self._chunks):
                yield self._chunks[position]
                position += 1
            chunk = await self._next_chunk()
            while chunk is not None:
                yield chunk
                chunk = await self._next_chunk()
        finally:
            await self.aclose()

    async def read_all(self, limit: int) -> bytes:
        """Read the full body under an explicit budget; never truncate silently."""
        # Replay what a classification peek cached, then continue behind it.
        chunks = list(self._chunks)
        total = sum(map(len, chunks))
        if self._done and not self._completed:
            # The source ended early — a failed read or an aclose: what is
            # cached is a prefix, never the full body.
            raise OutcomeUnknownError("response body was not fully read")
        try:
            while True:
                if total > limit:
                    raise ResponseLimitExceededError(
                        f"response exceeded the {limit}-byte budget; output discarded"
                    )
                chunk = await self._next_chunk()
                if chunk is None:
                    return b"".join(chunks)
                chunks.append(chunk)
                total += len(chunk)
        finally:
            await self.aclose()

    async def platform_error(self, *, token: str | None = None) -> ServerError | None:
        """Classify a non-success response; ``None`` = business response.

        Peeks ≤ :data:`ERROR_BODY_BYTES` (a larger body cannot be a platform
        envelope) and stays fully available to the adapters; business
        failures surface through the adapters, never here. The transport's
        token redacts what the server echoes back.
        """
        if self.status < 400:
            return None
        while not self._done and self._read <= ERROR_BODY_BYTES:
            await self._next_chunk()
        if self._read > ERROR_BODY_BYTES:
            return None
        error = classify_platform_error(
            self.status,
            b"".join(self._chunks),
            trace_id=self.trace_id,
            token=self._token if token is None else token,
        )
        if error is None and self.status == 503 and not self._identity_echoed:
            # A plain 503 without the identity echo never reached the harness:
            # the gateway edge answered it (an auth-dependency outage,
            # error-contract.md) — an unavailability, not a business failure.
            return UnavailableError(
                "the gateway returned a plain 503 before the request was forwarded",
                status=self.status,
                trace_id=self.trace_id,
            )
        if error is not None:
            # A platform failure ends the exchange: the adapters never read on.
            await self.aclose()
        return error


class WsConnection:
    """A managed WebSocket to the harness; identity was captured at handshake."""

    def __init__(self, connection: Any, guardrail: BindingGuardrail) -> None:
        self._connection = connection
        response = getattr(connection, "response", None)
        headers = getattr(response, "headers", None)
        self.trace_id = headers.get(TRACE_HEADER) if headers else None
        self.binding_id = guardrail.capture(headers.get(BINDING_ID_HEADER)) if headers else None

    async def send_text(self, text: str) -> None:
        await self._connection.send(text)

    async def send_bytes(self, data: bytes) -> None:
        await self._connection.send(data)

    async def receive(self) -> str | bytes:
        return await self._connection.recv()

    async def close(self) -> None:
        await self._connection.close()


class DataPlaneTransport:
    """The transport handed to adapters; it hides auth, routing and identity."""

    def __init__(
        self,
        client: httpx.AsyncClient,
        *,
        template: str,
        reference: str,
        port: int | None = None,
        timeout_seconds: float,
        token: str = "",
        guardrail: BindingGuardrail | None = None,
        parameters: Mapping[str, str] | None = None,
        ws_connector: Any | None = None,
        ca: str | None = None,
    ) -> None:
        if port is not None:
            validate_port(port)
        validate_identifier(template, "template")
        self._client = client
        self._target_urn = build_target_urn(template, reference)
        self._port = port
        self._timeout = timeout_seconds
        self._token = token
        self._ca = ca
        self.guardrail = guardrail or BindingGuardrail()
        self.parameters_flight = ParameterFirstFlight(parameters)
        self._ws_connector = ws_connector

    # ------------------------------------------------------------- requests

    @property
    def timeout_seconds(self) -> float:
        """The run's deadline up to the response headers; adapters with their own handshake use it."""
        return self._timeout

    async def business_request(
        self,
        method: str,
        path: str,
        *,
        headers: Mapping[str, str] | None = None,
        content: bytes | None = None,
        query: Sequence[tuple[str, str | None]] | None = None,
    ) -> BusinessResponse:
        """Send one business request; the deadline ends at the response headers."""
        if method.upper() == "CONNECT":
            raise PlanValidationError("business requests need a normal HTTP method")
        validate_business_path(path)
        for key, _ in query or ():
            if key in ("target", "port"):
                raise PlanValidationError("business query cannot contain target or port")
        request_headers = self._build_headers(headers)
        request = self._client.build_request(
            method, self._route("http", path, query), headers=request_headers, content=content
        )
        response = await self._send_with_deadline(request)
        business = BusinessResponse(response, self.guardrail, token=self._token)
        # Only the server confirms a binding (success or an identity header); a
        # locally preset id alone must not end the parameter first flight.
        if response.status_code < 400 or self.guardrail.confirmed:
            self.parameters_flight.pin()
        return business

    def _route(
        self, entry: str, path: str, query: Sequence[tuple[str, str | None]] | None = None
    ) -> str:
        """The gateway route ``/agent/<entry><path>`` of one business request.

        ``target`` (and ``port``) come first. The query carried by ``path``
        follows byte for byte: the gateway forwards those fields to the
        business untouched, so they are never decoded and re-encoded here.
        Only the explicit ``query`` pairs are encoded, by this call.
        """
        main, _, path_query = path.partition("?")
        pairs: list[tuple[str, str]] = [("target", self._target_urn)]
        if self._port is not None:
            pairs.append(("port", str(self._port)))
        route = f"/agent/{entry}{main}?{urlencode(pairs)}"
        if path_query:
            route += f"&{path_query}"
        if query:
            route += "&" + urlencode([(key, "" if value is None else value) for key, value in query])
        return route

    async def _send_with_deadline(self, request: httpx.Request) -> httpx.Response:
        # The request carries no read timeout: the deadline up to the response
        # headers is enforced right here (on any client), and an established
        # body is never cut by a client's default read timeout. Stored in the
        # dict form httpx itself uses for this extension.
        request.extensions["timeout"] = httpx.Timeout(self._timeout, read=None).as_dict()
        try:
            # asyncio.wait_for keeps Python 3.10 compatibility; the deadline
            # covers send up to the response headers only.
            return await asyncio.wait_for(self._client.send(request, stream=True), self._timeout)
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout) as error:
            # The request was never delivered; retrying is safe. A pool timeout
            # is raised while still waiting for a connection.
            raise TransportError(f"connection to the gateway failed: {error}") from error
        except asyncio.TimeoutError as error:
            raise OutcomeUnknownError(
                f"request did not reach the response headers within {self._timeout} seconds"
            ) from error
        except (httpx.TransportError, httpx.DecodingError) as error:
            # Delivered or unknown: treat as a possible write, never replay.
            # A broken content encoding (DecodingError) is a read failure on a
            # response that already started, not an undelivered request.
            raise OutcomeUnknownError(f"request failed after being sent: {error}") from error

    def _build_headers(self, user_headers: Mapping[str, str] | None) -> dict[str, str]:
        headers: dict[str, str] = {}
        if user_headers:
            validate_business_headers(user_headers)
            headers.update(user_headers)
        if self._token:
            headers[AUTH_HEADER] = f"Bearer {self._token}"
        binding = self.guardrail.header_value()
        if binding is not None:
            headers[BINDING_ID_HEADER] = binding
        parameters = self.parameters_flight.header_value()
        if parameters is not None:
            headers[PARAMETERS_HEADER] = parameters
        return headers

    # ---------------------------------------------------------------- websockets

    async def ws_connect(
        self,
        path: str = "/",
        *,
        extra_headers: Mapping[str, str] | None = None,
        max_size: int | None = None,
    ) -> WsConnection:
        """Open a managed WebSocket; the 101 handshake carries the identity.

        The handshake is due at the transport's ``timeout_seconds`` — no
        library-default open timeout outlives it. ``max_size`` is the frame
        ceiling for the WebSocket library (adapters pass their response
        budget); a custom ``ws_connector`` owns its own sizing.
        """
        validate_business_headers(extra_headers or ())
        validate_business_path(path)
        scheme = "wss" if str(self._client.base_url).startswith("https") else "ws"
        # The same builder as the HTTP data plane, so the target travels as one
        # query value and the business query byte for byte on both transports.
        url = self._client.build_request("GET", self._route("ws", path)).url.copy_with(scheme=scheme)
        headers = dict(self._build_headers(extra_headers))
        connector = self._ws_connector or functools.partial(
            _default_ws_connector,
            ca=self._ca,
            token=self._token,
            open_timeout=self._timeout,
            max_size=max_size,
        )
        try:
            connection = await asyncio.wait_for(connector(str(url), headers), self._timeout)
        except asyncio.TimeoutError as error:
            # The upgrade never completed: nothing business-level was
            # delivered, and a retry reuses the pinned identity. A builtin
            # TimeoutError (an OSError on Python 3.10) is caught below alike.
            raise TransportError(
                f"WebSocket handshake was not completed within {self._timeout} seconds"
            ) from error
        except OSError as error:
            self._capture_rejection(error)
            raise TransportError(f"WebSocket connection failed: {error}") from error
        except ServerError as error:
            self._capture_rejection(error)
            raise
        # A completed handshake confirmed the binding, exactly like a success
        # status on the HTTP data plane: the parameters stop flying.
        self.parameters_flight.pin()
        return WsConnection(connection, self.guardrail)

    def _capture_rejection(self, error: BaseException) -> None:
        """A refused upgrade can still confirm the identity: capture it.

        A rejection that carries the binding header pins the identity, and an
        identity the server confirmed ends the parameter first flight — the
        same rule the HTTP data plane applies to a response.
        """
        self.guardrail.capture(getattr(error, "raw_binding_header", None))
        if self.guardrail.confirmed:
            self.parameters_flight.pin()


def validate_business_headers(headers: Iterable[str]) -> None:
    """Reject transport-owned headers before anything is sent."""
    for key in headers:
        if key.lower() in RESERVED_HEADERS:
            raise PlanValidationError(f"header {key} is managed by the SDK")


async def _default_ws_connector(
    url: str,
    headers: dict[str, str],
    *,
    ca: str | None = None,
    token: str = "",
    open_timeout: float | None = None,
    max_size: int | None = None,
) -> Any:
    from websockets.asyncio.client import connect
    from websockets.exceptions import InvalidStatus, WebSocketException

    # ``ssl`` is passed only for a privately verified ``wss`` handshake: the
    # library rejects an explicit ``ssl=None`` on ``wss://`` (that would mean
    # no TLS) and any ``ssl`` argument on ``ws://``. Without ``ca`` the library
    # verifies ``wss://`` against the system trust store.
    options: dict[str, Any] = (
        {"ssl": ssl.create_default_context(cafile=ca)} if ca and url.startswith("wss://") else {}
    )
    if open_timeout is not None:
        # The library's own 10s default must not outlive the run's deadline;
        # its timeout also cleans the socket up on its own.
        options["open_timeout"] = open_timeout
    if max_size is not None:
        # One frame must fit the response budget; the library's default 1MiB
        # cap would close a large but legitimate turn mid-response.
        options["max_size"] = max_size
    try:
        return await connect(url, additional_headers=headers, **options)
    except InvalidStatus as error:
        # The gateway answered the upgrade with an HTTP response. A platform
        # envelope in it classifies like any data-plane response, so a
        # rejection that may have taken effect (``outcome_unknown``) or asks
        # for a backoff (``not_ready``) keeps its meaning.
        response = error.response
        platform_error = classify_platform_error(
            response.status_code,
            bytes(response.body),
            trace_id=response.headers.get(TRACE_HEADER),
            token=token,
        )
        if platform_error is not None:
            raw_binding = response.headers.get(BINDING_ID_HEADER)
            if raw_binding is not None:
                # The refused upgrade still names the binding: carried for
                # ws_connect() to capture into the guardrail.
                platform_error.raw_binding_header = raw_binding  # type: ignore[attr-defined]
            raise platform_error from error
        rejection = OSError(f"WebSocket handshake rejected with HTTP {response.status_code}")
        raw_binding = response.headers.get(BINDING_ID_HEADER)
        if raw_binding is not None:
            # A plain-text rejection can still name the binding: carried for
            # ws_connect() to capture into the guardrail.
            rejection.raw_binding_header = raw_binding  # type: ignore[attr-defined]
        raise rejection from error
    except WebSocketException as error:
        # The server refused the handshake (e.g. the service is not a
        # WebSocket endpoint): nothing was delivered, which is what OSError
        # means to ws_connect().
        raise OSError(f"WebSocket handshake failed: {error}") from error
