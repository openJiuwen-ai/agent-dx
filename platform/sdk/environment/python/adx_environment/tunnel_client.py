"""TunnelClient: WebSocket-based reverse tunnel for EXECD environments.

Connects to the environment's tunnel WebSocket port through the environment
router (or frontend gateway) and proxies HTTP and application WebSocket
traffic to services running on the client machine.

Architecture:
  [Local Machine]
    upstream (e.g. 127.0.0.1:8000)
         ^ HTTP
    TunnelClient (control WebSocket + HTTP/WebSocket proxy)
         | WS via router/gateway
         v
  [Environment]
    adx-execd tunnel server (Port A:8765 WS, Port B:8766 HTTP)
    environment code → http://127.0.0.1:8766 → WS → local upstream
"""

import asyncio
import contextlib
import http.cookiejar
import json
import logging
import os
import ssl
import threading
import time
import uuid
from typing import Any, Callable, Dict, Iterator, Optional
from urllib.parse import quote, urljoin, urlsplit, urlunsplit

import httpx
import websockets.asyncio.client as ws_client
import websockets.exceptions as ws_exc
from websockets.protocol import State

from .tunnel_protocol import (
    DEFAULT_FAST_PATH_BODY_BYTES,
    DEFAULT_MAX_BODY_BYTES,
    DEFAULT_MAX_INFLIGHT,
    DEFAULT_MAX_WS_MESSAGE_BYTES,
    DEFAULT_STREAM_CHUNK_BYTES,
    DEFAULT_STREAM_WINDOW_FRAMES,
    MAX_V1_BODY_BYTES,
    MIN_STREAM_CHUNK_BYTES,
    MIN_STREAM_PROTOCOL_VERSION,
    PROTOCOL_VERSION,
    BinaryEnvelope,
    BinaryKind,
    ProtocolError,
    hello_frame,
    validate_max_inflight,
)

# Inference-wait pause wiring: transparent continuation over the V3
# protocol pair.  All of it is inert unless the caller enables it and the
# peer speaks tunnel protocol version 3.
from .call_registry import COLLECTING, CallRecord, CallRegistry
from .inference_wait import DefaultInferenceDetector, InferenceRequestDetector, TunnelRequestInfo
from .inflight import EnvInflightState
from .iwp_metrics import IwpMetrics
from .parking import ParkingEntry, ParkingRegistry, call_key
from .inference_trigger import InferenceWaitPolicy, InferenceWaitTrigger

logger = logging.getLogger(__name__)

_RECONNECT_DELAY = 1.0
# Allow the calling thread to enter the next back-to-back update before
# releasing a pending dial. This is independent of the policy RPC duration.
_POLICY_COALESCE_SECONDS = 0.005
_POLICY_WAIT_LIMIT = 0.1
#: Status poll cadence during self-pause suppression (10–15s).
_IWP_POLL_INTERVAL = 12.0
#: Delivery-driven resume attempts before abandoning the self-pause
#: fail-open (a resume can hit Conflict while an
#: unknown-outcome pause is still settling, or the control plane flaps).
#: Slice size the deliverer reads from the cache buffer per step; the
#: emitter re-splits by the negotiated stream chunk anyway.
_DELIVER_SLICE_BYTES = 256 * 1024
#: Why the registry released a call; logged with the dropped answer.
_UNREACHABLE_TOO_LONG = (
    "the tunnel stayed unreachable for a whole HTTP timeout after the "
    "response arrived"
)
#: Answer to execd's replay of a call whose response the SDK dropped.  A
#: restore re-arms execd's wait, so it may ask for the call again; the
#: inference must not run a second time under the same call id.
_DROPPED_RESPONSE_MESSAGE = (
    "inference response dropped: the tunnel stayed unreachable for longer "
    "than the HTTP timeout after the response arrived"
)
_PING_INTERVAL = 20.0
_PING_TIMEOUT = 10.0
_ROUTE_404_WARNING_THRESHOLD = 5
_ROUTE_404_WARNING_INTERVAL = 10
_COMPLETED_FRAME_TTL = 300.0
_COMPLETED_FRAME_LIMIT = 1024
_COMPLETED_FRAME_BYTES_LIMIT = 16 * 1024 * 1024
_WS_CHANNEL_QUEUE_LIMIT = 100
_MAX_CONFIGURED_BODY_BYTES = 1024 * 1024 * 1024
_MAX_CONFIGURED_WS_MESSAGE_BYTES = 8 * 1024 * 1024
_MAX_CONFIGURED_STREAM_CHUNK_BYTES = 64 * 1024
_MAX_CONFIGURED_WINDOW_FRAMES = 1024
_OUTBOUND_QUEUE_FRAMES = 512
_OUTBOUND_CONTROL_RESERVE = 32
_CONTROL_WS_MESSAGE_BYTES = 8 * 1024 * 1024
_HOP_BY_HOP_HEADERS = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    }
)


def _binary_chunks(payload: bytes, chunk_size: int):
    if not payload:
        yield b""
        return
    for start in range(0, len(payload), chunk_size):
        end = start + chunk_size
        yield payload[start:end]


def _positive_int_env(name: str, default: int, maximum: int) -> int:
    raw = os.environ.get(name)
    try:
        value = default if raw is None else int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a positive integer") from exc
    if value <= 0:
        raise ValueError(f"{name} must be greater than zero")
    return min(value, maximum)


def _http_timeout_for_tunnel() -> httpx.Timeout:
    """Preserve the legacy tunnel-wide HTTP timeout environment contract."""
    try:
        seconds = float(os.environ.get("ADX_TUNNEL_HTTP_TIMEOUT", "600"))
    except ValueError:
        seconds = 600.0
    return httpx.Timeout(seconds)


def _header_pairs(headers):
    """Decode legacy dictionaries and ordered header pairs."""
    if isinstance(headers, dict):
        headers = headers.items()
    pairs = []
    for item in headers or []:
        if not isinstance(item, (list, tuple)) or len(item) != 2:
            raise ValueError("tunnel headers must be [name, value] pairs")
        name, value = item
        if not isinstance(name, str) or not isinstance(value, str):
            raise TypeError("tunnel header names and values must be strings")
        pairs.append((name, value))
    return pairs


def _headers_for_rebuilt_request(headers):
    """Return ordered second-hop headers after removing connection metadata."""
    pairs = _header_pairs(headers)
    connection_tokens = set()
    for name, value in pairs:
        if name.lower() != "connection":
            continue
        for token in value.split(","):
            if token.strip():
                connection_tokens.add(token.strip().lower())
    excluded = (
        _HOP_BY_HOP_HEADERS
        | connection_tokens
        | {
            "host",
            "content-length",
            "expect",
        }
    )
    return [(name, value) for name, value in pairs if name.lower() not in excluded]


def _inference_entry(meta: Optional[Dict[str, Any]]) -> Optional[ParkingEntry]:
    """Return the parked entry carried by request-scoped inference meta, if any.

    The request layer attaches an ``entry`` only for inference calls that
    found a parking slot; ``None`` covers "not an inference call" and
    "nothing parked" alike — callers treat both as "no S&F handling".
    """
    if meta is None or not meta.get("inference"):
        return None
    return meta.get("entry")


class _NoCookieJar(http.cookiejar.CookieJar):
    """Keep pooled tunnel requests free of ambient HTTP cookie state."""

    def extract_cookies(self, _response, _request):
        return

    def add_cookie_header(self, _request):
        return


def _ssl_context_for_tunnel(tunnel_ws_url):
    if not tunnel_ws_url.startswith("wss://"):
        return None
    ca_bundle = os.environ.get("ADX_TUNNEL_CA_BUNDLE") or None
    context = ssl.create_default_context(cafile=ca_bundle)
    verify = os.environ.get("ADX_TUNNEL_SSL_VERIFY", "1").strip().lower()
    if verify in ("0", "false", "no"):
        logger.warning("TunnelClient TLS certificate verification is explicitly disabled")
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
    return context


def _reset_response_flow(state: dict[str, Any]) -> None:
    """Retire one connection's credits; the next resume window replaces them."""
    state["ready"].clear()
    state["connection"] = None
    while not state["credits"].empty():
        state["credits"].get_nowait()
    state["changed"].set()


def _close_response_flow(state: dict[str, Any]) -> None:
    _reset_response_flow(state)
    task = state["resume_task"]
    if task is not None and task is not asyncio.current_task():
        task.cancel()


class TunnelClient:
    """WebSocket tunnel from environment back to a local upstream service.

    Usage::

        tunnel = TunnelClient(upstream="127.0.0.1:8000")
        tunnel.start("ws://router/safeID/8765", timeout=30)
        # environment code can now reach local :8000 via its proxy port
        tunnel.stop()

    ``ping_interval`` and ``ping_timeout`` configure JSON application
    heartbeats. WebSocket protocol ping is disabled because some gateways
    don't count control frames when enforcing idle timeouts.
    """

    def __init__(
        self,
        upstream: str,
        token: Optional[str] = None,
        ping_interval: float = _PING_INTERVAL,
        ping_timeout: float = _PING_TIMEOUT,
        *,
        environment_id: Optional[str] = None,
        http_timeout_seconds: Optional[int] = None,
        max_inflight: Optional[int] = None,
        inference_wait_policy: Optional["InferenceWaitPolicy"] = None,
        inference_pause: Optional[Callable[[], object]] = None,
        inference_resume: Optional[Callable[[], object]] = None,
        inference_status: Optional[Callable[[], str]] = None,
        inference_detector: Optional[InferenceRequestDetector] = None,
    ):
        if ping_interval <= 0:
            raise ValueError("ping_interval must be greater than zero")
        if ping_timeout <= 0:
            raise ValueError("ping_timeout must be greater than zero")
        if http_timeout_seconds is not None:
            if type(http_timeout_seconds) is not int or not 1 <= http_timeout_seconds <= 86400:
                raise ValueError("http_timeout_seconds must be an integer between 1 and 86400")
        self._http_timeout = (
            _http_timeout_for_tunnel() if http_timeout_seconds is None else httpx.Timeout(http_timeout_seconds)
        )
        self._upstream = upstream
        # ── inference-wait pause wiring (inert unless all three provided) ──
        self._iwp_policy = inference_wait_policy
        self._iwp_pause = inference_pause
        self._iwp_resume = inference_resume
        self._iwp_status = inference_status
        self._iwp_active = not (
            inference_wait_policy is None
            or inference_pause is None
            or inference_resume is None
        )
        self._iwp_trigger: Optional[InferenceWaitTrigger] = None
        self._iwp_registry: Optional[ParkingRegistry] = None
        self._iwp_inflight: Optional[EnvInflightState] = None
        self._iwp_metrics: Optional[IwpMetrics] = None
        # V3 call registry: survives WS sessions so a
        # checkpoint/restore or jitter drop keeps the delivery bookkeeping.
        self._iwp_calls: Optional[CallRegistry] = None
        # Last session's negotiated protocol version (readable from outside
        # the proxy loop for the session-edge reset decision).
        self._negotiated_protocol_version = 1
        # Pluggable detector at the wiring level; None means the default
        # OpenAI/Anthropic union detector.
        self._iwp_detector: Optional[InferenceRequestDetector] = inference_detector
        # Session-scoped per-request wiring state; cleared on every WS drop
        # together with the in-flight tracker (session edge).
        self._request_meta: Dict[str, Dict[str, Any]] = {}
        self._token = token
        self._environment_id = environment_id
        self._ping_interval = ping_interval
        self._ping_timeout = ping_timeout
        self._protocol_version = _positive_int_env("ADX_TUNNEL_PROTOCOL_VERSION", PROTOCOL_VERSION, PROTOCOL_VERSION)
        # These process-local knobs are optional. Current environment creation does
        # not need to inject them: both peers advertise defaults and negotiate
        # the lower value. Operators can override them independently when the
        # TunnelClient and adx-execd processes need tighter limits.
        self._max_body_size = _positive_int_env(
            "ADX_TUNNEL_MAX_BODY_SIZE",
            DEFAULT_MAX_BODY_BYTES,
            _MAX_CONFIGURED_BODY_BYTES,
        )
        self._max_ws_message_size = _positive_int_env(
            "ADX_TUNNEL_MAX_WS_MESSAGE_SIZE",
            DEFAULT_MAX_WS_MESSAGE_BYTES,
            _MAX_CONFIGURED_WS_MESSAGE_BYTES,
        )
        self._max_stream_chunk = max(
            MIN_STREAM_CHUNK_BYTES,
            _positive_int_env(
                "ADX_TUNNEL_STREAM_CHUNK_BYTES",
                DEFAULT_STREAM_CHUNK_BYTES,
                _MAX_CONFIGURED_STREAM_CHUNK_BYTES,
            ),
        )
        if max_inflight is None:
            raw_inflight = os.environ.get("ADX_TUNNEL_MAX_INFLIGHT")
            try:
                max_inflight = DEFAULT_MAX_INFLIGHT if raw_inflight is None else int(raw_inflight)
            except ValueError as exc:
                raise ValueError("ADX_TUNNEL_MAX_INFLIGHT must be an integer between 1 and 64") from exc
        self._max_inflight = validate_max_inflight(max_inflight)
        self._stream_window_frames = _positive_int_env(
            "ADX_TUNNEL_STREAM_WINDOW_FRAMES",
            DEFAULT_STREAM_WINDOW_FRAMES,
            _MAX_CONFIGURED_WINDOW_FRAMES,
        )
        self._fast_path_body_bytes = _positive_int_env(
            "ADX_TUNNEL_FAST_PATH_BODY_BYTES",
            DEFAULT_FAST_PATH_BODY_BYTES,
            min(self._max_body_size, MAX_V1_BODY_BYTES),
        )
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._thread: Optional[threading.Thread] = None
        self._connected = threading.Event()
        self._stopping = threading.Event()
        self._policy_depth = 0
        self._policy_idle = asyncio.Event()
        self._opening: Optional[asyncio.Task[Any]] = None
        # Loop-bound "dial now" signal: the self-pause release path sets
        # it to skip the remaining reconnect backoff (the collector has
        # already waited an entire inference; the redial is overdue).
        self._dial_now: Optional[asyncio.Event] = None
        #: Event-loop mirror of ``_stopping`` (created per connect loop);
        #: the self-pause waits race on it so stop() wakes them at once.
        self._stop_signal: Optional[asyncio.Event] = None
        #: Test seam: called with a short reason whenever the reconnect loop
        #: enters one of its timed waits.  ``None`` outside tests.
        self._on_wait_entered: Optional[Callable[[str], None]] = None
        #: The one loop timer that releases expired parked bytes (see
        #: :meth:`_arm_expiry`); created per connect loop.
        self._expiry_timer: Optional[asyncio.TimerHandle] = None
        self._expiry_deadline: Optional[float] = None
        self._ws: Any = None
        self._policy_reconnect_ws: Any = None
        self._session_id = str(uuid.uuid4())
        self._resume_state: Optional[dict[str, Any]] = None
        self._http_client: Optional[httpx.AsyncClient] = None
        self._checkpoint_scope_depth = 0
        self._checkpoint_scope_lock = threading.Lock()

    def start(self, tunnel_ws_url: str, timeout: float = 60) -> bool:
        """Start the tunnel client in a background thread.

        Returns True if the WebSocket connected within *timeout* seconds.
        """
        self._stopping.clear()
        self._connected.clear()
        # A stopped loop discards pending policy-release timers.
        self._policy_depth = 0
        self._policy_idle = asyncio.Event()
        self._thread = threading.Thread(
            target=self._run_loop,
            args=(tunnel_ws_url,),
            daemon=True,
            name="tunnel-client",
        )
        self._thread.start()
        return self._connected.wait(timeout=timeout)

    @contextlib.contextmanager
    def policy_update(self) -> Iterator[None]:
        """Hold redials while policy RPCs are replacing the network path."""
        loop = self._loop

        if loop is None or not loop.is_running():
            yield
            return

        with contextlib.suppress(RuntimeError):
            loop.call_soon_threadsafe(self._change_policy_depth, 1)
        try:
            yield
        finally:
            with contextlib.suppress(RuntimeError):
                loop.call_soon_threadsafe(loop.call_later, _POLICY_COALESCE_SECONDS, self._change_policy_depth, -1)

    def _change_policy_depth(self, delta: int) -> None:
        self._policy_depth += delta
        if self._policy_depth:
            self._policy_idle.clear()
        else:
            self._policy_idle.set()

    async def _wait_for_policy_idle(self) -> None:
        while self._policy_depth:
            await self._policy_idle.wait()

    async def _open_websocket(
        self,
        stack: contextlib.AsyncExitStack,
        connect_url: str,
        ssl_context: Optional[ssl.SSLContext],
        headers: dict[str, str],
    ) -> Any:
        # websockets 13 creates a coroutine in connect(). Construct it only
        # once the opening task is running and can immediately await it.
        connection = ws_client.connect(
            connect_url,
            max_size=_CONTROL_WS_MESSAGE_BYTES,
            # Use JSON application frames for the tunnel heartbeat.
            # Some gateways don't count WebSocket control frames as
            # activity and close otherwise healthy idle tunnels.
            ping_interval=None,
            ping_timeout=None,
            close_timeout=5,
            ssl=ssl_context,
            additional_headers=headers,
        )
        return await stack.enter_async_context(connection)

    def reconnect(self) -> None:
        """Retire the active WS or pending handshake in the existing loop.

        Keep the session and resumable requests. Aborting the transport avoids
        waiting for a close handshake on a path invalidated by a policy change.
        """
        loop, opening, ws = self._loop, self._opening, self._ws
        if loop is None or (opening is None and ws is None):
            return
        if not loop.is_running() or self._stopping.is_set():
            return

        def retire() -> None:
            if self._stopping.is_set():
                return
            if opening is not None:
                if self._opening is opening:
                    # A later policy can invalidate the path before the WS
                    # upgrade completes. Only interrupt this attempt.
                    self._cancel_opening()
                    return
                if not opening.done() or opening.cancelled() or opening.exception() is not None:
                    return
                # The upgrade finished before this callback ran.
                target = opening.result()
            else:
                target = ws
            if self._policy_reconnect_ws is target:
                return
            # The peer or heartbeat may already have started closing this socket.
            active = self._ws is target and self._connected.is_set()
            if active and target.state is State.OPEN and not target.transport.is_closing():
                self._policy_reconnect_ws = target
            target.transport.abort()

        try:
            loop.call_soon_threadsafe(retire)
        except RuntimeError:
            logger.debug("tunnel reconnect skipped during shutdown", exc_info=True)

    def _cancel_opening(self) -> None:
        opening = self._opening
        if opening is None:
            return
        if opening.cancel():
            self._opening = None
        elif not opening.cancelled() and opening.exception() is None:
            # The result is ready but the reconnect loop hasn't taken it yet.
            opening.result().transport.abort()
            self._opening = None

    def stop(self) -> None:
        """Signal the tunnel client to stop and wait for the thread.

        Safe to call more than once: every step is a no-op once an earlier
        stop has taken effect, and a caller that arrives while that stop is
        still joining the thread waits for the same exit.
        """
        self._stopping.set()
        if self._opening is not None and self._loop is not None:
            with contextlib.suppress(RuntimeError):
                self._loop.call_soon_threadsafe(self._cancel_opening)
        ws = self._ws
        # Wake the event-loop mirror so any self-pause wait (racing on the
        # stop signal) exits immediately instead of holding the thread until
        # the join timeout (review: 5s shutdown during a slow status query).
        # Feature path only: with the policy off no wait races on the
        # signal, and stop() keeps master's sequence unchanged.  The signal
        # is set through call_soon_threadsafe, which creates nothing that
        # has to run later: on an already-closed loop (a repeated stop) it
        # raises before scheduling instead of leaving a coroutine that
        # never runs.
        signal = self._stop_signal
        if self._iwp_active and signal is not None and self._loop is not None:
            try:
                self._loop.call_soon_threadsafe(signal.set)
            except RuntimeError:
                pass  # the loop is already closed: nothing waits on the signal
        if self._loop is not None and self._loop.is_running() and ws is not None:
            fut = asyncio.run_coroutine_threadsafe(ws.close(), self._loop)
            try:
                fut.result(timeout=2)
            except Exception:
                logging.getLogger(__name__).debug("Best-effort operation failed", exc_info=True)
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=5)
        if self._thread is not None and self._thread.is_alive() and self._loop is not None:
            # Last-resort fallback for a wedged event loop. The normal path
            # closes the WebSocket above, letting _connect_loop exit cleanly.
            self._loop.call_soon_threadsafe(self._loop.stop)
            self._thread.join(timeout=2)
        if self._iwp_trigger is not None:
            # The loop is gone.  Detach the trigger so a pause call still
            # running in its worker thread drops its outcome instead of
            # calling back into the closed loop.
            self._iwp_trigger.close()
        if self._iwp_calls is not None:
            # The client session ends here: drop the call bookkeeping (the
            # parking cache itself follows the environment lifecycle).
            self._iwp_calls.clear()

    @contextlib.contextmanager
    def checkpoint_inflight(self):
        """Mark a checkpoint operation while allowing tunnel recovery to continue.

        Checkpointing may briefly interrupt the environment-side tunnel while
        runtime listeners are preserved or re-armed. This scope only
        downgrades expected reconnect noise; the reconnect loop and resumable
        in-flight request handling remain unchanged.
        """
        with self._checkpoint_scope_lock:
            self._checkpoint_scope_depth += 1
        try:
            yield
        finally:
            with self._checkpoint_scope_lock:
                self._checkpoint_scope_depth = max(0, self._checkpoint_scope_depth - 1)

    def _checkpoint_is_inflight(self) -> bool:
        with self._checkpoint_scope_lock:
            return self._checkpoint_scope_depth > 0

    def _log_reconnect(self, level: int, message: str, *args: Any) -> None:
        if self._checkpoint_is_inflight():
            if logger.isEnabledFor(logging.DEBUG):
                formatted_message = message % args if args else message
                logger.debug("checkpoint in-flight; %s", formatted_message)
            return
        logger.log(level, message, *args)

    def _run_loop(self, tunnel_ws_url: str) -> None:
        self._loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self._loop)
        try:
            self._loop.run_until_complete(self._connect_loop(tunnel_ws_url))
        except RuntimeError:
            logging.getLogger(__name__).debug("Best-effort operation failed", exc_info=True)
        finally:
            pending = [task for task in asyncio.all_tasks(self._loop) if not task.done()]
            for task in pending:
                task.cancel()
            if pending:
                self._loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
            if self._http_client is not None:
                close = getattr(self._http_client, "aclose", None)
                if close is not None:
                    self._loop.run_until_complete(close())
                else:
                    self._loop.run_until_complete(self._http_client.__aexit__(None, None, None))
                self._http_client = None
            self._loop.run_until_complete(self._loop.shutdown_asyncgens())
            self._loop.close()

    def _active_http_ids(self) -> list[str]:
        """Return retained in-flight/streaming HTTP request IDs for resume reconciliation."""
        resume_state = self._resume_state
        if resume_state is None:
            return []
        active_ids = (
            set(resume_state["inflight"])
            | set(resume_state["stream_requests"])
            | set(resume_state["response_credits"])
        )
        return sorted(rid for rid in active_ids if isinstance(rid, str) and rid)

    async def _close_shared_http_client(self) -> None:
        if self._http_client is None:
            return
        client, self._http_client = self._http_client, None
        close = getattr(client, "aclose", None)
        if close is not None:
            await close()
        else:
            await client.__aexit__(None, None, None)

    def _note_wait(self, reason: str) -> None:
        if self._on_wait_entered is not None:
            self._on_wait_entered(reason)

    @staticmethod
    async def _settle(waiters: "list[asyncio.Future]") -> None:
        """Cancel and drain event waiters so none outlives the wait that made it."""
        for waiter in waiters:
            if not waiter.done():
                waiter.cancel()
        await asyncio.gather(*waiters, return_exceptions=True)

    async def _wait_wakeup(
        self, timeout: float, *, watch_dial: bool, reason: str
    ) -> bool:
        """One timed wait of the reconnect loop that shutdown can interrupt.

        Waits up to ``timeout`` seconds, ending early when the stop signal is
        set — the caller checks ``_stopping`` on return — or, with
        ``watch_dial``, when the collector's dial signal is set.  Returns
        whether the dial signal is set.  Whatever ends the wait, the event
        waiters it created are cancelled and drained before returning.
        """
        self._note_wait(reason)
        dial_now = self._dial_now if watch_dial else None
        stop_signal = self._stop_signal
        waiters = [
            asyncio.ensure_future(event.wait())
            for event in (dial_now, stop_signal)
            if event is not None
        ]
        if not waiters:
            await asyncio.sleep(timeout)
            return False
        try:
            await asyncio.wait(waiters, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
        finally:
            await self._settle(waiters)
        return dial_now is not None and dial_now.is_set()

    def _caller_wait_limit(self) -> Optional[float]:
        """How long the caller waits for a response, in seconds.

        The tunnel's HTTP timeout is the wait execd enforces for the
        harness (the confirmed value when the platform reports one), so it
        is exactly the time after which an undelivered response can reach
        nobody.  ``None`` if the client's timeout does not state one.
        """
        read = getattr(self._http_timeout, "read", None)
        return float(read) if isinstance(read, (int, float)) else None

    def _arm_expiry(self, deadline: Optional[float]) -> None:
        """Aim the expiry timer at the next moment the call registry has
        something to release (called on the tunnel loop).

        One timer serves the whole client.  A later deadline does not
        re-arm it: the timer already set is early enough, and when it fires
        the sweep simply finds nothing expired and the registry reports the
        later deadline again.  This keeps per-chunk delivery progress from
        creating a timer each.
        """
        timer = self._expiry_timer
        if deadline is None:
            if timer is not None:
                timer.cancel()
            self._expiry_timer = None
            self._expiry_deadline = None
            return
        if timer is not None and self._expiry_deadline is not None and deadline >= self._expiry_deadline:
            return
        if timer is not None:
            timer.cancel()
        self._expiry_deadline = deadline
        self._expiry_timer = self._loop.call_later(
            max(0.0, deadline - self._loop.time()), self._expire_parked
        )

    def _expire_parked(self) -> None:
        """Timer callback: run the watchdog, so expired parked bytes are
        released on time even when no further traffic arrives — including
        during a network outage.  The registry itself keeps calls that still
        need the tunnel from expiring while it is down.
        """
        self._expiry_timer = None
        self._expiry_deadline = None
        if self._iwp_calls is None:
            return
        # Sweep first, stop afterwards: the registry has released these
        # calls by then, so a delivery stopped here is never resumed.  The
        # registry itself keeps an answer while the tunnel is being brought
        # back for it (our own pause still being released) and contributes
        # no deadline for it, so this timer cannot spin.
        for call_id in self._iwp_calls.sweep():
            self._abandon_delivery(call_id, _UNREACHABLE_TOO_LONG)

    def _abandon_delivery(self, call_id: str, reason: str) -> None:
        """Stop waiting to deliver one call's answer (tunnel loop only).

        The registry released the call because its answer stayed
        undeliverable for a whole HTTP timeout (see ``reason``).  The
        request's task may still be waiting for the tunnel and hold the
        collected answer — stopping it releases that memory now rather than
        when the tunnel returns.  The call also leaves the in-flight table.

        Never called while our own pause is still being released (see
        :meth:`_expire_parked`): the release runs inside that very task.
        """
        resume_state = self._resume_state
        if resume_state is None:
            return
        # The single-frame replay cache holds a second copy of the answer.
        # A dropped answer can never be replayed, so that copy must not
        # outlive the drop: an idle client must not keep model output it
        # reported dropped.  A delivered call's entry is left for replay.
        resume_state["completed"].pop(call_id, None)
        task = resume_state["inflight"].pop(call_id, None)
        if task is None:
            return
        resume_state["http_tasks"].discard(task)
        task.cancel()
        logger.warning(
            "TunnelClient inference response dropped: %s id=%s", reason, call_id
        )

    async def _connect_loop(self, tunnel_ws_url: str) -> None:
        failures = 0
        self._expiry_timer = None
        self._expiry_deadline = None
        self._dial_now = asyncio.Event()
        # Event-loop mirror of the threading ``_stopping`` flag: the
        # suppression wait below races on it so stop() wakes the loop
        # immediately instead of riding the join timeout (review: 0.78ms
        # pre-rewrite, 5.002s after).
        self._stop_signal = asyncio.Event()
        # Loading CA certificates is expensive; reuse both contexts across reconnects.
        ssl_context = _ssl_context_for_tunnel(tunnel_ws_url)
        http_ssl_context = httpx.create_ssl_context(
            verify=True,
            trust_env=False,
        )
        self._resume_state = {
            "send_lock": asyncio.Lock(),
            "ws_ready": asyncio.Event(),
            "resume_enabled": True,
            "inflight": {},
            "completed": {},
            "stream_requests": {},
            "response_credits": {},
            "terminated_streams": {},
            "tasks": set(),
            "http_tasks": set(),
        }
        self._http_client = httpx.AsyncClient(
            limits=httpx.Limits(max_keepalive_connections=self._max_inflight, max_connections=self._max_inflight),
            timeout=self._http_timeout,
            verify=http_ssl_context,
            trust_env=False,
            cookies=_NoCookieJar(),
        )
        if self._iwp_active:
            # Wire the trigger once its loop exists: the
            # pause worker thread hops results back onto this loop.
            self._iwp_registry = ParkingRegistry()
            self._iwp_inflight = EnvInflightState()
            self._iwp_metrics = IwpMetrics()
            rescue_window = (
                self._iwp_policy.rescue_window_seconds
                if self._iwp_policy is not None
                else 300.0
            )
            self._iwp_calls = CallRegistry(
                self._iwp_registry,
                metrics=self._iwp_metrics,
                rescue_window_seconds=rescue_window,
                arm_expiry=self._arm_expiry,
                caller_wait_limit=self._caller_wait_limit(),
                tunnel_expected=lambda: self._iwp_trigger is not None
                and self._iwp_trigger.in_self_pause,
            )
            self._iwp_trigger = InferenceWaitTrigger(
                env_id=self._environment_id or "tunnel",
                inflight=self._iwp_inflight,
                parking=self._iwp_registry,
                pause_callable=self._iwp_pause,
                loop=asyncio.get_running_loop(),
                policy=self._iwp_policy,
                metrics=self._iwp_metrics,
            )
            self._iwp_inflight.set_event_handler(self._iwp_trigger.on_inflight_event)
        policy_redial = False
        while not self._stopping.is_set():
            if policy_redial and self._policy_depth:
                # Coalesce consecutive updates without letting a slow policy
                # RPC hold the tunnel offline. Ordinary retries never wait here.
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(self._wait_for_policy_idle(), _POLICY_WAIT_LIMIT)
                if self._stopping.is_set():
                    break
            policy_redial = False
            # ── self-pause gate (read-only) ─────────────────────────────────
            # self_pause is an OWNERSHIP marker: "this tunnel drop was caused
            # by our own pause, and the collection that prompted it has not
            # reached its terminal state yet".  Single writer: the collection
            # logic clears it and redials; this loop only READS it to decide
            # whether dialing now would be premature (a dial on a Paused
            # environment is routed through EnsureRunning — i.e. it wakes the
            # environment the collector is still feeding from).
            #
            # Master's retry cadence (exponential backoff 1→30 s) IS the
            # pacing for the state probe below: one blocking, wake-free
            # query per backoff tick (GET /api/instances — no EnsureRunning
            # anywhere on that chain).  When an external actor resumes the
            # environment, the next tick sees running and dials.
            self_pause_hold = (
                self._iwp_active
                and self._iwp_trigger is not None
                and self._iwp_trigger.in_self_pause
            )
            if self_pause_hold and self._iwp_status is not None:
                # Race the probe against the collector's release:
                # a wedged control plane must not hold the loop past
                # the collection terminal (the release clears the flag,
                # making the probe result moot — the dial proceeds).
                self._note_wait("probe")
                probe = asyncio.ensure_future(
                    asyncio.get_running_loop().run_in_executor(
                        None, self._iwp_status
                    )
                )
                dial_now = self._dial_now
                stop_signal = self._stop_signal
                signal_waiters = [
                    asyncio.ensure_future(event.wait())
                    for event in (dial_now, stop_signal)
                    if event is not None
                ]
                try:
                    await asyncio.wait({probe, *signal_waiters},
                                       return_when=asyncio.FIRST_COMPLETED)
                finally:
                    # Whichever of the three ends the race, the two event
                    # waiters leave with it: none is left pending.
                    await self._settle(signal_waiters)
                if stop_signal is not None and stop_signal.is_set():
                    # Shutdown while waiting: exit via the shared close path.
                    probe.cancel()
                    await self._close_shared_http_client()
                    return
                if dial_now is not None and dial_now.is_set():
                    # The collector released the self-pause, which makes the
                    # probe result moot: dial now.
                    probe.cancel()
                    dial_now.clear()
                    failures = 0
                    continue
                state = ""
                if probe.done() and not probe.cancelled():
                    try:
                        state = str(probe.result()).lower()
                    except Exception:
                        state = ""  # a failed probe reads as "unknown"
                else:
                    probe.cancel()
                if self._stopping.is_set():
                    await self._close_shared_http_client()
                    return
                if state != "running":
                    # Still paused (or unknown): this dial would wake the
                    # environment the collector still depends on.  Skip this
                    # dial AND honor the inherited backoff — the skip is a
                    # failed attempt for pacing purposes (a bare continue
                    # here once turned the gate into a zero-delay spin).
                    failures += 1
                    backoff = min(_RECONNECT_DELAY * min(failures, 30), 30)
                    # Interruptible: the collector finishing releases the
                    # wait straight to the dial, and shutdown ends it at once.
                    if await self._wait_wakeup(backoff, watch_dial=True, reason="post-probe"):
                        dial_now.clear()
                        failures = 0
                    if self._stopping.is_set():
                        await self._close_shared_http_client()
                        return
                    continue
                # Running: an external resume (operator/platform) has landed.
                # The dial is safe and is the whole point.
            connected_at = None
            retired = False
            try:
                _extra_headers = {}
                if self._environment_id:
                    _extra_headers["X-Environment-ID"] = self._environment_id
                connect_url = tunnel_ws_url
                if self._token:
                    _extra_headers["Authorization"] = f"Bearer {self._token}"
                    _extra_headers["X-Auth"] = self._token
                    # Keep credentials out of gateway access logs by default.
                    # Operators that sit behind a gateway known to drop custom
                    # WebSocket headers can explicitly enable the query-token
                    # fallback.
                    token_query_fallback = os.environ.get("ADX_TUNNEL_TOKEN_QUERY_FALLBACK", "0").strip().lower()
                    if token_query_fallback in ("1", "true", "yes"):
                        sep = "&" if "?" in connect_url else "?"
                        connect_url = f"{connect_url}{sep}token={quote(self._token, safe='')}"
                async with contextlib.AsyncExitStack() as stack:
                    opening = asyncio.create_task(
                        self._open_websocket(stack, connect_url, ssl_context, _extra_headers)
                    )
                    self._opening = opening
                    try:
                        # Child cancellation retires just the stale handshake.
                        # Cancelling the outer loop still propagates through gather.
                        await asyncio.gather(opening, return_exceptions=True)
                        if self._opening is None:
                            policy_redial = True
                            continue
                        ws = opening.result()
                        if self._stopping.is_set():
                            ws.transport.abort()
                            continue
                        self._ws = ws
                    finally:
                        self._opening = None
                    await ws.send(
                        json.dumps(
                            hello_frame(
                                protocol_version=self._protocol_version,
                                max_stream_chunk=self._max_stream_chunk,
                                max_inflight=self._max_inflight,
                                stream_window_frames=self._stream_window_frames,
                                max_body_size=self._max_body_size,
                                max_ws_message_size=self._max_ws_message_size,
                                resumable=True,
                                session_id=self._session_id,
                                active_http_ids=self._active_http_ids(),
                                call_registry=self._iwp_active,
                            )
                        )
                    )
                    self._resume_state["ws_ready"].set()
                    # A local send failure raises here before start() observes
                    # `_connected`. Peer-side hello rejection is observable only
                    # when the receive loop closes because V2 has no hello ACK.
                    self._connected.set()
                    connected_at = time.monotonic()
                    if self._iwp_calls is not None:
                        # The tunnel is back.  What execd still waits for is
                        # announced only now, and nothing could be delivered
                        # while it was down: calls that survived the outage
                        # start a fresh window, so the watchdog resumes with
                        # the tunnel instead of expiring a call the
                        # announcement is about to resume.
                        self._iwp_calls.tunnel_up()
                    logger.info("TunnelClient connected: %s", tunnel_ws_url)
                    try:
                        await self._proxy_loop(ws, http_ssl_context)
                    finally:
                        retired = self._policy_reconnect_ws is ws
                        self._policy_reconnect_ws = None
                        self._resume_state["ws_ready"].clear()
                        for response_state in list(self._resume_state["response_credits"].values()):
                            _reset_response_flow(response_state)
                        self._ws = None
                        self._connected.clear()
                        # Session edge: all in-flight state is
                        # scoped to this WS session; waiting responsibility for
                        # anything still upstream transfers to the parking
                        # registry (fingerprint).  Harness retries re-register.
                        if self._iwp_active and self._iwp_inflight is not None:
                            self._iwp_inflight.reset_session()
                            if (
                                self._negotiated_protocol_version >= 3
                                and self._iwp_calls is not None
                            ):
                                # v3 continuation: calls survive the drop —
                                # restore their age clocks so a jitter
                                # reconnect cannot erase the trigger's age
                                # condition for a live collection (solidified
                                # records need no tracker entry: their
                                # accounting calls are idempotent no-ops).
                                # Ids and times only: this frame lives as
                                # long as the client, and a record kept
                                # here would pin its collected response.
                                collecting = [
                                    (record.call_id, record.registered_at)
                                    for record in self._iwp_calls.iter_collecting()
                                ]
                                for call_id, registered_at in collecting:
                                    self._iwp_inflight.restore_inference(call_id, registered_at)
                                # Nothing can be delivered until the tunnel is
                                # back: calls still waiting on it stop expiring.
                                self._iwp_calls.tunnel_down()
                            self._request_meta.clear()
                            if self._iwp_metrics is not None:
                                if self._iwp_trigger is not None and self._iwp_trigger.in_self_pause:
                                    self._iwp_metrics.incr("session_reset_quiesce")
                                else:
                                    self._iwp_metrics.incr("session_reset_jitter")
                    if self._stopping.is_set():
                        await self._close_shared_http_client()
                        return
                    # Normalize a clean iterator end into the same retry path as
                    # connection errors so accounting and backoff cannot diverge.
                    raise ConnectionError("tunnel peer ended the connection")
            # asyncio.TimeoutError is a separate class on Python 3.10.
            # pylint: disable-next=overlapping-except
            except (ws_exc.ConnectionClosed, OSError, asyncio.TimeoutError) as e:
                self._connected.clear()
                if self._stopping.is_set():
                    await self._close_shared_http_client()
                    return
                if connected_at is not None and time.monotonic() - connected_at >= self._ping_interval:
                    failures = 0
                # Skip one delay without charging the policy change as a failed dial.
                if retired and not isinstance(e, asyncio.TimeoutError):
                    policy_redial = True
                    continue
                failures += 1
                if failures == 1 or failures % 10 == 0:
                    self._log_reconnect(logging.WARNING, "TunnelClient disconnected (attempt %d): %s", failures, e)
                backoff = min(_RECONNECT_DELAY * min(failures, 30), 30)
                dial_now = self._dial_now
                if dial_now is not None and dial_now.is_set():
                    # A collector-driven redial: not a failure — the
                    # collector already waited out an entire inference.  The
                    # backoff still runs in full; only shutdown may cut it.
                    dial_now.clear()
                    failures = 0
                    await self._wait_wakeup(backoff, watch_dial=False, reason="redial")
                elif self._iwp_active and dial_now is not None:
                    # Interruptible backoff, but ONLY on the feature path
                    # (plain master timing stays byte-identical: the backoff
                    # still flows through asyncio.sleep).  With the tunnel
                    # down, stop() has no WebSocket to close, so this wait
                    # must itself hear the stop signal.
                    if await self._wait_wakeup(backoff, watch_dial=True, reason="backoff"):
                        dial_now.clear()
                        failures = 0
                else:
                    await asyncio.sleep(backoff)
                if self._stopping.is_set():
                    await self._close_shared_http_client()
                    return
            except ws_exc.InvalidStatus as e:
                self._connected.clear()
                failures += 1
                status_code = e.response.status_code
                if status_code == 404:
                    # Hide the short route-publication window, but surface a
                    # persistent missing route without logging every second.
                    warn = failures == _ROUTE_404_WARNING_THRESHOLD or (
                        failures > _ROUTE_404_WARNING_THRESHOLD and failures % _ROUTE_404_WARNING_INTERVAL == 0
                    )
                    self._log_reconnect(
                        logging.WARNING if warn else logging.DEBUG,
                        "TunnelClient route unavailable (HTTP 404, attempt %d); retrying",
                        failures,
                    )
                else:
                    self._log_reconnect(
                        logging.WARNING,
                        "TunnelClient WebSocket handshake rejected (HTTP %d, attempt %d): %s",
                        status_code,
                        failures,
                        e,
                    )
                if self._stopping.is_set():
                    await self._close_shared_http_client()
                    return
                # Same pause as master's in both cases; on the feature path
                # shutdown may end it early.
                if self._iwp_active:
                    await self._wait_wakeup(_RECONNECT_DELAY, watch_dial=False, reason="handshake")
                else:
                    await asyncio.sleep(_RECONNECT_DELAY)
                if self._stopping.is_set():
                    await self._close_shared_http_client()
                    return
            except Exception as e:
                failures += 1
                self._log_reconnect(logging.ERROR, "TunnelClient unexpected error: %s", e)
                if self._stopping.is_set():
                    await self._close_shared_http_client()
                    return
                if self._iwp_active:
                    await self._wait_wakeup(_RECONNECT_DELAY, watch_dial=False, reason="error")
                else:
                    await asyncio.sleep(_RECONNECT_DELAY)

        # Shutdown can also finish the loop during a policy wait or dial.
        await self._close_shared_http_client()

    @contextlib.asynccontextmanager
    async def _borrow_http_client(self, http_ssl_context=None):
        if self._http_client is not None:
            yield self._http_client
            return
        verify = http_ssl_context if http_ssl_context is not None else True
        async with httpx.AsyncClient(
            limits=httpx.Limits(max_keepalive_connections=self._max_inflight, max_connections=self._max_inflight),
            timeout=self._http_timeout,
            verify=verify,
            trust_env=False,
            cookies=_NoCookieJar(),
        ) as client:
            yield client

    async def _proxy_loop(self, ws, http_ssl_context=None) -> None:
        """Relay execd tunnel frames to/from the upstream HTTP service.

        EXECD's tunnel server (Port A) keeps metadata and small bodies in JSON
        text frames. After V2 hello negotiation, large HTTP bodies and binary
        WebSocket messages use bounded raw binary envelopes. ``ping`` frames
        are answered with ``pong`` (heartbeat), and HTTP forwarding is capped
        by the negotiated in-flight limit.
        """
        import base64

        resume_state = self._resume_state
        if resume_state is None:
            resume_state = {
                "send_lock": asyncio.Lock(),
                "ws_ready": asyncio.Event(),
                "resume_enabled": True,
                "inflight": {},
                "completed": {},
                "stream_requests": {},
                "response_credits": {},
                "terminated_streams": {},
                "tasks": set(),
                "http_tasks": set(),
            }
            resume_state["ws_ready"].set()
            self._resume_state = resume_state
        send_lock = resume_state["send_lock"]
        inflight: dict = resume_state["inflight"]
        completed: dict = resume_state["completed"]
        ws_channels: dict[str, asyncio.Queue] = {}
        ws_tasks: dict[str, asyncio.Task] = {}
        stream_requests: dict[str, dict[str, Any]] = resume_state["stream_requests"]
        response_credits: dict[str, dict[str, Any]] = resume_state["response_credits"]
        terminated_streams: dict[str, float] = resume_state["terminated_streams"]
        # ── inference-wait wiring ──────────────────────────────────────────
        # Off until the hello confirms protocol version 3 (receive_frames
        # below).  The feature is made together with execd — a paused call is
        # resumed by its call id and its response is released on a timer — so
        # with an older peer nothing engages for the whole session: no pause
        # and no collected copy, and requests are served as without a policy.
        iwp = False
        iwp_registry = None
        iwp_tracker = None
        iwp_trigger = None
        iwp_calls = None
        request_meta = self._request_meta  # session-scoped; cleared per WS drop
        iwp_metrics = self._iwp_metrics
        detector: InferenceRequestDetector = (
            self._iwp_detector
            if self._iwp_detector is not None
            else DefaultInferenceDetector()
        )
        iwp_resume_lock = asyncio.Lock()
        pong_received = asyncio.Event()
        pending_ping_id: str | None = None
        heartbeat_timed_out = asyncio.Event()
        negotiated_protocol_version = 1
        # v3 transparent continuation engages per session once both sides
        # negotiate protocol >= 3.  It carries the whole inference-wait
        # feature: with an older peer the feature stays off (see the wiring
        # note above), and neither records nor the collect path are taken.
        continuation = False
        negotiated_stream_chunk = self._max_stream_chunk
        negotiated_max_inflight = self._max_inflight
        negotiated_stream_window = self._stream_window_frames
        negotiated_max_body_size = self._max_body_size
        negotiated_max_ws_message_size = self._max_ws_message_size

        async def send_frame(obj: dict) -> None:
            # websockets does not allow concurrent send() from multiple tasks;
            # serialize since http_req frames are handled on their own tasks.
            raw = json.dumps(obj)
            if len(raw.encode("utf-8")) > _CONTROL_WS_MESSAGE_BYTES:
                raise ProtocolError("tunnel control frame exceeds 8 MiB limit")
            while not self._stopping.is_set():
                await resume_state["ws_ready"].wait()
                current_ws = self._ws or ws
                try:
                    async with send_lock:
                        if self._ws is not None and current_ws is not self._ws:
                            continue
                        await current_ws.send(raw)
                    return
                except ws_exc.ConnectionClosed:
                    if self._ws is None or self._ws is current_ws:
                        resume_state["ws_ready"].clear()
            raise asyncio.CancelledError

        async def send_binary(envelope: BinaryEnvelope) -> None:
            encoded = envelope.encode(negotiated_stream_chunk)
            while not self._stopping.is_set():
                await resume_state["ws_ready"].wait()
                current_ws = self._ws or ws
                try:
                    async with send_lock:
                        if self._ws is not None and current_ws is not self._ws:
                            continue
                        await current_ws.send(encoded)
                    return
                except ws_exc.ConnectionClosed:
                    if self._ws is None or self._ws is current_ws:
                        resume_state["ws_ready"].clear()
            raise asyncio.CancelledError

        async def heartbeat_loop() -> None:
            nonlocal pending_ping_id
            while not self._stopping.is_set():
                await asyncio.sleep(self._ping_interval)
                if self._stopping.is_set():
                    return

                pending_ping_id = uuid.uuid4().hex
                timestamp = int(time.time() * 1000)
                pong_received.clear()

                async def ping_and_wait(ping_id, ping_timestamp):
                    await send_frame({"type": "ping", "id": ping_id, "timestamp": ping_timestamp})
                    await pong_received.wait()

                try:
                    await asyncio.wait_for(ping_and_wait(pending_ping_id, timestamp), timeout=self._ping_timeout)
                except asyncio.TimeoutError:
                    heartbeat_timed_out.set()
                    self._connected.clear()
                    self._log_reconnect(
                        logging.WARNING,
                        "TunnelClient application heartbeat timed out after %.1fs",
                        self._ping_timeout,
                    )
                    await ws.close()
                    return

        def cleanup_completed() -> None:
            def cached_frame_bytes(frame: dict) -> int:
                headers = _header_pairs(frame.get("headers"))
                return len(frame.get("body", "")) + sum(len(name) + len(value) for name, value in headers)

            now = time.monotonic()
            expired = [rid for rid, (_, ts) in completed.items() if now - ts > _COMPLETED_FRAME_TTL]
            for rid in expired:
                completed.pop(rid, None)
            cached_bytes = sum(cached_frame_bytes(frame) for frame, _ in completed.values())
            while len(completed) > _COMPLETED_FRAME_LIMIT or cached_bytes > _COMPLETED_FRAME_BYTES_LIMIT:
                oldest = min(completed.items(), key=lambda item: item[1][1])[0]
                evicted, _ = completed.pop(oldest)
                cached_bytes -= cached_frame_bytes(evicted)

        def remember_terminated(rid: str) -> None:
            now = time.monotonic()
            expired = [
                request_id
                for request_id, timestamp in terminated_streams.items()
                if now - timestamp > _COMPLETED_FRAME_TTL
            ]
            for request_id in expired:
                terminated_streams.pop(request_id, None)
            while len(terminated_streams) >= _COMPLETED_FRAME_LIMIT:
                oldest = min(terminated_streams, key=terminated_streams.get)
                terminated_streams.pop(oldest, None)
            terminated_streams[rid] = now

        def is_terminated(rid: str) -> bool:
            timestamp = terminated_streams.get(rid)
            if timestamp is None:
                return False
            if time.monotonic() - timestamp > _COMPLETED_FRAME_TTL:
                terminated_streams.pop(rid, None)
                return False
            return True

        def response_metadata(resp: httpx.Response, legacy_headers: bool = False):
            response_headers = [(name.decode("ascii"), value.decode("latin-1")) for name, value in resp.headers.raw]
            content_length = None
            for name, value in response_headers:
                if name.lower() == "content-length":
                    try:
                        content_length = int(value)
                    except ValueError:
                        logging.getLogger(__name__).debug("Best-effort operation failed", exc_info=True)
                    break
            return (dict(response_headers) if legacy_headers else response_headers), content_length

        async def acquire_response_credit(rid: str, state: dict, connection=None):
            # All state changes run on this event loop. No await separates the
            # readiness check and credit consumption, so a paused producer cannot
            # take a replay worker's credits after waking from an older connection.
            while not self._stopping.is_set():
                state["changed"].clear()
                if response_credits.get(rid) is not state:
                    raise asyncio.CancelledError()
                current = state["connection"]
                if connection is not None and current is not connection:
                    return None
                can_send = current is not None and resume_state["ws_ready"].is_set()
                is_ready = connection is not None or state["ready"].is_set()
                if can_send and is_ready:
                    try:
                        state["credits"].get_nowait()
                        return current
                    except asyncio.QueueEmpty:
                        pass
                await state["changed"].wait()
            raise asyncio.CancelledError()

        async def send_response_message(state: dict, connection, message) -> bool:
            # Response data is recorded before sending. A failed send is replayed
            # by the next connection; never retry it while holding a stream lock.
            try:
                async with send_lock:
                    if state["connection"] is not connection or not resume_state["ws_ready"].is_set():
                        return False
                    await connection.send(message)
                return True
            except ws_exc.ConnectionClosed:
                if state["connection"] is connection:
                    _reset_response_flow(state)
                if self._ws is None or self._ws is connection:
                    resume_state["ws_ready"].clear()
                return False

        async def resume_response(rid: str, state: dict, connection) -> None:
            try:
                async with state["send_lock"]:
                    for offset, payload in list(state["unacked"]):
                        if await acquire_response_credit(rid, state, connection) is None:
                            return
                        message = BinaryEnvelope(
                            request_id=rid, kind=BinaryKind.HTTP_RESPONSE_DATA, payload=payload, offset=offset,
                        ).encode(negotiated_stream_chunk)
                        if not await send_response_message(state, connection, message):
                            return
                    if state["ended"]:
                        message = json.dumps({"type": "http_resp_end", "id": rid})
                        if not await send_response_message(state, connection, message):
                            return
                    if state["connection"] is connection:
                        state["ready"].set()
                        state["changed"].set()
            finally:
                if state["resume_task"] is asyncio.current_task():
                    state["resume_task"] = None

        async def finish_response(rid: str, state: dict) -> None:
            # Mark the stream ended and flush the end frame on the current
            # connection.  A dead connection leaves the frame to the replay
            # worker (resume_response re-sends it after the unacked body).
            async with state["send_lock"]:
                state["ended"] = True
                connection = state["connection"]
                if connection is not None and state["ready"].is_set():
                    await send_response_message(
                        state, connection, json.dumps({"type": "http_resp_end", "id": rid})
                    )

        async def emit_response_chunk(
            rid: str,
            state: dict,
            payload: bytes,
        ) -> None:
            """Flow-controlled emission of one delivery chunk.

            Offset accounting is serialized by the state's send lock so
            concurrent emitters (delivery, replay) cannot interleave
            offsets.  The chunk's own splitting and the unacked
            bookkeeping match the single-writer path exactly.  Each chunk
            is sent on the connection its credit was acquired for; a
            mid-stream reconnect re-acquires instead of writing to the
            dead socket, and a dropped stream (Cancel) propagates.
            """
            for offset in range(0, len(payload), negotiated_stream_chunk):
                chunk = payload[offset:offset + negotiated_stream_chunk]
                while True:
                    connection = await acquire_response_credit(rid, state)
                    async with state["send_lock"]:
                        if state["connection"] is not connection or not state["ready"].is_set():
                            continue
                        chunk_offset = state["next_offset"]
                        state["next_offset"] += len(chunk)
                        state["emitted"] += len(chunk)
                        if state["emitted"] > negotiated_max_body_size:
                            raise ProtocolError("response body exceeds tunnel limit")
                        state["unacked"].append((chunk_offset, chunk))
                        message = BinaryEnvelope(
                            request_id=rid,
                            kind=BinaryKind.HTTP_RESPONSE_DATA,
                            payload=chunk,
                            offset=chunk_offset,
                        ).encode(negotiated_stream_chunk)
                        await send_response_message(state, connection, message)
                        break

        async def start_passthrough(
            rid: str,
            resp: httpx.Response,
            legacy_headers: bool = False,
            record: Optional[CallRecord] = None,
            defer_begin: bool = False,
        ) -> dict:
            """Begin the V2 chunked delivery path and mark delivery started.

            For a streaming call this is the *early begin*: called the moment
            upstream response headers arrive so the harness's first read
            completes and its budget resets — long before any body byte
            exists.
            """
            response_headers, content_length = response_metadata(resp, legacy_headers)
            credit_queue: asyncio.Queue = asyncio.Queue(maxsize=negotiated_stream_window)
            response_ready = asyncio.Event()
            response_ready.set()
            begin_frame = {
                "type": "http_resp_begin",
                "id": rid,
                "status": resp.status_code,
                "headers": response_headers,
                "content_length": content_length,
            }
            state = {
                "credits": credit_queue,
                "unacked": [],
                "next_offset": 0,
                "emitted": 0,
                "ready": response_ready,
                "changed": asyncio.Event(),
                "connection": self._ws or ws,
                "resume_task": None,
                "send_lock": asyncio.Lock(),
                "ended": False,
                "begin_frame": begin_frame,
            }
            response_credits[rid] = state
            if record is not None:
                record.response_state = state
                record.delivery_started = True
            if defer_begin:
                # The begin rides the delivery leg (R2-1): upstream
                # collection must not wait on the tunnel — a self-paused
                # environment suppresses the reconnect this send would
                # wait for, while the collection terminal state is what
                # drives that resume in the first place.  The caller's
                # deliverer sends the begin as its first step.
                return state
            await send_frame(begin_frame)
            if record is not None and iwp_calls is not None:
                # The begin went out: the delivery's watchdog anchor moves
                # to the actual delivery start.
                iwp_calls.touch_delivery(record)
            if iwp and (record is not None or request_meta.get(rid, {}).get("inference")):
                iwp_tracker.mark_delivered(rid)
            return state

        async def collect_and_deliver(
            rid: str,
            resp: httpx.Response,
            body_expected: bool,
            legacy_headers: bool,
            record: CallRecord,
        ) -> None:
            """Collect-then-deliver path for one inference call.

            The parking buffer keeps the exact upstream byte sequence
            (byte-faithful cache for the rescue layer and verification).
            Delivery is live (early begin, chunks as they arrive), so a
            freeze slices the stream and the post-resume flush continues
            it by offset.

            Structure (smoke-test lesson): the collection loop NEVER awaits
            delivery — a dedicated deliverer task reads the cache buffer as
            it grows and absorbs all flow-control blocking.  Otherwise the
            emission gate (dead tunnel during a freeze) stalls the
            collection, the solidify never lands and the delivery-driven
            resume deadlocks.  After the oversize flip the collect side may
            block again: the flip itself drives the resume, so the tunnel
            is coming back.
            """
            state = await start_passthrough(rid, resp, legacy_headers, record, defer_begin=True)
            buf = record.entry.open_buffer()
            progress = asyncio.Event()
            done = False
            flipped = False
            # Post-flip spill: bounded, because the flip drove the resume so
            # the deliverer is guaranteed to drain eventually.
            spill: asyncio.Queue = asyncio.Queue(maxsize=64)

            async def deliverer() -> None:
                # The begin rides the delivery leg (R2-1): collection must
                # never wait on the tunnel, so the deferred begin is sent
                # here — it may block on the reconnect while the
                # environment is self-paused, and that is exactly where
                # flow-control blocking belongs.
                await send_frame(state["begin_frame"])
                if record is not None and iwp_calls is not None:
                    # The begin finally went out (possibly after a long
                    # freeze): re-anchor so the remaining body plus the
                    # completion round-trip get a full watchdog window.
                    iwp_calls.touch_delivery(record)
                if iwp and (record is not None or request_meta.get(rid, {}).get("inference")):
                    iwp_tracker.mark_delivered(rid)
                read_pos = 0
                while True:
                    progress.clear()
                    if read_pos < len(buf):
                        chunk = bytes(buf[read_pos:read_pos + _DELIVER_SLICE_BYTES])
                        read_pos += len(chunk)
                        await emit_response_chunk(rid, state, chunk)
                    elif flipped and not spill.empty():
                        chunk = await spill.get()
                        spill.task_done()
                        await emit_response_chunk(rid, state, chunk)
                    elif done:
                        break
                    else:
                        await progress.wait()
                content_length = state["begin_frame"]["content_length"]
                if (
                    body_expected
                    and content_length is not None
                    and state["emitted"] != content_length
                ):
                    raise ProtocolError("response content length mismatch")
                await finish_response(rid, state)

            delivery_task = asyncio.create_task(deliverer())
            try:
                async for raw_chunk in resp.aiter_raw():
                    if not record.entry.over_size:
                        if len(buf) + len(raw_chunk) > iwp_registry.single_response_limit:
                            # Stop caching, keep delivering live.  The
                            # call loses its byte cache but not its stream;
                            # drive the resume now so the post-flip
                            # backpressure cannot deadlock.
                            iwp_registry.mark_over_size(record.entry)
                            iwp_metrics.incr("rescue_d12_rejected")
                            # Nothing can resume from a cache that will never
                            # complete: drop the entry.
                            iwp_registry.consume(record.fingerprint)
                            flipped = True
                            # The boundary chunk itself must reach the spill
                            # (R2-3): it cannot enter the cache (it crossed
                            # the ceiling) and no later branch sees it —
                            # dropping it silently truncated unknown-length
                            # responses and failed the length check on
                            # declared ones.
                            await spill.put(raw_chunk)
                            progress.set()
                            if iwp_trigger is not None and iwp_trigger.in_self_pause:
                                await release_self_pause()
                        else:
                            buf.extend(raw_chunk)
                            progress.set()
                    elif flipped:
                        await spill.put(raw_chunk)
                        progress.set()
                done = True
                progress.set()
                if not record.entry.over_size:
                    # Cache ledger complete: the exact upstream byte
                    # sequence, available to the rescue layer and the
                    # byte-fidelity assertion.
                    begin_headers = state["begin_frame"]["headers"]
                    if isinstance(begin_headers, dict):
                        begin_headers = list(begin_headers.items())
                    iwp_registry.solidify(
                        record.fingerprint,
                        resp.status_code,
                        tuple(begin_headers),
                        bytes(buf),
                    )
                    iwp_calls.mark_solidified(record)
                else:
                    # Collection terminal without a cache: the record
                    # still needs a sweep anchor and a settled lifecycle.
                    iwp_calls.mark_solidified(record)
                # The inference WAIT is over at collection end — retire the
                # age clock BEFORE driving the resume, else the exit-
                # self-pause evaluation sees the restored entry still
                # age-eligible and immediately re-pauses the environment
                # the delivery-driven resume just brought back (smoke test).
                iwp_tracker.complete_inference(rid)
                if iwp_trigger is not None and iwp_trigger.in_self_pause:
                    # Terminal state reached: drive the resume so the
                    # deliverer's queued chunks and end frame flush.
                    await release_self_pause()
                await delivery_task
            finally:
                if not delivery_task.done():
                    delivery_task.cancel()
                    await asyncio.gather(delivery_task, return_exceptions=True)
                if not state["ended"] and response_credits.get(rid) is state:
                    # A producer that died mid-stream releases its response
                    # state so a later window frame cannot resurrect a dead
                    # stream (unblock stream recovery).
                    response_credits.pop(rid, None)
                    _close_response_flow(state)
                request_meta.pop(rid, None)
                # v3 completion is registry-keyed and survives session
                # edges; the tracker call is idempotent either way.
                iwp_tracker.complete_inference(rid)

        async def send_streaming_response(
            rid: str,
            resp: httpx.Response,
            body_expected: bool,
            legacy_headers: bool = False,
            meta: Optional[dict] = None,
        ) -> None:
            content_length = response_metadata(resp, legacy_headers)[1]
            if body_expected and content_length is not None and content_length > negotiated_max_body_size:
                raise ProtocolError("response body exceeds tunnel limit")
            # An inference call is collected first and delivered from the
            # collected copy (collect_and_deliver), so that it survives the
            # pause its own wait causes.  Everything else streams straight
            # through, chunk by chunk as the upstream produces it.
            record = meta.get("record") if (iwp and meta is not None) else None
            if record is not None:
                await collect_and_deliver(
                    rid, resp, body_expected, legacy_headers, record
                )
                return
            passthrough: Optional[dict] = None
            try:
                passthrough = await start_passthrough(rid, resp, legacy_headers)
                async for raw_chunk in resp.aiter_raw():
                    await emit_response_chunk(rid, passthrough, raw_chunk)
                if (
                    body_expected
                    and content_length is not None
                    and passthrough["emitted"] != content_length
                ):
                    raise ProtocolError("response content length mismatch")
                await finish_response(rid, passthrough)
                # The session-scoped marker is read AFTER the response went
                # out: a send blocked on the reconnect is the session-state
                # synchronization point (a WS death meanwhile resets the
                # session and clears the marker).
                if iwp and request_meta.pop(rid, None) is not None:
                    iwp_tracker.non_inflight_decrement()
            finally:
                if (
                    passthrough is not None
                    and not passthrough["ended"]
                    and response_credits.get(rid) is passthrough
                ):
                    # A producer that died mid-stream releases its response
                    # state so a later window frame cannot resurrect a dead
                    # stream (unblock stream recovery).
                    response_credits.pop(rid, None)
                    _close_response_flow(passthrough)

        async def build_http_resp_frame(client, frame: dict, meta: Optional[dict] = None) -> dict | None:
            rid = frame.get("id", "")
            method = frame.get("method", "GET")
            path = frame.get("path", "/")
            try:
                req_headers = _headers_for_rebuilt_request(frame.get("headers") or [])
                body_b64 = frame.get("body") or ""
                body = base64.b64decode(body_b64) if body_b64 else b""
                base_url = self._upstream
                if "://" not in base_url:
                    base_url = f"http://{base_url}"
                async with client.stream(
                    method,
                    urljoin(f"{base_url.rstrip('/')}/", path.lstrip("/")),
                    headers=req_headers or None,
                    content=body,
                ) as resp:
                    legacy_headers = isinstance(frame.get("headers"), dict)
                    response_headers, content_length = response_metadata(resp, legacy_headers)
                    response_body_limit = (
                        negotiated_max_body_size
                        if negotiated_protocol_version >= MIN_STREAM_PROTOCOL_VERSION
                        else min(negotiated_max_body_size, MAX_V1_BODY_BYTES)
                    )
                    if content_length is not None and content_length > response_body_limit:
                        raise ProtocolError("response body requires tunnel protocol V2")
                    if negotiated_protocol_version >= MIN_STREAM_PROTOCOL_VERSION and (
                        content_length is None or content_length > self._fast_path_body_bytes
                    ):
                        body_expected = method.upper() != "HEAD" and not (
                            100 <= resp.status_code < 200 or resp.status_code in (204, 304)
                        )
                        await send_streaming_response(rid, resp, body_expected, legacy_headers, meta)
                        return None
                    raw_body = b"".join([chunk async for chunk in resp.aiter_raw()])
                    if len(raw_body) > response_body_limit:
                        raise ProtocolError("response body exceeds tunnel limit")
                # Inference: solidify BEFORE delivery so a pause between now
                # and the send still leaves a replayable entry; the
                # meta rides with the task (request-scoped) so it survives a
                # WS-generation drop and the harness retry replays the entry.
                parked_entry = _inference_entry(meta) if iwp else None
                if parked_entry is not None:
                    iwp_registry.solidify(meta["fp"], resp.status_code, response_headers, raw_body)
                    record = meta.get("record")
                    if record is not None:
                        iwp_calls.mark_solidified(record)
                return {
                    "type": "http_resp",
                    "id": rid,
                    "status": resp.status_code,
                    "headers": response_headers,
                    "body": base64.b64encode(raw_body).decode("ascii"),
                }
            except Exception as e:  # upstream unreachable / fetch error
                if isinstance(e, httpx.TimeoutException):
                    logger.warning("tunnel HTTP timeout frame_id=%s direction=upstream error=%s", rid, type(e).__name__)
                else:
                    logger.debug("tunnel http_req upstream error: %s", e)
                message = f"{type(e).__name__}: {e}" if isinstance(e, httpx.TimeoutException) else str(e)
                # Inference: upstream errors are terminal states too —
                # park the error so a matching retry replays it instead of
                # re-billing the upstream call.
                error_entry = _inference_entry(meta) if iwp else None
                if error_entry is not None:
                    record = meta.get("record")
                    if record is None or record.solidified_at is None:
                        # A collect path that already solidified its cache
                        # must not be overwritten by the error terminal.
                        iwp_registry.solidify(meta["fp"], 0, (), str(e).encode("utf-8"))
                        if record is not None:
                            # The record left the collecting state even on the
                            # error terminal (its sweep anchor is the window).
                            iwp_calls.mark_solidified(record)
                return {"type": "error", "id": rid, "message": message}

        async def stream_http_response(
            client: httpx.AsyncClient,
            frame: dict,
            request_state: dict[str, Any],
        ) -> None:
            rid = frame["id"]
            method = frame.get("method", "GET")
            path = frame.get("path", "/")
            request_queue: asyncio.Queue = request_state["queue"]

            async def request_content():
                while True:
                    # A full queue cannot hold an extra EOF sentinel. The
                    # retained end flag lets this consumer finish after draining
                    # the payload, even if the receive task has been replaced.
                    if request_state["ended"] and request_queue.empty():
                        return
                    chunk = await request_queue.get()
                    if chunk is None:
                        return
                    request_state["consumed"] += len(chunk)
                    request_state["pending_credit"] += 1
                    yield chunk
                    try:
                        await send_frame(
                            {
                                "type": "window",
                                "id": rid,
                                "credits": 1,
                                "ack_offset": request_state["consumed"],
                            }
                        )
                    finally:
                        request_state["pending_credit"] -= 1

            try:
                req_headers = _headers_for_rebuilt_request(frame.get("headers") or [])
                content_length = request_state["content_length"]
                if content_length is not None:
                    req_headers.append(("Content-Length", str(content_length)))
                base_url = self._upstream
                if "://" not in base_url:
                    base_url = f"http://{base_url}"
                async with client.stream(
                    method,
                    urljoin(f"{base_url.rstrip('/')}/", path.lstrip("/")),
                    headers=req_headers or None,
                    content=request_content(),
                ) as resp:
                    body_expected = method.upper() != "HEAD" and not (
                        100 <= resp.status_code < 200 or resp.status_code in (204, 304)
                    )
                    await send_streaming_response(rid, resp, body_expected, isinstance(frame.get("headers"), dict))
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if isinstance(exc, httpx.TimeoutException):
                    logger.warning(
                        "tunnel HTTP timeout frame_id=%s direction=upstream error=%s", rid, type(exc).__name__,
                    )
                else:
                    logger.debug("tunnel streaming request error: %s", exc)
                try:
                    message = f"{type(exc).__name__}: {exc}" if isinstance(exc, httpx.TimeoutException) else str(exc)
                    await send_frame({"type": "error", "id": rid, "message": message})
                except ws_exc.ConnectionClosed:
                    logging.getLogger(__name__).debug("Best-effort operation failed", exc_info=True)
            finally:
                if stream_requests.get(rid) is request_state:
                    stream_requests.pop(rid, None)
                remember_terminated(rid)
                if iwp and request_meta.pop(rid, None) is not None:
                    iwp_tracker.non_inflight_decrement()

        async def await_and_send(client, request: dict, meta: Optional[dict] = None) -> None:
            """Build the response for one request and send it.

            One task covers both, so the request stays in flight until its
            response has gone out, and a cancelled request releases its
            slot as soon as this task ends.
            """
            rid = request.get("id", "")
            try:
                frame = await build_http_resp_frame(client, request, meta)
                if frame is not None and rid:
                    # Recorded before the send: a request frame re-sent while its
                    # response is still going out is answered from here.
                    completed[rid] = (frame, time.monotonic())
                    cleanup_completed()
                record = meta.get("record") if (iwp and meta is not None) else None
                if iwp and meta is not None and meta.get("inference"):
                    # Retire the inference age BEFORE driving the resume (R2-2):
                    # the resume tail re-evaluates synchronously (exit_self_pause),
                    # and this call's wait is factually over — a ledger entry
                    # still registered there would immediately re-pause the
                    # environment the resume just brought back (the streaming
                    # collect path already retires the age first).  Unconditional
                    # and idempotent: completion is registry-keyed, and when the
                    # session already reset the ledger was cleared anyway (the
                    # call below is then a no-op).
                    iwp_tracker.complete_inference(rid)
                if frame is not None:
                    if iwp and meta is not None and meta.get("inference"):
                        iwp_tracker.mark_delivered(rid)
                        if iwp_trigger is not None and iwp_trigger.in_self_pause:
                            # Upstream reached a terminal state while our own pause
                            # holds the tunnel: drive the resume BEFORE the send —
                            # send_frame blocks on the reconnect that the
                            # suppression gate is holding back.
                            await release_self_pause()
                    await send_frame(frame)
                    if record is not None:
                        # Only now did the single-frame response actually leave:
                        # until the send completes it is still waiting for the
                        # tunnel, so it must not read as fully sent.
                        record.delivery_started = True
            finally:
                # Release the non-inference marker even when this task is
                # cancelled mid-flight (a caller-gone error cancels it): a
                # leaked counter would hold the trigger's purity gate
                # (non_inference_count != 0) for the rest of the session.
                # The marker is read AFTER the send (and here, after any
                # cancellation) — send_frame blocking on the reconnect is the
                # session-state synchronization point (a WS death during the
                # send resets the session and clears the marker, so the pop
                # then reads None and nothing is decremented twice).
                if iwp and meta is not None and not meta.get("inference"):
                    if request_meta.pop(rid, None) is not None:
                        iwp_tracker.non_inflight_decrement()

        # ── inference-wait helpers ────────────────────────────────────────────

        async def release_self_pause() -> None:
            """Release the self-pause ownership once collection is terminal.

            Single writer of the self-pause flag: the collection path.  On
            the terminal state it waits for our own pause() call to finish
            (the platform rejects concurrent transitions while Pausing),
            clears the marker, and redials immediately through the public
            reconnect() — the dial itself carries the wake: the router's
            EnsureRunning resolves wake + confirm + connect in one atomic
            pass, so no separate resume RPC is needed.  A failed dial falls
            into the inherited master backoff loop and self-heals.
            """
            if iwp_trigger is None:
                return
            async with iwp_resume_lock:
                if not iwp_trigger.in_self_pause:
                    return
                while (
                    iwp_trigger.pause_in_flight
                    and not self._stopping.is_set()
                ):
                    await asyncio.sleep(0.5)
                if self._stopping.is_set():
                    return
                iwp_trigger.exit_self_pause()
                if iwp_calls is not None:
                    # The keep window for an undeliverable answer is
                    # suspended while the tunnel is being brought back for
                    # it; now that the pause is over, re-evaluate — an
                    # answer already past its window is released (and its
                    # replay refused) right away.
                    iwp_calls.refresh_expiry()
                # No re-evaluation here: the inference whose collection just
                # completed must not re-pause the environment it is about to
                # be delivered on (review P1).  New work re-arms evaluation
                # through its own registration events.
                dial_now = self._dial_now
                if dial_now is not None:
                    dial_now.set()

        async def send_solidified(rid: str, resp, record: Optional[CallRecord] = None) -> bool:
            """Send one solidified response for ``rid``; True when fully sent.

            Uses the single-frame fast path for small bodies and the V2
            flow-controlled streaming protocol otherwise; a status of 0
            replays the recorded upstream error verbatim (errors are
            delivered too).  With a v3 record the delivery links back to it
            (a streamed delivery settles on its completion window; the
            single-frame path settles on the solidify-anchored watchdog; a
            later announce can repair a lost begin through
            ``record.response_state``).
            """
            try:
                if resp.status == 0:
                    if record is not None:
                        record.delivery_started = True
                    await send_frame(
                        {
                            "type": "error",
                            "id": rid,
                            "message": resp.body.decode("utf-8", "replace"),
                        }
                    )
                    if record is not None and iwp_calls is not None:
                        iwp_calls.touch_delivery(record)
                    iwp_tracker.mark_delivered(rid)
                    return True
                if len(resp.body) <= self._fast_path_body_bytes:
                    if record is not None:
                        record.delivery_started = True
                    await send_frame(
                        {
                            "type": "http_resp",
                            "id": rid,
                            "status": resp.status,
                            "headers": list(resp.headers),
                            "body": base64.b64encode(resp.body).decode("ascii"),
                        }
                    )
                    if record is not None and iwp_calls is not None:
                        # No completion window exists on the single-frame
                        # path — the watchdog (re-anchored here at the
                        # actual send) is the release.
                        iwp_calls.touch_delivery(record)
                    iwp_tracker.mark_delivered(rid)
                    return True
                credit_queue: asyncio.Queue = asyncio.Queue(
                    maxsize=negotiated_stream_window
                )
                response_ready = asyncio.Event()
                response_ready.set()
                begin_frame = {
                    "type": "http_resp_begin",
                    "id": rid,
                    "status": resp.status,
                    "headers": list(resp.headers),
                    "content_length": len(resp.body),
                }
                response_state = {
                    "credits": credit_queue,
                    "unacked": [],
                    "next_offset": 0,
                    "emitted": 0,
                    "ready": response_ready,
                    "changed": asyncio.Event(),
                    "connection": self._ws or ws,
                    "resume_task": None,
                    "send_lock": asyncio.Lock(),
                    "ended": False,
                    "begin_frame": begin_frame,
                }
                response_credits[rid] = response_state
                if record is not None:
                    record.response_state = response_state
                    record.delivery_started = True
                try:
                    await send_frame(begin_frame)
                    if record is not None and iwp_calls is not None:
                        iwp_calls.touch_delivery(record)
                    iwp_tracker.mark_delivered(rid)
                    await emit_response_chunk(rid, response_state, bytes(resp.body))
                    await finish_response(rid, response_state)
                finally:
                    if not response_state["ended"] and response_credits.get(rid) is response_state:
                        response_credits.pop(rid, None)
                        _close_response_flow(response_state)
                return True
            except (ws_exc.ConnectionClosed, asyncio.CancelledError):
                # Delivery not fully successful: the entry stays parked so
                # the call's own continuation (reconnect or a
                # pending_calls announcement) can resume it.
                return False

        async def resume_delivery(call_id: str, record: CallRecord) -> None:
            """Announce-driven delivery for one call.

            ``pending_calls`` lists the calls that are still waiting on the
            execd side after a restore (no response metadata consumed yet).
            The delivery legs themselves already self-heal across reconnects
            (deferred sends flush once the tunnel is back, and the session
            rebind windows resume streamed bodies); this repair covers the
            cases where the *begin* was lost with the dead connection — a
            re-sent begin is idempotent on execd (a pending entry is
            re-established, an already-consumed one is ignored) — or where a
            solidified response never started flowing, which gets a fresh
            full delivery.
            """
            if record.response_state is not None:
                # The streaming begin may have been lost with the dead
                # connection: re-send it.  If the stream was already
                # established, execd ignores the duplicate begin and the
                # rebind windows keep driving the body.
                await send_frame(record.response_state["begin_frame"])
                if iwp_calls is not None:
                    # The delivery is flowing again after the reconnect:
                    # the tail gets a fresh watchdog window.
                    iwp_calls.touch_delivery(record)
                return
            if record.delivery_started:
                # A single-frame response is already en route; a loss is
                # caught by execd's re-armed deadline (504) → harness retry
                # → fingerprint replay.  Do not duplicate it here.
                return
            if record.entry.response is None:
                # Still collecting upstream: the collection task sends its
                # own begin the moment headers arrive (deferred sends
                # self-heal); nothing to do now.
                return
            ok = await send_solidified(call_id, record.entry.response, record)
            if not ok:
                iwp_metrics.incr("delivery_failed")

        def iwp_classify_request(rid: str, frame: dict) -> Dict[str, Any]:
            """One new request → classification + a per-call parking key.

            Every call is on its own: the parking entry is keyed by the call
            id (never by request content), so no two calls — not even
            byte-identical ones — share an entry, a buffer or a response.
            A harness-level retry therefore arrives as a new call and
            re-executes the upstream, as on master.  Under V3 the call also
            gets its own call record so every delivery leg settles by
            call_id.
            """
            method = frame.get("method", "GET")
            path = frame.get("path", "/")
            headers = frame.get("headers") or []
            body_b64 = frame.get("body") or ""
            body = base64.b64decode(body_b64) if body_b64 else b""
            fp = call_key(rid)
            info = TunnelRequestInfo.from_request(method, path, headers, body)
            if detector.is_inference_request(info):
                return {"inference": True, "fp": fp, "entry": None}
            return {"inference": False, "fp": fp, "entry": None}

        # Dropped calls already answered on this connection: execd asks for
        # one in more than one way after a reconnect (the announcement, the
        # re-sent request, the stream's window) and is answered once.
        answered_drops: set = set()

        async def refuse_replayed_call(rid: str) -> None:
            """Answer execd's replay of a dropped call with an error."""
            if rid in answered_drops:
                return
            answered_drops.add(rid)
            logger.warning(
                "TunnelClient inference call answered with an error: its response was "
                "dropped earlier and the inference must not run again id=%s",
                rid,
            )
            await send_frame(
                {"type": "error", "id": rid, "message": _DROPPED_RESPONSE_MESSAGE}
            )

        def handle_http_req(client, frame: dict):
            rid = frame.get("id", "")
            if rid and rid in response_credits:
                return asyncio.ensure_future(send_frame(response_credits[rid]["begin_frame"]))
            if iwp and iwp_calls is not None and iwp_calls.is_dropped(rid):
                # Execd replayed a call whose response the SDK dropped
                # (a restore re-armed its wait).  Left alone this would run
                # the inference a second time under the same call id.
                # (``is_dropped`` is a plain membership test: an empty id
                # is never a member, so no separate ``rid`` guard is needed.)
                return asyncio.ensure_future(refuse_replayed_call(rid))
            if rid and rid in completed:
                cached, _ = completed[rid]
                return asyncio.ensure_future(send_frame(cached))
            if rid and rid in inflight:
                return asyncio.ensure_future(asyncio.sleep(0))

            # ── inference classification before the upstream call ──────────
            meta = None
            if iwp and rid:
                meta = iwp_classify_request(rid, frame)
                if meta["inference"]:
                    # Fresh call: create the parking entry BEFORE the
                    # upstream call (creation timing) and register the age.
                    iwp_metrics.incr("hit_miss")
                    meta["entry"] = iwp_registry.create(meta["fp"], self._environment_id or "")
                    if continuation:
                        meta["record"] = iwp_calls.register(rid, meta["fp"], meta["entry"])
                    iwp_tracker.register_inference(rid)
                    request_meta[rid] = meta  # session marker (same-generation)
                else:
                    request_meta[rid] = meta
                    iwp_tracker.non_inflight_increment()
                if iwp_calls is not None:
                    iwp_calls.sweep()

            # One task covers building AND sending the response: the request
            # stays in flight until its response has gone out, and a
            # cancelled request releases its slot as soon as the task ends.
            task = asyncio.ensure_future(await_and_send(client, frame, meta))
            if rid:
                inflight[rid] = task

                def done_callback(t, request_id=rid):
                    if inflight.get(request_id) is t:
                        inflight.pop(request_id, None)

                task.add_done_callback(done_callback)
                if iwp and meta is not None and not meta.get("inference"):
                    # A caller-gone error frame processed in the same receive
                    # batch cancels this task before it ever runs.  Its finally
                    # (the non-inference decrement) then never executes, so the
                    # counter it incremented above would leak and hold the
                    # purity gate for the rest of the session.  Release the
                    # marker from the task's done hook instead: a done callback
                    # fires even for a task cancelled before its first step,
                    # and the marker pop is idempotent with the finally — only
                    # one of them ever sees it.
                    def release_marker(t, request_id=rid):
                        if request_meta.pop(request_id, None) is not None:
                            iwp_tracker.non_inflight_decrement()

                    task.add_done_callback(release_marker)
            return task

        async def handle_http_req_begin(client, frame: dict):
            rid = frame.get("id")
            if not isinstance(rid, str):
                raise ProtocolError("streaming request id must be a UUID string")
            try:
                uuid.UUID(rid)
            except ValueError as exc:
                raise ProtocolError("streaming request id must be a UUID string") from exc
            # An upload stays registered while its response waits for credits.
            # Replay the response headers if the peer missed them before disconnect.
            if rid in response_credits:
                await send_frame(response_credits[rid]["begin_frame"])
                return None
            if rid in stream_requests:
                request_state = stream_requests[rid]
                await send_frame(
                    {
                        "type": "window",
                        "id": rid,
                        "credits": max(
                            0,
                            negotiated_stream_window - request_state["queue"].qsize() - request_state["pending_credit"],
                        ),
                        "ack_offset": request_state["consumed"],
                    }
                )
                return request_state["task"]
            content_length = frame.get("content_length")
            if content_length is not None:
                if not isinstance(content_length, int) or content_length < 0:
                    raise ProtocolError("invalid streaming request content_length")
                if content_length > negotiated_max_body_size:
                    await send_frame(
                        {
                            "type": "error",
                            "id": rid,
                            "message": "request body exceeds tunnel limit",
                        }
                    )
                    return None
            if len(http_tasks) >= negotiated_max_inflight:
                logger.warning(
                    "tunnel max_inflight limit reached id=%s inflight=%d/%d",
                    rid,
                    len(http_tasks),
                    negotiated_max_inflight,
                )
                await send_frame(
                    {
                        "type": "error",
                        "id": rid,
                        "message": "tunnel max_inflight limit reached",
                    }
                )
                return None
            request_state: dict[str, Any] = {
                "queue": asyncio.Queue(maxsize=negotiated_stream_window),
                "received": 0,
                "consumed": 0,
                "pending_credit": 0,
                "content_length": content_length,
                "ended": False,
            }
            stream_requests[rid] = request_state
            if iwp and rid not in request_meta:
                # V2 streaming request bodies never fully arrive at the frame
                # boundary (they stream through to the upstream), so they stay
                # unclassified: count as non-inference for their lifetime —
                # existence blocks triggering (fail-safe).
                request_meta[rid] = {"inference": False, "fp": None, "entry": None}
                iwp_tracker.non_inflight_increment()
            task = asyncio.create_task(stream_http_response(client, frame, request_state))
            request_state["task"] = task
            tasks.add(task)
            http_tasks.add(task)
            task.add_done_callback(tasks.discard)
            task.add_done_callback(http_tasks.discard)
            await send_frame(
                {
                    "type": "window",
                    "id": rid,
                    "credits": negotiated_stream_window,
                    "ack_offset": 0,
                }
            )
            return task

        def websocket_target(path: str) -> str:
            base_url = self._upstream
            if "://" not in base_url:
                base_url = f"http://{base_url}"
            target = urljoin(f"{base_url.rstrip('/')}/", path.lstrip("/"))
            parsed = urlsplit(target)
            if parsed.scheme == "http":
                scheme = "ws"
            elif parsed.scheme == "https":
                scheme = "wss"
            elif parsed.scheme in ("ws", "wss"):
                scheme = parsed.scheme
            else:
                raise ValueError(f"unsupported reverse WebSocket target scheme: {parsed.scheme}")
            return urlunsplit(parsed._replace(scheme=scheme))

        def websocket_options(frame: dict) -> dict[str, Any]:
            headers = frame.get("headers") or {}
            additional_headers: dict[str, str] = {}
            origin: str | None = None
            subprotocols: list[str] | None = None
            ignored = {
                "connection",
                "content-length",
                "host",
                "sec-websocket-extensions",
                "sec-websocket-key",
                "sec-websocket-version",
                "upgrade",
            }
            for key, value in headers.items():
                lower = key.lower()
                if lower == "origin":
                    origin = value
                elif lower == "sec-websocket-protocol":
                    subprotocols = [item.strip() for item in value.split(",") if item.strip()]
                elif lower not in ignored:
                    additional_headers[key] = value
            options: dict[str, Any] = {
                # Application WebSocket messages are reassembled before being
                # forwarded, so they have an independent bounded limit. HTTP
                # bodies remain streaming and use negotiated_max_body_size.
                "max_size": (
                    negotiated_max_ws_message_size
                    if negotiated_protocol_version >= MIN_STREAM_PROTOCOL_VERSION
                    else min(negotiated_max_body_size, MAX_V1_BODY_BYTES)
                ),
                "additional_headers": additional_headers or None,
            }
            if origin:
                options["origin"] = origin
            if subprotocols:
                options["subprotocols"] = subprotocols
            return options

        async def handle_ws_connect(frame: dict, queue: asyncio.Queue) -> None:
            rid = frame.get("id", "")
            try:
                async with ws_client.connect(
                    websocket_target(frame.get("path", "/")),
                    **websocket_options(frame),
                ) as upstream_ws:
                    await send_frame({"type": "ws_connected", "id": rid})

                    async def from_upstream() -> None:
                        async for upstream_message in upstream_ws:
                            if isinstance(upstream_message, str):
                                await send_frame(
                                    {
                                        "type": "ws_message",
                                        "id": rid,
                                        "data": upstream_message,
                                        "binary": False,
                                    }
                                )
                            elif negotiated_protocol_version >= MIN_STREAM_PROTOCOL_VERSION:
                                if len(upstream_message) > negotiated_max_ws_message_size:
                                    raise ProtocolError("WebSocket binary message exceeds tunnel limit")
                                chunks = _binary_chunks(upstream_message, negotiated_stream_chunk)
                                chunk_count = max(
                                    1,
                                    (len(upstream_message) + negotiated_stream_chunk - 1) // negotiated_stream_chunk,
                                )
                                for index, chunk in enumerate(chunks):
                                    await send_binary(
                                        BinaryEnvelope(
                                            request_id=rid,
                                            kind=BinaryKind.WS_BINARY_DATA,
                                            payload=chunk,
                                            end_of_body=index + 1 == chunk_count,
                                        )
                                    )
                            else:
                                await send_frame(
                                    {
                                        "type": "ws_message",
                                        "id": rid,
                                        "data": base64.b64encode(upstream_message).decode("ascii"),
                                        "binary": True,
                                    }
                                )

                    async def from_environment() -> None:
                        incoming_binary = bytearray()
                        while True:
                            channel_frame = await queue.get()
                            if isinstance(channel_frame, BinaryEnvelope):
                                if channel_frame.kind != BinaryKind.WS_BINARY_DATA:
                                    raise ProtocolError("unexpected binary kind for WebSocket channel")
                                if len(incoming_binary) + len(channel_frame.payload) > negotiated_max_ws_message_size:
                                    raise ProtocolError("WebSocket binary message exceeds tunnel limit")
                                incoming_binary.extend(channel_frame.payload)
                                if channel_frame.end_of_body:
                                    await upstream_ws.send(bytes(incoming_binary))
                                    incoming_binary.clear()
                                continue
                            frame_type = channel_frame.get("type")
                            if frame_type == "ws_message":
                                data = channel_frame.get("data", "")
                                if channel_frame.get("binary", False):
                                    data = base64.b64decode(data, validate=True)
                                    ws_body_limit = (
                                        negotiated_max_ws_message_size
                                        if negotiated_protocol_version >= MIN_STREAM_PROTOCOL_VERSION
                                        else min(
                                            negotiated_max_body_size,
                                            MAX_V1_BODY_BYTES,
                                        )
                                    )
                                    if len(data) > ws_body_limit:
                                        raise ProtocolError("WebSocket binary message exceeds tunnel limit")
                                await upstream_ws.send(data)
                            elif frame_type == "ws_close":
                                code = channel_frame.get("code", 1000)
                                reason = channel_frame.get("reason", "")
                                # 1005 represents an empty close frame; RFC 6455
                                # forbids transmitting it as a wire status code.
                                if code == 1005 and not reason:
                                    code = None
                                await upstream_ws.close(code=code, reason=reason)
                                return

                    upstream_task = asyncio.create_task(from_upstream())
                    environment_task = asyncio.create_task(from_environment())
                    relay_tasks = (upstream_task, environment_task)
                    try:
                        done, _ = await asyncio.wait(
                            relay_tasks,
                            return_when=asyncio.FIRST_COMPLETED,
                        )
                    finally:
                        for task in relay_tasks:
                            if not task.done():
                                task.cancel()
                        await asyncio.gather(*relay_tasks, return_exceptions=True)
                    for task in done:
                        task.result()

                    await send_frame(
                        {
                            "type": "ws_close",
                            "id": rid,
                            "code": upstream_ws.close_code or 1000,
                            "reason": upstream_ws.close_reason or "",
                        }
                    )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.debug("tunnel ws_connect upstream error: %s", exc)
                try:
                    await send_frame(
                        {
                            "type": "error",
                            "id": rid,
                            "message": str(exc),
                        }
                    )
                except ws_exc.ConnectionClosed:
                    logging.getLogger(__name__).debug("Best-effort operation failed", exc_info=True)
            finally:
                if ws_channels.get(rid) is queue:
                    ws_channels.pop(rid, None)
                if ws_tasks.get(rid) is asyncio.current_task():
                    ws_tasks.pop(rid, None)
                remember_terminated(rid)

        tasks: set = resume_state["tasks"]
        http_tasks: set = resume_state["http_tasks"]

        async def receive_frames(client):
            nonlocal negotiated_protocol_version, negotiated_stream_chunk, negotiated_max_inflight
            nonlocal negotiated_stream_window, negotiated_max_body_size, negotiated_max_ws_message_size
            nonlocal continuation
            nonlocal iwp, iwp_registry, iwp_tracker, iwp_trigger, iwp_calls
            async for message in ws:
                if self._stopping.is_set():
                    break
                if isinstance(message, bytes):
                    envelope = BinaryEnvelope.decode(
                        message,
                        max_payload=negotiated_stream_chunk,
                    )
                    if envelope.kind == BinaryKind.WS_BINARY_DATA:
                        channel = ws_channels.get(envelope.request_id)
                        if channel is None:
                            if is_terminated(envelope.request_id):
                                continue
                            raise ProtocolError(f"WebSocket data for unknown channel: {envelope.request_id}")
                        try:
                            channel.put_nowait(envelope)
                        except asyncio.QueueFull:
                            rid = envelope.request_id
                            task = ws_tasks.pop(rid, None)
                            if task is not None:
                                task.cancel()
                            ws_channels.pop(rid, None)
                            remember_terminated(rid)
                            await send_frame(
                                {
                                    "type": "error",
                                    "id": rid,
                                    "message": "WebSocket channel queue limit reached",
                                }
                            )
                        continue
                    if envelope.kind != BinaryKind.HTTP_REQUEST_DATA:
                        raise ProtocolError(f"unexpected binary frame kind: {envelope.kind.name}")
                    rid = envelope.request_id
                    request_state = stream_requests.get(rid)
                    if request_state is None:
                        if is_terminated(rid):
                            # The peer may still have an already-granted
                            # window after this stream failed. Absorb only
                            # bounded, recently terminated ids.
                            continue
                        raise ProtocolError(f"request data for unknown stream: {rid}")
                    chunk_offset = envelope.offset
                    if chunk_offset is None:
                        raise ProtocolError(f"resumable request chunk is missing offset: {rid}")
                    chunk_end = chunk_offset + len(envelope.payload)
                    if chunk_offset < request_state["received"]:
                        if chunk_end <= request_state["received"]:
                            await send_frame(
                                {
                                    "type": "window",
                                    "id": rid,
                                    "credits": 0,
                                    "ack_offset": request_state["received"],
                                }
                            )
                            continue
                        raise ProtocolError(f"overlapping request chunk for stream: {rid}")
                    if chunk_offset > request_state["received"]:
                        raise ProtocolError(f"request chunk gap for stream: {rid}")
                    if request_state["ended"]:
                        continue
                    total = chunk_end
                    if total > negotiated_max_body_size:
                        await send_frame(
                            {
                                "type": "error",
                                "id": rid,
                                "message": "request body exceeds tunnel limit",
                            }
                        )
                        http_tasks.discard(request_state["task"])
                        request_state["task"].cancel()
                        stream_requests.pop(rid, None)
                        remember_terminated(rid)
                        continue
                    try:
                        request_state["queue"].put_nowait(envelope.payload)
                    except asyncio.QueueFull:
                        logger.warning(
                            "request stream window overflow id=%s offset=%d received=%d queued=%d",
                            rid,
                            chunk_offset,
                            request_state["received"],
                            request_state["queue"].qsize(),
                        )
                        await send_frame(
                            {
                                "type": "error",
                                "id": rid,
                                "message": "request stream exceeded advertised window",
                            }
                        )
                        http_tasks.discard(request_state["task"])
                        request_state["task"].cancel()
                        stream_requests.pop(rid, None)
                        remember_terminated(rid)
                        continue
                    request_state["received"] = total
                    if envelope.end_of_body:
                        request_state["ended"] = True
                        with contextlib.suppress(asyncio.QueueFull):
                            request_state["queue"].put_nowait(None)
                    continue
                text = message
                try:
                    frame = json.loads(text)
                except (ValueError, TypeError):
                    continue
                ftype = frame.get("type")
                if ftype == "hello":
                    if negotiated_protocol_version >= MIN_STREAM_PROTOCOL_VERSION:
                        logger.warning("TunnelClient ignored duplicate hello")
                        continue
                    peer_version = frame.get("protocol_version")
                    peer_chunk = frame.get("max_stream_chunk")
                    peer_inflight = frame.get("max_inflight")
                    peer_window = frame.get("stream_window_frames")
                    peer_max_body = frame.get("max_body_size", self._max_body_size)
                    peer_max_ws_message = frame.get("max_ws_message_size", self._max_ws_message_size)
                    stream_negotiation_supported = (
                        self._protocol_version >= MIN_STREAM_PROTOCOL_VERSION
                        and isinstance(peer_version, int)
                        and peer_version >= MIN_STREAM_PROTOCOL_VERSION
                        and isinstance(peer_chunk, int)
                        and peer_chunk >= MIN_STREAM_CHUNK_BYTES
                        and isinstance(peer_inflight, int)
                        and peer_inflight > 0
                        and isinstance(peer_window, int)
                        and peer_window > 0
                        and isinstance(peer_max_body, int)
                        and peer_max_body > 0
                        and isinstance(peer_max_ws_message, int)
                        and peer_max_ws_message > 0
                        and frame.get("resume") is True
                    )
                    if stream_negotiation_supported:
                        negotiated_protocol_version = min(
                            self._protocol_version, peer_version
                        )
                        negotiated_stream_chunk = min(self._max_stream_chunk, peer_chunk)
                        negotiated_max_inflight = min(self._max_inflight, peer_inflight)
                        negotiated_stream_window = min(self._stream_window_frames, peer_window)
                        negotiated_stream_window = min(
                            negotiated_stream_window,
                            max(
                                1,
                                (_OUTBOUND_QUEUE_FRAMES - _OUTBOUND_CONTROL_RESERVE) // negotiated_max_inflight,
                            ),
                        )
                        negotiated_max_body_size = min(self._max_body_size, peer_max_body)
                        negotiated_max_ws_message_size = min(self._max_ws_message_size, peer_max_ws_message)
                        # V3 transparent continuation engages per session;
                        # the flag gates record creation, the collect path
                        # and the V3 frames below — and, with it, the whole
                        # inference-wait feature (see the wiring note above).
                        continuation = negotiated_protocol_version >= 3
                        self._negotiated_protocol_version = negotiated_protocol_version
                        if continuation:
                            logger.info("TunnelClient transparent continuation enabled")
                            if self._iwp_active and self._iwp_registry is not None:
                                iwp = True
                                iwp_registry = self._iwp_registry
                                iwp_tracker = self._iwp_inflight
                                iwp_trigger = self._iwp_trigger
                                iwp_calls = self._iwp_calls
                        elif self._iwp_active:
                            logger.warning(
                                "TunnelClient inference-wait pause is inactive: execd tunnel "
                                "protocol v%d negotiated, v3 is required",
                                negotiated_protocol_version,
                            )
                        logger.info(
                            "TunnelClient protocol v%d negotiated "
                            "chunk=%d inflight=%d window=%d body=%d ws_message=%d",
                            negotiated_protocol_version,
                            negotiated_stream_chunk,
                            negotiated_max_inflight,
                            negotiated_stream_window,
                            negotiated_max_body_size,
                            negotiated_max_ws_message_size,
                        )
                elif ftype == "http_req":
                    rid = frame.get("id", "")
                    cleanup_completed()
                    is_existing = rid in inflight or rid in completed or rid in response_credits
                    if not is_existing and len(http_tasks) >= negotiated_max_inflight:
                        logger.warning(
                            "tunnel max_inflight limit reached id=%s inflight=%d/%d",
                            rid,
                            len(http_tasks),
                            negotiated_max_inflight,
                        )
                        await send_frame(
                            {
                                "type": "error",
                                "id": rid,
                                "message": "tunnel max_inflight limit reached",
                            }
                        )
                        continue
                    t = handle_http_req(client, frame)
                    tasks.add(t)
                    t.add_done_callback(tasks.discard)
                    if not is_existing:
                        http_tasks.add(t)
                        t.add_done_callback(http_tasks.discard)
                elif ftype == "http_req_begin":
                    if negotiated_protocol_version < MIN_STREAM_PROTOCOL_VERSION:
                        raise ProtocolError("received streaming request before V2 negotiation")
                    await handle_http_req_begin(client, frame)
                elif ftype == "http_req_end":
                    rid = frame.get("id", "")
                    request_state = stream_requests.get(rid)
                    if request_state is None:
                        if is_terminated(rid):
                            continue
                        raise ProtocolError(f"request end for unknown stream: {rid}")
                    if request_state["ended"]:
                        continue
                    expected = request_state["content_length"]
                    if expected is not None and expected != request_state["received"]:
                        await send_frame(
                            {
                                "type": "error",
                                "id": rid,
                                "message": "request content length mismatch",
                            }
                        )
                        http_tasks.discard(request_state["task"])
                        request_state["task"].cancel()
                        stream_requests.pop(rid, None)
                        remember_terminated(rid)
                        continue
                    request_state["ended"] = True
                    with contextlib.suppress(asyncio.QueueFull):
                        request_state["queue"].put_nowait(None)
                elif ftype == "window":
                    rid = frame.get("id", "")
                    received_credits = frame.get("credits")
                    ack_offset = frame.get("ack_offset")
                    window_frame_invalid = (
                        not isinstance(received_credits, int)
                        or received_credits < 0
                        or (received_credits == 0 and not isinstance(ack_offset, int))
                        or (ack_offset is not None and (not isinstance(ack_offset, int) or ack_offset < 0))
                    )
                    if window_frame_invalid:
                        raise ProtocolError("window must carry credits or a valid ack_offset")
                    response_state = response_credits.get(rid)
                    if response_state is None:
                        if iwp_calls is not None and iwp_calls.is_dropped(rid):
                            # The stream of a dropped answer: execd still
                            # holds it for the caller, who would otherwise
                            # wait for the rest until its own timeout.
                            await refuse_replayed_call(rid)
                        continue
                    if isinstance(ack_offset, int):
                        response_state["unacked"] = [
                            (offset, payload)
                            for offset, payload in response_state["unacked"]
                            if offset + len(payload) > ack_offset
                        ]
                    if iwp_calls is not None:
                        # Window activity is delivery liveness (progress or a
                        # credit grant): restart the solidify-anchored
                        # watchdog so a live, slow delivery never expires
                        # mid-stream.  The reference is dropped at once: this
                        # frame lives as long as the session and would else
                        # pin the last record it touched, response included.
                        active = iwp_calls.lookup(rid)
                        if active is not None:
                            iwp_calls.touch_delivery(active)
                        del active
                    if frame.get("complete") is True:
                        response_credits.pop(rid, None)
                        _close_response_flow(response_state)
                        # The cache release signal: execd finished the
                        # stream (master protocol frame — the per-call
                        # receipt channel is retired).  Settle by the
                        # stream's own call id; unknown ids (non-inference
                        # streams) are a no-op.
                        if iwp_calls is not None:
                            iwp_calls.settle(rid, True)
                        continue
                    if response_state["connection"] is not ws:
                        _reset_response_flow(response_state)
                        response_state["connection"] = ws
                    credit_queue = response_state["credits"]
                    for _ in range(min(received_credits, negotiated_stream_window)):
                        try:
                            credit_queue.put_nowait(None)
                        except asyncio.QueueFull:
                            break
                    response_state["changed"].set()
                    if not response_state["ready"].is_set() and response_state["resume_task"] is None:
                        replay = asyncio.create_task(resume_response(rid, response_state, ws))
                        response_state["resume_task"] = replay
                        tasks.add(replay)
                        replay.add_done_callback(tasks.discard)
                elif ftype == "error":
                    rid = frame.get("id", "")
                    response_state = response_credits.pop(rid, None)
                    if response_state is not None:
                        _close_response_flow(response_state)
                        remember_terminated(rid)
                    completed.pop(rid, None)
                    # Execd reports this call's caller as gone: a caller that
                    # disconnected, or the begin of an answer that arrived
                    # after nobody was waiting for it any more.  A collected
                    # answer is released now, not by the window.
                    if iwp_calls is not None:
                        iwp_calls.caller_gone(rid)
                    request_state = stream_requests.pop(rid, None)
                    if request_state is not None:
                        task = request_state["task"]
                        http_tasks.discard(task)
                        task.cancel()
                        remember_terminated(rid)
                        continue
                    task = inflight.pop(rid, None)
                    if task is not None:
                        # A dead harness connection must not cancel a
                        # shared inference collection: for a streaming
                        # call this task IS the upstream collection, and
                        # the response it collects is what resumes the
                        # environment and serves the call afterwards (the
                        # upstream call's life belongs to the upstream).
                        # The dead call settles through the
                        # solidify-anchored watchdog (no signal ever comes
                        # for it); this error frame only retires its
                        # delivery state (popped above — which also ends
                        # the dead rid's deliverer via the flow reset).
                        # (The meta is read inline: it carries the call's
                        # record, and this frame lives as long as the
                        # session.)
                        if not (iwp and request_meta.get(rid, {}).get("inference")):
                            # Cancelled here, so it also leaves the set of
                            # tasks that survive a tunnel drop.  A collection
                            # that is kept must stay in it: the tunnel may
                            # still drop while it runs (the pause quiesce on
                            # a real cluster lands after this report).
                            http_tasks.discard(task)
                            task.cancel()
                        remember_terminated(rid)
                        continue
                    task = ws_tasks.pop(rid, None)
                    if task is not None:
                        task.cancel()
                        ws_channels.pop(rid, None)
                        remember_terminated(rid)
                elif ftype == "ws_connect":
                    rid = frame.get("id", "")
                    if not rid:
                        continue
                    if rid in ws_channels or is_terminated(rid):
                        await send_frame(
                            {
                                "type": "error",
                                "id": rid,
                                "message": "duplicate WebSocket channel id",
                            }
                        )
                        continue
                    if len(ws_channels) >= negotiated_max_inflight:
                        await send_frame(
                            {
                                "type": "error",
                                "id": rid,
                                "message": "tunnel WebSocket channel limit reached",
                            }
                        )
                        continue
                    ws_message_frames = (
                        negotiated_max_ws_message_size + negotiated_stream_chunk - 1
                    ) // negotiated_stream_chunk
                    channel_limit = (
                        ws_message_frames + 2
                        if negotiated_protocol_version >= MIN_STREAM_PROTOCOL_VERSION
                        else _WS_CHANNEL_QUEUE_LIMIT
                    )
                    channel: asyncio.Queue = asyncio.Queue(maxsize=channel_limit)
                    ws_channels[rid] = channel
                    t = asyncio.create_task(handle_ws_connect(frame, channel))
                    ws_tasks[rid] = t
                    tasks.add(t)
                    t.add_done_callback(tasks.discard)
                elif ftype in ("ws_message", "ws_close"):
                    rid = frame.get("id", "")
                    channel = ws_channels.get(rid)
                    if channel is not None:
                        try:
                            channel.put_nowait(frame)
                        except asyncio.QueueFull:
                            task = ws_tasks.pop(rid, None)
                            if task is not None:
                                task.cancel()
                            ws_channels.pop(rid, None)
                            remember_terminated(rid)
                            await send_frame(
                                {
                                    "type": "error",
                                    "id": rid,
                                    "message": "WebSocket channel queue limit reached",
                                }
                            )
                elif ftype == "ping":
                    await send_frame(
                        {
                            "type": "pong",
                            "id": frame.get("id", ""),
                            "timestamp": frame.get("timestamp", 0),
                        }
                    )
                elif ftype == "pong" and pending_ping_id is not None and frame.get("id") == pending_ping_id:
                    pong_received.set()
                elif ftype == "pending_calls":
                    # V3 announcement: execd lists the call ids
                    # still waiting after a restore; deliver per the
                    # announcement, never by guessing.
                    if not continuation or iwp_calls is None:
                        continue
                    waiting = [
                        call_id
                        for call_id in frame.get("ids") or []
                        if isinstance(call_id, str) and call_id
                    ]
                    iwp_calls.announced(waiting)  # bounds how long dropped ids are kept
                    for call_id in waiting:
                        record = iwp_calls.lookup(call_id)
                        if record is None:
                            if iwp_calls.is_dropped(call_id):
                                # Still waited for, but its answer was
                                # dropped: say so instead of running the
                                # inference again when the request is
                                # replayed.
                                await refuse_replayed_call(call_id)
                                continue
                            # SDK restart lost the registry:
                            # no delivery; execd's re-armed deadline 504s
                            # the call honestly.
                            iwp_metrics.incr("announce_miss")
                            continue
                        iwp_metrics.incr("announce_hit")
                        record.announced = True
                        if record.state == COLLECTING and record.response_state is None:
                            continue  # headers not arrived yet: self-heals
                        task = asyncio.create_task(resume_delivery(call_id, record))
                        tasks.add(task)
                        task.add_done_callback(tasks.discard)
                    # This frame lives as long as the session: keep no
                    # reference to the last announced record, or its
                    # collected response stays pinned with it.
                    record = None
                    iwp_calls.sweep()
                # call_ack frames no longer exist (the per-call receipt
                # channel was retired): unknown frame types fall through
                # and are ignored — a mixed-version peer that still sends
                # them is harmless.

        heartbeat_task = asyncio.create_task(heartbeat_loop())
        receiver_task = None
        try:
            async with self._borrow_http_client(http_ssl_context) as client:
                receiver_task = asyncio.create_task(receive_frames(client))
                done, _ = await asyncio.wait({receiver_task, heartbeat_task}, return_when=asyncio.FIRST_COMPLETED)
                if receiver_task in done:
                    await receiver_task
                else:
                    await heartbeat_task
        except ws_exc.ConnectionClosed:
            logging.getLogger(__name__).debug("Best-effort operation failed", exc_info=True)
        finally:
            self._connected.clear()
            resume_state["ws_ready"].clear()
            for response_state in list(response_credits.values()):
                _reset_response_flow(response_state)
            heartbeat_task.cancel()
            connection_tasks = [heartbeat_task]
            if receiver_task is not None:
                receiver_task.cancel()
                connection_tasks.append(receiver_task)
            await asyncio.gather(*connection_tasks, return_exceptions=True)
            preserve_http = not self._stopping.is_set()
            cancel_tasks = tasks.difference(http_tasks) if preserve_http else set(tasks)
            for task in list(cancel_tasks):
                task.cancel()
            if cancel_tasks:
                await asyncio.gather(*cancel_tasks, return_exceptions=True)
            ws_channels.clear()
            if not preserve_http:
                stream_requests.clear()
                response_credits.clear()
        if heartbeat_timed_out.is_set():
            raise asyncio.TimeoutError("TunnelClient application heartbeat timed out")
