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
from typing import Any, Callable, Dict, Optional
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
# protocol pair.  All of it is inert unless the caller enables it.
from .call_registry import COLLECTING, CallRecord, CallRegistry
from .inference_wait import DefaultInferenceDetector, InferenceRequestDetector, TunnelRequestInfo
from .inflight import EnvInflightState
from .iwp_metrics import IwpMetrics
from .parking import SOLIDIFIED, ParkingEntry, ParkingRegistry, fingerprint
from .inference_trigger import InferenceWaitPolicy, InferenceWaitTrigger

logger = logging.getLogger(__name__)

_RECONNECT_DELAY = 1.0
#: Status poll cadence during self-pause suppression (10–15s).
_IWP_POLL_INTERVAL = 12.0
#: Delivery-driven resume attempts before abandoning the self-pause
#: fail-open (a resume can hit Conflict while an
#: unknown-outcome pause is still settling, or the control plane flaps).
_IWP_RESUME_ATTEMPTS = 5
#: Slice size the deliverer reads from the cache buffer per step; the
#: emitter re-splits by the negotiated stream chunk anyway.
_DELIVER_SLICE_BYTES = 256 * 1024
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


def _wake_if_already_settled(entry: ParkingEntry, fut: "asyncio.Future") -> bool:
    """Deliver the terminal response to a late-registered coalesce waiter.

    Registration happens on the waiter task's first step, but the
    collection may have finished between the scheduling-time state check
    and that step — the solidify-time wake only resolves futures that
    were registered by then.  Self-wake with the terminal response
    (``None`` on the oversize flip, a retryable error for the waiter) so
    a late waiter never hangs on a wake that already happened.
    """
    if entry.response is not None or entry.over_size:
        if not fut.done():
            fut.set_result(entry.response)
        return True
    return False


def _probe_state(probe: "asyncio.Future") -> str:
    """Read a completed status-probe future as a lower-case state string.

    A failed probe reads as "" (the caller holds suppression and retries
    at the poll cadence).
    """
    try:
        return str(probe.result()).lower()
    except Exception:
        return ""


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
        self._thread = threading.Thread(
            target=self._run_loop,
            args=(tunnel_ws_url,),
            daemon=True,
            name="tunnel-client",
        )
        self._thread.start()
        return self._connected.wait(timeout=timeout)

    def reconnect(self) -> None:
        """Retire the active WS and let the existing loop reconnect it.

        Keep the session and resumable requests. Aborting the transport avoids
        waiting for a close handshake on a path invalidated by a policy change.
        """
        loop, ws = self._loop, self._ws
        if loop is None or ws is None:
            return
        if not loop.is_running() or self._stopping.is_set():
            return

        def retire() -> None:
            if self._stopping.is_set() or self._policy_reconnect_ws is ws:
                return
            # The peer or heartbeat may already have started closing this socket.
            active = self._ws is ws and self._connected.is_set()
            if active and ws.state is State.OPEN and not ws.transport.is_closing():
                self._policy_reconnect_ws = ws
            ws.transport.abort()

        try:
            loop.call_soon_threadsafe(retire)
        except RuntimeError:
            logger.debug("tunnel reconnect skipped during shutdown", exc_info=True)

    def stop(self) -> None:
        """Signal the tunnel client to stop and wait for the thread."""
        self._stopping.set()
        trigger = self._iwp_trigger
        if trigger is not None and self._loop is not None and self._loop.is_running():
            # Release any reconnect-suppression poll waiting on the resume
            # signal so shutdown does not block on the poll interval.
            self._loop.call_soon_threadsafe(trigger.close)
        if self._loop is not None and self._loop.is_running() and self._ws is not None:
            fut = asyncio.run_coroutine_threadsafe(self._ws.close(), self._loop)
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

    async def _close_shared_http_client(self) -> None:
        if self._http_client is None:
            return
        client, self._http_client = self._http_client, None
        close = getattr(client, "aclose", None)
        if close is not None:
            await close()
        else:
            await client.__aexit__(None, None, None)

    async def _connect_loop(self, tunnel_ws_url: str) -> None:
        failures = 0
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
        while not self._stopping.is_set():
            # ── reconnect suppression ─────────────────────────────────────
            # While the trigger considers itself paused, dialing this paused
            # env would wake it (every dial of a paused env triggers
            # EnsureRunning on the platform).  Poll the control-plane state
            # instead; either the delivery-driven resume or an external
            # resume observed here clears the self-pause and lets us dial.
            if self._iwp_active and self._iwp_trigger is not None and self._iwp_trigger.in_self_pause:
                # Invariants of the suppression poll (review hard-won):
                #   * probe STARTS are paced by _IWP_POLL_INTERVAL, measured
                #     from the previous start — response latency must never
                #     amplify the control-plane request rate (a fast Paused
                #     answer once turned 3 s into 132 probes);
                #   * at most ONE probe is outstanding per environment, and
                #     it is never cancelled by a tick: a result slower than
                #     the interval is still adopted while the same
                #     self-pause is active (a 13 s Running answer once died
                #     at every 12 s tick and the SDK suppressed forever);
                #   * a completed SDK resume (or shutdown) wakes the loop
                #     immediately — the wait below is interruptible at
                #     every point, including the interval remainder.
                probe_task: Optional["asyncio.Future"] = None
                last_probe_started: Optional[float] = None
                # The resume signal is per-PAUSE-cycle state: clear any set
                # left over from the previous cycle BEFORE entering this
                # one — a stale set would complete every wait instantly and
                # spin the loop (review: 48,355 zero-timeout iterations in
                # the second pause cycle).
                resume_signal = self._iwp_trigger.resume_signal
                if resume_signal is not None:
                    resume_signal.clear()
                while (
                    not self._stopping.is_set()
                    and self._iwp_trigger.in_self_pause
                ):
                    now = time.monotonic()
                    # (Re)arm a single-flight probe when the interval allows.
                    # None = no probe yet (the first start is always due).
                    interval_elapsed = last_probe_started is None or (
                        now - last_probe_started >= _IWP_POLL_INTERVAL
                    )
                    if (
                        probe_task is None
                        and self._iwp_status is not None
                        and interval_elapsed
                    ):
                        probe_task = asyncio.ensure_future(
                            asyncio.get_running_loop().run_in_executor(
                                None, self._iwp_status
                            )
                        )
                        last_probe_started = now
                    if resume_signal is not None:
                        # Register interest BEFORE re-checking the
                        # self-pause: a resume landing between the loop
                        # condition and this registration still wakes the
                        # wait below (no lost wakeup), and an already-set
                        # signal wins instantly.
                        signal_task = asyncio.ensure_future(
                            resume_signal.wait()
                        )
                        wait_set = {signal_task}
                        if probe_task is not None:
                            # A probe slower than the interval keeps the
                            # loop parked ON the probe — the wait never
                            # degenerates to zero-timeout spins while the
                            # single-flight result is still pending
                            # (review: 31,251 zero-timeout waits for one
                            # 13 s probe).
                            wait_set.add(probe_task)
                        try:
                            # FIRST_COMPLETED (asyncio.wait's default
                            # return_when is version-sensitive): the signal
                            # completing must return control immediately
                            # even while a probe is open.
                            await asyncio.wait(
                                wait_set,
                                timeout=_IWP_POLL_INTERVAL,
                                return_when=asyncio.FIRST_COMPLETED,
                            )
                        finally:
                            signal_task.cancel()
                        if not self._iwp_trigger.in_self_pause:
                            # The resume signal fired: the self-pause is
                            # over — any probe result still in flight is
                            # stale for the NEW state and the loop exits.
                            if probe_task is not None and not probe_task.done():
                                probe_task.cancel()
                            break
                        if probe_task is not None and probe_task.done():
                            state = _probe_state(probe_task)
                            probe_task = None  # completed: allow the next arm
                            if state == "running":
                                # External resume: adopt it and reconnect.
                                # No re-evaluation: the still-collecting
                                # inference that prompted this resume must
                                # not immediately re-pause the freshly
                                # restored environment (review P1).
                                self._iwp_trigger.exit_self_pause(evaluate=False)
                                break
                    else:
                        wait_set = set()
                        if probe_task is not None:
                            wait_set.add(probe_task)
                        if wait_set:
                            await asyncio.wait(
                                wait_set, timeout=_IWP_POLL_INTERVAL
                            )
                        else:
                            await asyncio.sleep(_IWP_POLL_INTERVAL)
                        if not self._iwp_trigger.in_self_pause:
                            break
                        if probe_task is not None and probe_task.done():
                            state = _probe_state(probe_task)
                            probe_task = None
                            if state == "running":
                                self._iwp_trigger.exit_self_pause(evaluate=False)
                                break
                if probe_task is not None and not probe_task.done():
                    probe_task.cancel()
                if self._stopping.is_set():
                    await self._close_shared_http_client()
                    return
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
                async with ws_client.connect(
                    connect_url,
                    max_size=_CONTROL_WS_MESSAGE_BYTES,
                    # Use JSON application frames for the tunnel heartbeat.
                    # Some gateways don't count WebSocket control frames as
                    # activity and close otherwise healthy idle tunnels.
                    ping_interval=None,
                    ping_timeout=None,
                    close_timeout=5,
                    ssl=ssl_context,
                    additional_headers=_extra_headers,
                ) as ws:
                    self._ws = ws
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
                                for record in list(self._iwp_calls.iter_collecting()):
                                    self._iwp_inflight.restore_inference(
                                        record.call_id, record.registered_at
                                    )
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
                    continue
                failures += 1
                if failures == 1 or failures % 10 == 0:
                    self._log_reconnect(logging.WARNING, "TunnelClient disconnected (attempt %d): %s", failures, e)
                await asyncio.sleep(min(_RECONNECT_DELAY * min(failures, 30), 30))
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
                await asyncio.sleep(_RECONNECT_DELAY)
            except Exception as e:
                failures += 1
                self._log_reconnect(logging.ERROR, "TunnelClient unexpected error: %s", e)
                if self._stopping.is_set():
                    await self._close_shared_http_client()
                    return
                await asyncio.sleep(_RECONNECT_DELAY)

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
        # ── inference-wait wiring (inert when disabled) ──────────────────────
        iwp = self._iwp_active and self._iwp_registry is not None
        iwp_registry = self._iwp_registry if iwp else None
        iwp_tracker = self._iwp_inflight if iwp else None
        iwp_trigger = self._iwp_trigger if iwp else None
        iwp_calls = self._iwp_calls if iwp else None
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
        # negotiate protocol >= 3 (an old execd pair keeps the
        # v1 store-and-forward semantics; records are only created — and the
        # v2 delivery paths only taken — under continuation).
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
                if can_send and (connection is not None or state["ready"].is_set()):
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
                            # call loses its rescue value but not its stream;
                            # drive the resume now so the post-flip backpressure
                            # cannot deadlock.
                            iwp_registry.mark_over_size(record.entry)
                            iwp_metrics.incr("rescue_d12_rejected")
                            # Coalesced waiters cannot be served from a cache
                            # that will never complete: release them (the
                            # None sentinel makes each retry re-execute the
                            # upstream) and drop the entry so later retries
                            # miss instead of waiting forever.
                            wake_parked_waiters(record.entry)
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
                                await drive_self_resume()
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
                    wake_parked_waiters(record.entry)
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
                    await drive_self_resume()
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
            sf_meta: Optional[dict] = None,
        ) -> None:
            response_headers, content_length = response_metadata(resp, legacy_headers)
            if body_expected and content_length is not None and content_length > negotiated_max_body_size:
                raise ProtocolError("response body exceeds tunnel limit")
            # ── collect-then-deliver for inference calls ────────────────────
            # Only under a V3 pair; the v1 store-and-forward below stays the
            # degraded mode for old execd peers.
            sf_record = sf_meta.get("record") if sf_meta is not None else None
            if iwp and continuation and sf_record is not None:
                await collect_and_deliver(
                    rid, resp, body_expected, legacy_headers, sf_record
                )
                return
            # ── store-and-forward for inference streams ──────────────────────
            # sf_meta rides with the request task (request-scoped): it survives
            # a WS-generation drop so the solidify still lands in the registry.
            sf_entry = None
            candidate = _inference_entry(sf_meta) if iwp else None
            if candidate is not None and candidate.state != SOLIDIFIED and not candidate.over_size:
                sf_entry = candidate
            # httpx allows aiter_raw() to be consumed exactly once
            # (is_stream_consumed guard): the oversize fallback must keep
            # draining the SAME iteration.  Re-entering the stream raises
            # StreamConsumed, which used to lose the whole response at the
            # S&F → pass-through boundary.
            passthrough: Optional[dict] = None
            try:
                if sf_entry is not None:
                    buf = sf_entry.open_buffer()
                    oversize = False
                    async for raw_chunk in resp.aiter_raw():
                        if oversize:
                            await emit_response_chunk(rid, passthrough, raw_chunk)
                            continue
                        if len(buf) + len(raw_chunk) > negotiated_max_body_size:
                            raise ProtocolError("response body exceeds tunnel limit")
                        if len(buf) + len(raw_chunk) > iwp_registry.single_response_limit:
                            # Exceed the per-response ceiling → mark
                            # non-candidate and switch to live pass-through
                            # inside THIS stream iteration.  The boundary chunk
                            # is already consumed from the stream and is emitted
                            # instead of buffered.
                            iwp_registry.mark_over_size(sf_entry)
                            # Release coalesced waiters with the None sentinel
                            # (they re-execute upstream) and drop the entry so
                            # later retries miss instead of waiting forever.
                            wake_parked_waiters(sf_entry)
                            iwp_registry.consume(sf_entry.fingerprint)
                            sf_meta["over_size"] = True
                            oversize = True
                            # Fail-open: an over-limit
                            # response cannot drain through a suppressed
                            # tunnel — pass-through would block on the
                            # reconnect gate before reaching a terminal state,
                            # so nothing could ever drive the resume.  Drive it
                            # here and give up this round's pause benefit
                            # instead.
                            if iwp_trigger is not None and iwp_trigger.in_self_pause:
                                await drive_self_resume()
                            passthrough = await start_passthrough(rid, resp, legacy_headers)
                            if buf:
                                await emit_response_chunk(rid, passthrough, bytes(buf))
                            await emit_response_chunk(rid, passthrough, raw_chunk)
                            continue
                        buf.extend(raw_chunk)
                    if not oversize:
                        # Stream complete: solidify the exact original SSE byte
                        # sequence; the harness receives it as one whole replay
                        # (either the full stream or zero bytes).
                        iwp_registry.solidify(sf_entry.fingerprint, resp.status_code, response_headers, bytes(buf))
                        wake_parked_waiters(sf_entry)
                        try:
                            await deliver_parked(rid, sf_entry)
                        finally:
                            request_meta.pop(rid, None)
                            iwp_tracker.complete_inference(rid)
                        return
                else:
                    passthrough = await start_passthrough(rid, resp, legacy_headers)
                    async for raw_chunk in resp.aiter_raw():
                        await emit_response_chunk(rid, passthrough, raw_chunk)
                if passthrough is None:
                    return
                if (
                    body_expected
                    and content_length is not None
                    and passthrough["emitted"] != content_length
                ):
                    raise ProtocolError("response content length mismatch")
                await finish_response(rid, passthrough)
                # Pass-through completion: non-inference requests, or the
                # oversize fallback above (no solidified replay for those).
                if iwp:
                    done_marker = request_meta.pop(rid, None)
                    if sf_meta is not None and sf_meta.get("inference"):
                        # Oversize entries hold no replay value; free their
                        # bytes regardless of the generation surviving.
                        if sf_meta.get("over_size") and sf_meta.get("fp") is not None:
                            iwp_registry.consume(sf_meta["fp"])
                        if done_marker is not None:
                            iwp_tracker.complete_inference(rid)
                    elif done_marker is not None:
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
                    wake_parked_waiters(parked_entry)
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
                    wake_parked_waiters(error_entry)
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
                stream_requests.pop(rid, None)
                remember_terminated(rid)
                if iwp and request_meta.pop(rid, None) is not None:
                    iwp_tracker.non_inflight_decrement()

        async def await_and_send(rid: str, task, meta: Optional[dict] = None) -> None:
            frame = await task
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
                if record is not None:
                    record.delivery_started = True
                if iwp and meta is not None and meta.get("inference"):
                    iwp_tracker.mark_delivered(rid)
                    if iwp_trigger is not None and iwp_trigger.in_self_pause:
                        # Upstream reached a terminal state while our own pause
                        # holds the tunnel: drive the resume BEFORE the send —
                        # send_frame blocks on the reconnect that the
                        # suppression gate is holding back.
                        await drive_self_resume()
                await send_frame(frame)
            if not iwp or meta is None:
                return
            # Exactly-once completion: the session-scoped marker is read
            # AFTER the send — send_frame blocking on the reconnect is the
            # session-state synchronization point (a WS death during the
            # send resets the session and clears the marker).  Dropped-
            # generation requests keep their parked entry for the harness
            # retry to replay (the own-rid send went to a dead rid).
            marker = request_meta.pop(rid, None)
            if meta.get("inference"):
                if record is None and marker is not None:
                    if frame is not None and meta.get("fp") is not None:
                        # Fully successful single-frame delivery on a live
                        # session: consume the solidified entry.
                        iwp_registry.consume(meta["fp"])
            elif marker is not None:
                iwp_tracker.non_inflight_decrement()

        # ── inference-wait helpers ────────────────────────────────────────────

        async def drive_self_resume() -> None:
            """投递驱动 resume.

            Called once an inference response reached a terminal state.
            Waits for our own pause() to return first (EnsureRunning
            rejects Pausing), then resumes on a worker thread and clears the
            self-pause so the reconnect suppression ends and the harness
            retry can arrive.

            A failed resume attempt retries at the suppression-poll cadence
            cadence: the environment may still be settling
            an unknown-outcome pause (Pausing → Conflict) or the control
            plane may flap.  One failed attempt used to deadlock the
            delivery permanently; after ``_IWP_RESUME_ATTEMPTS`` failures
            the self-pause is abandoned fail-open — the reconnect dial
            then reconciles the environment through EnsureRunning.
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
                for _ in range(_IWP_RESUME_ATTEMPTS):
                    try:
                        await asyncio.get_running_loop().run_in_executor(
                            None, self._iwp_resume
                        )
                    except Exception:
                        logger.debug(
                            "iwp delivery-driven resume failed; retrying", exc_info=True
                        )
                        if self._stopping.is_set():
                            return
                        await asyncio.sleep(_IWP_POLL_INTERVAL)
                        continue
                    iwp_trigger.exit_self_pause()
                    return
                if iwp_trigger.in_self_pause:
                    iwp_metrics.incr("resume_abandoned")
                    logger.warning(
                        "iwp resume abandoned after %d attempts; releasing the "
                        "self-pause so the reconnect dial reconciles the "
                        "environment state",
                        _IWP_RESUME_ATTEMPTS,
                    )
                    iwp_trigger.exit_self_pause()

        async def send_solidified(rid: str, resp, record: Optional[CallRecord] = None) -> bool:
            """Send one solidified response for ``rid``; True when fully sent.

            Uses the single-frame fast path for small bodies and the V2
            flow-controlled streaming protocol otherwise; a status of 0
            replays the recorded upstream error verbatim (errors are
            delivered too).  With a v3 record the delivery links back to it
            (settlement by call_ack; a later announce can repair a lost
            begin through ``record.response_state``).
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
                    iwp_tracker.mark_delivered(rid)
                    await emit_response_chunk(rid, response_state, bytes(resp.body))
                    await finish_response(rid, response_state)
                finally:
                    if not response_state["ended"] and response_credits.get(rid) is response_state:
                        response_credits.pop(rid, None)
                        _close_response_flow(response_state)
                return True
            except (ws_exc.ConnectionClosed, asyncio.CancelledError):
                # Delivery not fully successful: the entry stays parked and
                # the next matching retry replays it.
                return False

        def wake_parked_waiters(entry) -> None:
            for waiter in entry.waiters:
                fut = waiter
                if isinstance(fut, asyncio.Future) and not fut.done():
                    fut.set_result(entry.response)

        async def replay_solidified(rid: str, entry, record: Optional[CallRecord] = None) -> None:
            """Fingerprint hit on a solidified entry: replay, no upstream call.

            V3 (rescue layer): the retry's own call_id settles through
            its record — consumption waits for the per-call ACK, not the
            send."""
            iwp_metrics.incr("hit_solidified")
            # Cache replay has no live upstream collection to drive a resume,
            # so it must never gain pause eligibility — an age-triggered
            # pause here strands the environment (review: second checkpoint
            # after a rescue hit left the fixture Prepared forever).  It
            # still counts for purity and delivery-quiet.
            iwp_tracker.register_inference(rid, trigger_eligible=False)
            try:
                ok = await send_solidified(rid, entry.response, record)
            finally:
                iwp_tracker.complete_inference(rid)
            if record is None:
                if ok:
                    iwp_registry.consume(entry.fingerprint)
                else:
                    iwp_metrics.incr("delivery_failed")

        async def coalesce_wait(rid: str, entry, record: Optional[CallRecord] = None) -> None:
            """Fingerprint hit on an in-progress entry: join the same upstream
            call (merged wait: the upstream executes once, both
            call ids deliver independently)."""
            fut: asyncio.Future = asyncio.get_running_loop().create_future()
            waiter_id = entry.add_waiter(fut)
            iwp_metrics.incr("coalesce_waiter")
            iwp_tracker.register_inference(rid)
            # Lost-wake guard: the collection may have completed between the
            # scheduling-time state check and this task's first step; the
            # solidify-time wake only resolved futures registered by then.
            _wake_if_already_settled(entry, fut)
            try:
                response = await fut
            except asyncio.CancelledError:
                entry.remove_waiter(waiter_id)
                iwp_tracker.complete_inference(rid)
                raise
            entry.remove_waiter(waiter_id)
            if response is None:
                # The entry lost its cache mid-flight (oversize): the
                # retry must re-execute upstream — report a retryable
                # error instead of hanging the harness connection.
                try:
                    await send_frame(
                        {
                            "type": "error",
                            "id": rid,
                            "message": "parked response exceeded the memory ceiling",
                        }
                    )
                except (ws_exc.ConnectionClosed, asyncio.CancelledError):
                    iwp_metrics.incr("delivery_failed")
                finally:
                    iwp_tracker.complete_inference(rid)
                    if record is not None:
                        iwp_calls.settle(rid, False)
                return
            try:
                ok = await send_solidified(rid, response, record)
            finally:
                iwp_tracker.complete_inference(rid)
            if record is None:
                if ok:
                    iwp_registry.consume(entry.fingerprint)
                else:
                    iwp_metrics.incr("delivery_failed")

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

        async def deliver_parked(rid: str, entry) -> None:
            """S&F completion for the request's own rid.

            If the WS session dropped while the stream buffered (the self-
            pause case), the own-rid client is gone — the harness retry
            delivers via the fingerprint hit — so only the resume is driven.
            """
            if iwp_trigger is not None and iwp_trigger.in_self_pause:
                await drive_self_resume()
            if request_meta.get(rid) is None:
                # Generation dropped mid-buffer: skip the own-rid send.
                return
            ok = await send_solidified(rid, entry.response)
            if ok:
                iwp_registry.consume(entry.fingerprint)

        def iwp_classify_request(rid: str, frame: dict) -> Dict[str, Any]:
            """One new request → fingerprint + classification.

            Pipeline order: a fingerprint hit short-circuits detection (a hit
            is by construction a retry of an inference call).  Under V3,
            hits and misses both carry a call record so every delivery leg
            settles by call_id; records exist only under continuation.
            """
            method = frame.get("method", "GET")
            path = frame.get("path", "/")
            headers = frame.get("headers") or []
            body_b64 = frame.get("body") or ""
            body = base64.b64decode(body_b64) if body_b64 else b""
            fp = fingerprint(method, path, body)
            entry = iwp_registry.lookup(fp)
            if entry is not None:
                meta: Dict[str, Any] = {"inference": True, "fp": fp, "entry": entry}
                if continuation and rid:
                    # Rescue hit: the retry rides the existing entry —
                    # in-progress joins its wait, solidified is served from
                    # cache; its call_id settles independently.
                    meta["record"] = iwp_calls.register(rid, fp, entry)
                return meta
            info = TunnelRequestInfo.from_request(method, path, headers, body)
            if detector.is_inference_request(info):
                return {"inference": True, "fp": fp, "entry": None}
            return {"inference": False, "fp": fp, "entry": None}

        def handle_http_req(client, frame: dict):
            rid = frame.get("id", "")
            cleanup_completed()
            if rid and rid in response_credits:
                return asyncio.ensure_future(send_frame(response_credits[rid]["begin_frame"]))
            if rid and rid in completed:
                cached, _ = completed[rid]
                return asyncio.ensure_future(send_frame(cached))
            if rid and rid in inflight:
                return asyncio.ensure_future(asyncio.sleep(0))

            # ── fingerprint pipeline before the upstream call ────────────────
            meta = None
            if iwp and rid:
                meta = iwp_classify_request(rid, frame)
                if meta["inference"]:
                    entry = meta["entry"]
                    if entry is not None and entry.state == SOLIDIFIED:
                        task = asyncio.ensure_future(
                            replay_solidified(rid, entry, meta.get("record"))
                        )
                        tasks.add(task)
                        http_tasks.add(task)
                        task.add_done_callback(tasks.discard)
                        task.add_done_callback(http_tasks.discard)
                        return task
                    if entry is not None:
                        iwp_metrics.incr("hit_in_progress")
                        task = asyncio.ensure_future(
                            coalesce_wait(rid, entry, meta.get("record"))
                        )
                        tasks.add(task)
                        http_tasks.add(task)
                        task.add_done_callback(tasks.discard)
                        task.add_done_callback(http_tasks.discard)
                        return task
                    # Miss: create the parking entry BEFORE the upstream call
                    # (creation timing) and register the age.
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

            task = asyncio.ensure_future(build_http_resp_frame(client, frame, meta))
            if rid:
                inflight[rid] = task

                def done_callback(t, request_id=rid):
                    inflight.pop(request_id, None)
                    if not t.cancelled():
                        try:
                            result = t.result()
                            if result is not None:
                                completed[request_id] = (result, time.monotonic())
                                cleanup_completed()
                        except Exception:
                            logging.getLogger(__name__).debug("Best-effort operation failed", exc_info=True)

                task.add_done_callback(done_callback)
            return asyncio.ensure_future(await_and_send(rid, task, meta))

        async def handle_http_req_begin(client, frame: dict):
            rid = frame.get("id")
            if not isinstance(rid, str):
                raise ProtocolError("streaming request id must be a UUID string")
            try:
                uuid.UUID(rid)
            except ValueError as exc:
                raise ProtocolError("streaming request id must be a UUID string") from exc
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
            if rid in response_credits:
                await send_frame(response_credits[rid]["begin_frame"])
                return None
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
                        # and the V3 frames below.
                        continuation = negotiated_protocol_version >= 3
                        self._negotiated_protocol_version = negotiated_protocol_version
                        if continuation:
                            logger.info("TunnelClient transparent continuation enabled")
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
                    is_existing = rid in inflight or rid in completed
                    if not is_existing and len(http_tasks) >= negotiated_max_inflight:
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
                    http_tasks.add(t)
                    t.add_done_callback(tasks.discard)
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
                        continue
                    if isinstance(ack_offset, int):
                        response_state["unacked"] = [
                            (offset, payload)
                            for offset, payload in response_state["unacked"]
                            if offset + len(payload) > ack_offset
                        ]
                    if frame.get("complete") is True:
                        response_credits.pop(rid, None)
                        _close_response_flow(response_state)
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
                    request_state = stream_requests.pop(rid, None)
                    if request_state is not None:
                        request_state["task"].cancel()
                        remember_terminated(rid)
                        continue
                    task = inflight.get(rid)
                    if task is not None:
                        # A dead harness connection must not cancel a
                        # shared inference collection: for a streaming
                        # call this task IS the upstream collection, and
                        # coalesced waiters plus the rescue cache depend
                        # on it finishing (the upstream call's life
                        # belongs to the upstream, design D7/E2).  The
                        # per-call receipt (call_ack failed) settles the
                        # dead call; this error frame only retires its
                        # delivery state (popped above — which also ends
                        # the dead rid's deliverer via the flow reset).
                        waiter_meta = request_meta.get(rid)
                        if not (iwp and waiter_meta is not None and waiter_meta.get("inference")):
                            task.cancel()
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
                    for call_id in frame.get("ids") or []:
                        if not isinstance(call_id, str) or not call_id:
                            continue
                        record = iwp_calls.lookup(call_id)
                        if record is None:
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
                    iwp_calls.sweep()
                elif ftype == "call_ack":
                    # V3 per-call receipt: settle by call_id.
                    # Idempotent — execd replays receipts after
                    # reconnects until their journal TTL expires.
                    if not continuation or iwp_calls is None:
                        continue
                    call_id = frame.get("id")
                    if isinstance(call_id, str) and call_id:
                        iwp_calls.settle(
                            call_id, frame.get("result") != "failed"
                        )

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
