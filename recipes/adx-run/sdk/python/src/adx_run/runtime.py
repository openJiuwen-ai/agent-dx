"""AgentRuntime: one managed multi-turn conversation over a binding.

Owns the invocation discipline: one active invocation at a time, identity
fixed before the first send (generated when unspecified, never reset), the
parameter first flight, and stop
semantics — ``stop(delete=False)`` releases the client transport while the
binding lives on; ``stop(delete=True)`` DELETEs, with unknown outcome raising
:class:`CleanupPendingError` (same-scope :class:`CleanupHandle`).
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import replace
from typing import Any, AsyncIterator, Mapping, Sequence

import httpx

from .adapters import AdapterRegistry, AdapterRequest, HarnessAdapter, drain_events, default_registry
from .client import AgentV2Client
from .errors import (
    CleanupPendingError,
    InvalidStateError,
    NotFoundError,
    OutcomeUnknownError,
    PlanValidationError,
    UnsupportedCapabilityError,
)
from .results import CorrelationIds, Event, RunError, RunResult
from .run import RunConfig
from .transport import BindingGuardrail, DataPlaneTransport

_LOGGER = logging.getLogger(__name__)

#: Runtime states; ``paused`` is reserved for the M2 platform endpoint.
RUNTIME_STATES = ("initializing", "active", "stopped", "failed", "cleanup_pending")


class CleanupHandle:
    """Retries one binding deletion by its scope.

    The server keeps a ``Deleting`` record on unknown outcome; same-scope
    retries (never a new binding) drive the lifecycle to completion.
    """

    def __init__(self, client: AgentV2Client, template: str, reference: str, binding_id: str) -> None:
        self._client = client
        self._template = template
        self._reference = reference
        self.binding_id = binding_id

    async def retry(self) -> None:
        """Re-issue the same DELETE; a 404 is the confirmed end state."""
        try:
            await self._client.delete_binding(self._template, self._reference, self.binding_id)
        except NotFoundError:
            # The first DELETE landed and only its response was lost.
            return

    async def status(self) -> Mapping[str, Any] | None:
        """Read the binding record; ``None`` when the server reports 404."""

        try:
            return await self._client.get_binding(self._template, self._reference, self.binding_id)
        except NotFoundError:
            return None


class AgentRuntime:
    """A multi-turn conversation bound to one logical AgentBinding."""

    def __init__(
        self,
        config: RunConfig,
        *,
        client: AgentV2Client,
        http_client: httpx.AsyncClient,
        registry: AdapterRegistry | None = None,
        attach: bool = False,
    ) -> None:
        self._config = config
        self._client = client
        self._http_client = http_client
        self._registry = registry or default_registry()
        self._state = "initializing"
        self._active = False
        template_ref = config.template_ref()
        if template_ref is None:
            raise PlanValidationError("start_runtime requires a TemplateRef; publish the draft first")
        self._template_ref = template_ref
        self._template_name = template_ref.name
        if attach and config.binding.binding_id is None:
            raise PlanValidationError("attach requires binding_id")
        if attach and config.binding.parameters:
            raise PlanValidationError(
                "attach cannot carry parameters: an existing binding ignores new ones"
            )
        self._adapter: HarnessAdapter = self._registry.create(config.adapter.name)
        self._adapter.set_body_budget(config.runtime.max_response_bytes)
        self._transport = DataPlaneTransport(
            http_client,
            template=self._template_name,
            reference=template_ref.value,
            port=config.port,
            timeout_seconds=config.runtime.timeout_seconds,
            token=client.config.token,
            ca=client.config.ca,
            # The identity is fixed before the first send (generated when the
            # caller gave none), so a retry after a lost response reuses it
            # instead of letting the server mint another binding. A local
            # selection is not a server confirmation.
            guardrail=BindingGuardrail(config.binding.binding_id or str(uuid.uuid4())),
            parameters=None if attach else dict(config.binding.parameters),
        )
        self._events: list[Event] = []

    # ------------------------------------------------------------ identity

    @property
    def state(self) -> str:
        return self._state

    @property
    def binding_id(self) -> str | None:
        return self._transport.guardrail.binding_id

    @property
    def adapter(self) -> HarnessAdapter:
        return self._adapter

    # ------------------------------------------------------------ context

    async def __aenter__(self) -> "AgentRuntime":
        if self._state == "stopped":
            raise InvalidStateError("runtime already stopped")
        return self

    async def __aexit__(self, *_unused: object) -> None:
        if self._state not in ("stopped", "failed", "cleanup_pending"):
            await self.stop(delete=False)

    # ------------------------------------------------------------ invocation

    async def invoke(
        self,
        input_value: object,
        *,
        request_id: str | None = None,
        headers: Mapping[str, str] | None = None,
        query: Sequence[tuple[str, str | None]] | None = None,
        collect_metadata: bool | None = None,
    ) -> RunResult:
        """Execute one request and return the terminal result.

        One active invocation per runtime: a concurrent ``invoke`` raises
        :class:`InvalidStateError`. Single exit: a may-be-committed delivery
        (transport :class:`OutcomeUnknownError`) is normalized into
        ``status="outcome_unknown"``, never raised here; undelivered requests
        still raise retry-safe :class:`TransportError`.

        ``ids.binding_id`` is fixed before the first send, so a retry after
        ``outcome_unknown`` reuses that binding. Reusing the binding does not
        make the business request itself idempotent: that is the harness's call.
        """
        self._require_active()
        if self._active:
            raise InvalidStateError("another invocation is in flight on this runtime")
        self._active = True
        effective_id = request_id or f"req-{uuid.uuid4().hex[:12]}"
        request = AdapterRequest(
            input=input_value,
            path=self._config.adapter.path or "/",
            query=tuple(query or ()),
            headers=tuple((headers or {}).items()),
            request_id=effective_id,
        )
        try:
            self._adapter.validate_request(request)
            self._state = "active"
            try:
                result = await self._adapter.invoke(self._transport, request)
            except OutcomeUnknownError as error:
                # The request may have been committed: the invoke boundary
                # turns the transport's OutcomeUnknownError into the
                # outcome_unknown terminal status, keeping one contract for
                # "the result is unknown" (envelope and transport alike).
                result = RunResult(
                    status="outcome_unknown",
                    error=RunError.from_platform(error),
                    ids=CorrelationIds(
                        binding_id=getattr(error, "binding_id", None) or self.binding_id,
                        invocation_id=effective_id,
                    ),
                    metadata={"platform_error": error},
                )
            self._events.extend(result.events)
            # One binding GET whenever the switch is on and the result names a
            # binding: a preset id and an attached binding are looked up too.
            if (self._config.runtime.collect_metadata if collect_metadata is None else collect_metadata) and (
                result.ids.binding_id is not None
            ):
                try:
                    result = await self._enrich(result)
                except Exception as error:  # noqa: BLE001 - diagnostics must never mask the business result
                    # Enrichment is best effort: the result and its retry semantics stay.
                    _LOGGER.warning("binding metadata lookup failed: %s", error)
                    result = replace(result, metadata={**result.metadata, "metadata_error": error})
            return result
        finally:
            self._active = False

    async def stream(
        self,
        input_value: object,
        *,
        request_id: str | None = None,
        headers: Mapping[str, str] | None = None,
        query: Sequence[tuple[str, str | None]] | None = None,
    ) -> AsyncIterator[Event]:
        """Stream normalized events for one request.

        Exhaust (or close) the stream before the next invocation. A
        non-streaming adapter is a capability mismatch, not a lifecycle
        violation: raises :class:`UnsupportedCapabilityError`, the same type
        the plan-stage checks use.
        """
        self._require_active()
        if not self._adapter.capabilities.streaming:
            raise UnsupportedCapabilityError(
                f"adapter {self._adapter.name!r} does not support streaming"
            )
        if self._active:
            raise InvalidStateError("another invocation is in flight on this runtime")
        self._active = True
        effective_id = request_id or f"req-{uuid.uuid4().hex[:12]}"
        request = AdapterRequest(
            input=input_value,
            path=self._config.adapter.path or "/",
            query=tuple(query or ()),
            headers=tuple((headers or {}).items()),
            request_id=effective_id,
        )
        try:
            self._adapter.validate_request(request)
            self._state = "active"
            events = self._adapter.stream(self._transport, request)
            try:
                async for event in events:
                    self._events.append(event)
                    yield event
            finally:
                # Closing this stream (exhausted, abandoned or failed) closes
                # the adapter stream, which releases the business response.
                await events.aclose()
        finally:
            self._active = False

    async def collect_events(self, input_value: object, **kwargs: Any) -> tuple[Event, ...]:
        """Consume a full event stream under the configured budget."""
        events = self.stream(input_value, **kwargs)
        return await drain_events(events, limit=self._config.runtime.max_events)

    async def cancel(self) -> None:
        """Cancel the in-flight invocation.

        Protocol-level cancel (ACP) stops the prompt; plain HTTP aborts the
        transport and the business side effect is unknown — identity stays
        pinned so retries use it.
        """
        if not self._active:
            raise InvalidStateError("no invocation is in flight")
        try:
            await self._adapter.cancel(self._transport)
        except Exception:
            _LOGGER.warning("protocol-level cancel unavailable; the business side effect is unknown")
            raise

    # ------------------------------------------------------------ lifecycle

    async def refresh_status(self) -> Mapping[str, Any] | None:
        """Read the binding record (generation/current env/phase); 404 -> None."""
        if self.binding_id is None:
            return None
        try:
            return await self._client.get_binding(
                self._template_name, self._template_ref.value, self.binding_id
            )
        except NotFoundError:
            return None

    async def stop(self, *, delete: bool = False) -> None:
        """Stop the runtime; optionally delete the server-side binding.

        ``delete=True`` on an unknown outcome raises
        :class:`CleanupPendingError` whose handle retries the same scope.
        """
        if self._state in ("stopped", "cleanup_pending"):
            if delete and self._state == "cleanup_pending":
                raise InvalidStateError("cleanup already pending; use the CleanupHandle")
            return
        if hasattr(self._adapter, "close"):
            await self._adapter.close()
        await self._http_client.aclose()
        if not delete:
            self._state = "stopped"
            return
        binding_id = self.binding_id
        if binding_id is None:
            self._state = "stopped"
            return
        try:
            await self._client.delete_binding(self._template_name, self._template_ref.value, binding_id)
        except OutcomeUnknownError as error:
            self._state = "cleanup_pending"
            handle = CleanupHandle(self._client, self._template_name, self._template_ref.value, binding_id)
            raise CleanupPendingError(
                f"binding deletion outcome unknown for {binding_id!r}; "
                "the server keeps the Deleting record; retry with the handle",
                handle=handle,
            ) from error
        self._state = "stopped"

    @property
    def events(self) -> tuple[Event, ...]:
        """Every event observed on this runtime, in order."""
        return tuple(self._events)

    # ------------------------------------------------------------ internals

    def _require_active(self) -> None:
        if self._state in ("stopped", "failed", "cleanup_pending"):
            raise InvalidStateError(f"runtime is {self._state}")

    async def _enrich(self, result: RunResult) -> RunResult:
        binding = await self.refresh_status()
        if binding is None:
            return result
        current = binding.get("current") if isinstance(binding.get("current"), dict) else {}
        resolved = current.get("version")
        ids = CorrelationIds(
            binding_id=result.ids.binding_id,
            trace_id=result.ids.trace_id,
            invocation_id=result.ids.invocation_id,
            binding_generation=str(binding.get("generation") or "") or None,
            resolved_version=resolved if isinstance(resolved, str) else None,
        )
        return replace(result, ids=ids)
