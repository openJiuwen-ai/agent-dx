"""AgentRuntime: one managed multi-turn conversation over a binding.

Owns the invocation discipline: one active invocation at a time, identity
fixed before the first send (generated when unspecified, never reset), the
parameter first flight, and stop
semantics — ``stop(delete=False)`` releases the client transport while the
binding lives on; ``stop(delete=True)`` DELETEs, an unconfirmed deletion
raising :class:`CleanupPendingError` (same-scope :class:`CleanupHandle`).
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections import deque
from dataclasses import replace
from typing import Any, AsyncIterator, Mapping, Sequence

import httpx

from .adapters import AdapterRegistry, AdapterRequest, HarnessAdapter, drain_events, default_registry
from .client import AgentV2Client
from .errors import (
    CleanupPendingError,
    ConflictError,
    InvalidStateError,
    NotFoundError,
    OutcomeUnknownError,
    PlanValidationError,
    TransportError,
    UnsupportedCapabilityError,
    UnavailableError,
)
from .results import CorrelationIds, Event, RunError, RunResult
from .run import RunConfig
from .transport import BindingGuardrail, DataPlaneTransport

_LOGGER = logging.getLogger(__name__)

#: Runtime states; ``paused`` is reserved for the M2 platform endpoint.
RUNTIME_STATES = ("initializing", "active", "stopped", "failed", "cleanup_pending")


class CleanupHandle:
    """Retries one binding deletion by its scope and generation.

    The server keeps a ``Deleting`` record on unknown outcome; same-scope
    retries (never a new binding) drive the lifecycle to completion. Every
    retry is conditional on ``generation``: an id rebuilt under a newer
    generation is left alone and reported. A generation the first attempt
    could not read is read before the retry and kept for the later ones —
    never for a runtime that attempted a send: without a read
    generation the current record cannot tell its own binding from a
    rebuilt one, so that retry fails closed instead of deleting.
    """

    def __init__(
        self,
        client: AgentV2Client,
        template: str,
        reference: str,
        binding_id: str,
        generation: str | None,
        used: bool = False,
    ) -> None:
        self._client = client
        self._template = template
        self._reference = reference
        self.binding_id = binding_id
        self._generation = generation
        self._used = used

    async def retry(self) -> None:
        """Re-issue the DELETE; a 404 is the confirmed end state.

        Raises :class:`ConflictError` when the id now names a record of
        another generation; that record is not deleted. A record still at
        this generation that the server refused to delete raises
        :class:`CleanupPendingError` carrying this handle: the deletion is
        not confirmed and the same conditional DELETE can be retried. So is
        a used runtime whose generation was never read: the current record
        cannot be trusted, so nothing is deleted by it.
        """
        generation = self._generation
        if generation is None:
            if self._used:
                # Fail closed: the runtime used the binding before any read
                # fixed its generation, and the current record cannot tell
                # its own binding from a rebuilt one. Delete explicitly with
                # ``bindings.delete()`` if you own the record.
                raise CleanupPendingError(
                    f"binding {self.binding_id!r} was used before its generation was read; "
                    "refusing to delete by the current record",
                    handle=self,
                )
            # The first attempt failed before it could read the generation.
            generation = await _read_generation(self._client, self._template, self._reference, self.binding_id)
            if generation is None:
                return  # the server has no such record: nothing is left to delete
            self._generation = generation
        try:
            await self._client.delete_binding(
                self._template, self._reference, self.binding_id, expected_generation=generation
            )
        except NotFoundError:
            # The first DELETE landed and only its response was lost.
            return
        except ConflictError as error:
            # The server answers 409 for a missing record too: only the
            # read-back tells a finished deletion from a rebuilt id.
            record = await self.status()
            if record is None:
                return
            if record.get("generation") != generation:
                raise
            # Still at this generation: the server lost its deletion
            # compare-and-set (contention) or stopped mid-deletion.
            raise _cleanup_pending(self, error) from error

    async def status(self) -> Mapping[str, Any] | None:
        """Read the binding record; ``None`` when the server reports 404."""

        try:
            return await self._client.get_binding(self._template, self._reference, self.binding_id)
        except NotFoundError:
            return None


def _cleanup_pending(handle: CleanupHandle, cause: Exception) -> CleanupPendingError:
    """The pending-cleanup error a caller retries through ``handle``."""
    return CleanupPendingError(
        f"binding deletion is not confirmed for {handle.binding_id!r} ({cause}); retry with the handle",
        handle=handle,
    )


async def _read_generation(client: AgentV2Client, template: str, reference: str, binding_id: str) -> str | None:
    """The generation of the record a DELETE removes; ``None`` when the server has none.

    A record without a readable generation is refused rather than deleted
    unconditionally.
    """
    try:
        record = await client.get_binding(template, reference, binding_id)
    except NotFoundError:
        return None
    generation = record.get("generation")
    if not isinstance(generation, str) or not generation:
        raise PlanValidationError(f"binding {binding_id!r} has no readable generation; not deleting it")
    return generation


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
        pin_generation: bool = True,
    ) -> None:
        self._config = config
        self._client = client
        self._http_client = http_client
        self._registry = registry or default_registry()
        self._state = "initializing"
        self._active = False
        #: Whether the runtime reads the generation its DELETE is conditional
        #: on. A runtime that never deletes its binding (``run()``) saves the
        #: lookups.
        self._reads_generation = pin_generation
        #: The generation of the binding this runtime used, pinned before its
        #: first send (a preset id) or right after the send that created the
        #: binding: an id rebuilt later under another generation is not this
        #: runtime's binding.
        self._generation: str | None = None
        #: Whether the binding id came from the caller: the record exists
        #: before the first send, so its generation is read then.
        self._preset_id = config.binding.binding_id is not None
        #: Whether a send was attempted: such a runtime whose generation was
        #: never read fails its deletion closed — the delivery state of a
        #: failed send is unknown at this layer.
        self._used = False
        #: The same-scope deletion retry, kept while a ``stop(delete=True)``
        #: left the deletion unresolved (a pending cleanup or a cancellation).
        self._cleanup_handle: CleanupHandle | None = None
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
        # shortcut: the log keeps the newest max_events across turns, the older ones are dropped
        self._events: deque[Event] = deque(maxlen=config.runtime.max_events)

    # ------------------------------------------------------------ identity

    @property
    def state(self) -> str:
        return self._state

    @property
    def binding_id(self) -> str | None:
        return self._transport.guardrail.binding_id

    @property
    def generation(self) -> str | None:
        """The pinned generation of this runtime's binding, if one was read."""
        return self._generation

    @property
    def adapter(self) -> HarnessAdapter:
        return self._adapter

    @property
    def cleanup_handle(self) -> CleanupHandle | None:
        """The deletion retry of an unresolved ``stop(delete=True)``.

        Set while the runtime is in ``cleanup_pending`` — including a stop
        cancelled mid-flight, whose cleanup would otherwise be unreachable.
        """
        return self._cleanup_handle

    # ------------------------------------------------------------ context

    async def __aenter__(self) -> "AgentRuntime":
        self._require_active()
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
            await self._pin_generation_before_send()
            # The send counts as use from here: an exception raised after it
            # (a response over budget, a cancellation) must not read as
            # never-used, and an undelivered TransportError cannot be told
            # apart at this layer — a used runtime without a read generation
            # fails its deletion closed instead of deleting by the current
            # record.
            self._used = True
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
            collect = self._config.runtime.collect_metadata if collect_metadata is None else collect_metadata
            # With the metadata switch off, one binding GET still fixes the
            # generation the DELETE is conditional on — before the first send
            # for a preset id, here otherwise. The switch's own lookup does it
            # when it is on.
            if not collect and self._needs_generation:
                await self._lookup_generation()
            # One binding GET whenever the switch is on and the result names a
            # binding: a preset id and an attached binding are looked up too.
            if collect and result.ids.binding_id is not None:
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
            await self._pin_generation_before_send()
            events = self._adapter.stream(self._transport, request)
            # The send starts with the first iteration: a stream that yields
            # no event still completed one, so ``used`` is set before it.
            self._used = True
            try:
                async for event in events:
                    self._events.append(event)
                    yield event
            finally:
                # Closing this stream (exhausted, abandoned or failed) closes
                # the adapter stream, which releases the business response.
                await events.aclose()
                # The same lookup as in invoke(), once the response is released.
                if self._needs_generation:
                    await self._lookup_generation()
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
            record = await self._client.get_binding(
                self._template_name, self._template_ref.value, self.binding_id
            )
        except NotFoundError:
            return None
        generation = record.get("generation")
        readable = generation if isinstance(generation, str) else None
        # shortcut: the record is adopted as this runtime's own only while
        # that is provable — before the first send (a preset id), or for a
        # minted id the send itself created. After a send, a preset id's
        # current record may be someone's rebuild: adopting it would let the
        # DELETE remove that rebuild, so it stays unread and the deletion
        # fails closed.
        if readable and self._generation is None and not (self._used and self._preset_id):
            self._generation = readable
        return record

    async def stop(self, *, delete: bool = False) -> None:
        """Stop the runtime; optionally delete the server-side binding.

        ``delete=True`` raises :class:`CleanupPendingError` when the deletion
        is not confirmed — its outcome is unknown, or the DELETE (or the read
        before it) could not be delivered — and the attached handle retries
        the same scope. A binding the server no longer knows (404) counts as
        deleted, so a runtime stopped before its first send ends cleanly too.

        The DELETE is conditional on a generation this runtime can prove is
        its own: for a preset id, the one read before its first send — a
        first read that fails leaves the generation unread for good, and the
        deletion fails closed; for a minted id, the one read after the send
        that created the binding (a rebuild landing inside that response is
        the remaining window; closing it needs the generation on the
        data-plane response). A runtime that attempted a send without a read
        generation never deletes by the current record, and only a runtime
        stopped before its first send still reads one there. A record
        rebuilt under the same id with another generation is kept and
        reported with :class:`ConflictError`; one still at that generation
        which the server refused to delete is a pending cleanup, like an
        unknown outcome.

        A stop cancelled mid-flight never leaves a silent ``stopped``: the
        runtime moves to ``cleanup_pending`` and keeps the same-scope retry
        as :attr:`cleanup_handle`, where a later ``stop(delete=True)``
        reports it instead of doing nothing.
        """
        if self._state in ("stopped", "cleanup_pending"):
            if delete and self._state == "cleanup_pending":
                raise InvalidStateError(
                    "cleanup already pending; retry it with this runtime's cleanup_handle"
                )
            return
        cleanup = (
            CleanupHandle(
                self._client,
                self._template_name,
                self._template_ref.value,
                self.binding_id,
                self._generation,
                used=self._used,
            )
            if delete
            else None
        )
        try:
            try:
                if hasattr(self._adapter, "close"):
                    await self._adapter.close()
            except Exception as error:  # noqa: BLE001 - a failed close must not skip the DELETE
                # The adapter's teardown failed; the stop continues — the DELETE
                # below still runs, so a close defect cannot leave a binding alive.
                _LOGGER.warning("adapter close failed during stop: %s", error)
            finally:
                # Stopped whatever the DELETE ends in: this client is closed and
                # must never be used again (a later invoke gets InvalidStateError).
                self._state = "stopped"
                await self._http_client.aclose()
        except asyncio.CancelledError:
            # The teardown was cancelled before the deletion could run: the
            # runtime must not sit at a silent 'stopped' with the binding left
            # behind — the cleanup stays retryable through the handle.
            if cleanup is not None:
                self._cleanup_handle = cleanup
                self._state = "cleanup_pending"
            raise
        if cleanup is None:
            return
        self._cleanup_handle = cleanup
        try:
            await cleanup.retry()
        except CleanupPendingError:
            # Not confirmed: the server still holds the record at this
            # runtime's generation, or a used runtime never read a generation
            # to delete by. The handle owns any later retry.
            self._state = "cleanup_pending"
            raise
        except (TransportError, UnavailableError, OutcomeUnknownError) as error:
            # The deletion is not confirmed: the generation could not be read,
            # the DELETE was not delivered, or the outcome is unknown. The
            # runtime stays closed; the handle owns the retry on the same scope.
            self._state = "cleanup_pending"
            raise _cleanup_pending(cleanup, error) from error
        except asyncio.CancelledError:
            # The deletion was cut off mid-flight: its outcome is unknown, so
            # the runtime reports a pending cleanup with the handle instead of
            # a stopped state that would silently swallow a later stop().
            self._state = "cleanup_pending"
            raise
        self._cleanup_handle = None

    @property
    def events(self) -> tuple[Event, ...]:
        """The newest events observed on this runtime, in order (at most ``max_events``)."""
        return tuple(self._events)

    # ------------------------------------------------------------ internals

    def _require_active(self) -> None:
        if self._state in ("stopped", "failed", "cleanup_pending"):
            raise InvalidStateError(f"runtime is {self._state}")

    @property
    def _needs_generation(self) -> bool:
        """Whether the generation of the binding this runtime used is still unread."""
        return self._reads_generation and self._generation is None

    async def _pin_generation_before_send(self) -> None:
        """Pin ``_generation`` before the first send; best effort, like the metadata lookup."""
        # A preset id names a record that exists before the first send: read it
        # here, so a rebuild landing inside that response no longer reads as
        # this runtime's. Only the first send's read is sound — a later one
        # reads a record the first send may already have had rebuilt under it,
        # and a preset id whose first read failed keeps an unread generation:
        # its deletion fails closed rather than adopting the current record.
        # A minted id cannot be read any earlier — the send itself creates it.
        if not (self._needs_generation and self._preset_id and not self._used):
            return
        try:
            await self.refresh_status()
        except Exception as error:  # noqa: BLE001 - the send must not fail on the lookup
            _LOGGER.warning("binding lookup before the send failed: %s", error)

    async def _lookup_generation(self) -> None:
        """Read the record to fix ``_generation``; best effort, like the metadata lookup."""
        # shortcut: only a minted id adopts here — the send itself created the
        # record, so the read after it is the best proof available (a rebuild
        # landing inside that response is the disclosed uuid4 window; closing
        # it needs the generation on the data-plane response). A preset id
        # never adopts after its send: the current record cannot prove it is
        # the one the send used, so the lookup is skipped and the deletion
        # fails closed.
        if self._used and self._preset_id:
            return
        try:
            await self.refresh_status()
        except Exception as error:  # noqa: BLE001 - diagnostics must never mask the business result
            # Not disabled: the next use reads again, and a stop with the
            # generation still unread fails closed instead of deleting by the
            # current record.
            _LOGGER.warning("binding lookup failed: %s", error)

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
