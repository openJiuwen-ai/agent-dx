"""Pluggable harness adapter contract and registry.

An adapter normalizes one wire protocol and sees only the transport
primitives (``business_request`` / ``ws_connect``); auth, target encoding and
the binding guardrail stay below it. Capabilities are declarations, not
server guarantees; the adapter fails closed (a structured ``RunResult``,
never a silent degradation) when the assumption breaks.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import AsyncIterator, Callable

from ..errors import UnsupportedCapabilityError
from ..results import Event, RunResult


@dataclass(frozen=True)
class AdapterCapabilities:
    """What one adapter can do; every field defaults to "no"."""

    streaming: bool = False
    cancel: bool = False
    multi_turn_native: bool = False
    input_required: bool = False
    dynamic_overrides: bool = False
    artifacts: bool = False
    transports: tuple[str, ...] = ("http",)


@dataclass(frozen=True)
class AdapterRequest:
    """One invocation as seen by the adapter.

    Raw payload, request shaping (``path``/``query``/``headers``) and
    client-side correlation.
    """

    input: object
    path: str = "/"
    query: tuple[tuple[str, str | None], ...] = ()
    headers: tuple[tuple[str, str], ...] = ()
    request_id: str | None = None


class HarnessAdapter(ABC):
    """The adapter contract: one request in, one terminal result out."""

    name: str = "adapter"
    capabilities: AdapterCapabilities = AdapterCapabilities()

    @abstractmethod
    async def invoke(self, transport, request: AdapterRequest) -> RunResult:
        """Execute one request and return the terminal result."""

    async def stream(self, transport, request: AdapterRequest) -> AsyncIterator[Event]:
        """Yield normalized events; terminal result comes from ``invoke``.

        Default fails closed: subclasses override only when
        ``capabilities.streaming`` is true; the error surfaces on first
        ``__anext__``, never silently.
        """
        if not self.capabilities.streaming:
            raise UnsupportedCapabilityError(f"adapter {self.name!r} does not support streaming")
        # Reached only by a subclass that declares streaming but does not
        # override stream(); every built-in adapter overrides this method.
        yield  # pragma: no cover

    async def cancel(self, transport) -> None:
        """Cancel the in-flight invocation at the protocol level, if supported."""
        raise UnsupportedCapabilityError(f"adapter {self.name!r} does not support protocol-level cancel")

    def set_body_budget(self, budget: int) -> None:
        """Apply the run's response byte budget; adapters that read bodies override."""
        del budget

    def validate_request(self, request: AdapterRequest) -> None:
        """Adapter-side fail-closed request validation."""
        del request


class AdapterRegistry:
    """A name-indexed factory registry; the four built-ins are preinstalled."""

    def __init__(self) -> None:
        self._factories: dict[str, Callable[[], HarnessAdapter]] = {}
        self._aliases: dict[str, str] = {}

    def register(self, name: str, factory: Callable[[], HarnessAdapter], *aliases: str) -> None:
        self._factories[name] = factory
        for alias in aliases:
            self._aliases[alias] = name

    def create(self, name: str) -> HarnessAdapter:
        resolved = self._aliases.get(name, name)
        factory = self._factories.get(resolved)
        if factory is None:
            known = ", ".join(sorted(self._factories))
            raise UnsupportedCapabilityError(
                f"unknown adapter {name!r}; known adapters: {known}"
            )
        return factory()

    def names(self) -> tuple[str, ...]:
        return tuple(sorted(self._factories))


def default_registry() -> AdapterRegistry:
    """The registry with the built-in M1 adapters installed."""
    from .acp import AcpAdapter
    from .http_sse import HttpSseAdapter
    from .openai_chat import OpenAiChatAdapter
    from .openai_responses import OpenAiResponsesAdapter

    registry = AdapterRegistry()
    registry.register("http_sse", HttpSseAdapter, "http", "raw")
    registry.register("openai_chat", OpenAiChatAdapter, "openai")
    registry.register("openai_responses", OpenAiResponsesAdapter, "responses")
    registry.register("acp", AcpAdapter, "agent_client_protocol")
    return registry


async def drain_events(events: AsyncIterator[Event], *, limit: int) -> tuple[Event, ...]:
    """Collect events under a count budget; over budget fails closed."""
    collected: list[Event] = []
    try:
        async for event in events:
            collected.append(event)
            if len(collected) > limit:
                from ..errors import ResponseLimitExceededError

                raise ResponseLimitExceededError(f"event stream exceeded the {limit}-event budget")
    finally:
        # Every exit closes the source now (over budget, failure or cancel), so
        # the runtime's invocation slot and the response are not left to the GC.
        # An iterator without ``aclose`` (a bare AsyncIterator) owns nothing to close.
        aclose = getattr(events, "aclose", None)
        if aclose is not None:
            await aclose()
    return tuple(collected)
