"""Facade-level configuration: RunConfig, RunPlan, DoctorReport.

The platform mirror types (TemplateDraft, TemplateRef, ...) live in
``models.py``; this module holds the facade's own vocabulary — the plan
inputs, the plan artifact and the doctor report.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping

from .adapters import AdapterRegistry, AdapterRequest, HarnessAdapter, default_registry
from .encoding import validate_business_path
from .errors import PlanValidationError, UnsupportedCapabilityError
from .models import TemplateDraft, TemplateRef
from .validation import validate_binding_against_template, validate_identifier, validate_parameters

#: Default response body budget: 4 MiB, mirroring Fabric's max_response_bytes.
DEFAULT_MAX_RESPONSE_BYTES = 4 * 1024 * 1024
#: Default event budget for one invocation.
DEFAULT_MAX_EVENTS = 10000


@dataclass(frozen=True)
class BindingOptions:
    """How the SDK pins the logical binding identity.

    ``parameters`` are first-flight only (sent until the binding exists) and
    the server persists them in **plaintext** (platform status quo); business
    credentials belong in the per-request ``Authorization`` header.
    """

    binding_id: str | None = None
    parameters: Mapping[str, str] = field(default_factory=dict)
    #: M2: explicit activation. M1 rejects ``True`` fail-closed.
    warmup: bool | None = None


@dataclass(frozen=True)
class HarnessConfig:
    """Which adapter to use and its wiring.

    ``name`` selects a registry entry (``http_sse`` by default); ``path``
    overrides the adapter's business path (e.g. ``/v1/chat/completions``).
    """

    name: str = "http_sse"
    path: str | None = None


@dataclass(frozen=True)
class RuntimeOptions:
    """Per-invocation budgets.

    ``timeout_seconds`` is one absolute deadline up to the response headers;
    an established stream is never cut.
    """

    timeout_seconds: float = 60.0
    max_response_bytes: int = DEFAULT_MAX_RESPONSE_BYTES
    max_events: int = DEFAULT_MAX_EVENTS
    #: Enrich RunResult.ids with binding_generation/resolved_version via one
    #: binding GET; the environment layer stays hidden (refresh_status()
    #: remains the diagnostic escape hatch).
    collect_metadata: bool = False


@dataclass(frozen=True)
class RunConfig:
    """One declarative invocation plan: template, binding, adapter, budgets."""

    template: TemplateRef | TemplateDraft
    binding: BindingOptions = field(default_factory=BindingOptions)
    adapter: HarnessConfig = field(default_factory=HarnessConfig)
    runtime: RuntimeOptions = field(default_factory=RuntimeOptions)
    port: int | None = None

    def validate(self, registry: AdapterRegistry | None = None) -> None:
        """Full local validation: fail-closed, zero network calls."""
        if self.template is None:
            raise PlanValidationError("RunConfig.template is required")
        if not isinstance(self.template, (TemplateRef, TemplateDraft)):
            raise PlanValidationError("RunConfig.template must be TemplateRef or TemplateDraft")
        if isinstance(self.template, TemplateDraft):
            self.template.validate()
        else:
            self.template.validate()
        if self.binding.warmup:
            raise UnsupportedCapabilityError(
                "warmup=True requires the M2 explicit-activation endpoint (#168 P0); "
                "resolve-based warmup is not exposed in M1"
            )
        validate_parameters(dict(self.binding.parameters))
        if self.binding.binding_id is not None:
            validate_identifier(self.binding.binding_id, "binding_id")
        if isinstance(self.template, TemplateDraft) and self.binding.parameters:
            validate_binding_against_template(self.template, dict(self.binding.parameters))
        if self.runtime.timeout_seconds <= 0:
            raise PlanValidationError("timeout_seconds must be positive")
        if self.runtime.max_response_bytes <= 0 or self.runtime.max_events <= 0:
            raise PlanValidationError("response/event budgets must be positive")
        if self.port is not None and not 1 <= self.port <= 65535:
            raise PlanValidationError("port must be between 1 and 65535")
        # The transport would reject these on the wire; rejecting here is
        # still before any request (``run()`` publishes a draft only after this).
        validate_business_path(self.adapter.path or "/")
        resolved = (registry or default_registry()).create(self.adapter.name)
        resolved.validate_request(self._probe_request())

    def template_ref(self) -> TemplateRef | None:
        return self.template if isinstance(self.template, TemplateRef) else None

    def _probe_request(self) -> AdapterRequest:
        """A shape-only request so adapters can validate their input contract."""
        input_guess: object = None
        if self.adapter.name == "openai_chat":
            input_guess = {"messages": []}
        elif self.adapter.name == "openai_responses":
            input_guess = {"input": ""}
        elif self.adapter.name == "acp":
            input_guess = {"prompt": ""}
        return AdapterRequest(input=input_guess, path=self.adapter.path or "/")


@dataclass(frozen=True)
class RunPlan:
    """The validated intent of one run, produced by :meth:`AdxRun.plan`.

    Computed with zero requests: the URN and parameters here are the exact
    bytes the data-plane request would carry.
    """

    template_ref: TemplateRef | TemplateDraft
    binding: BindingOptions
    adapter: HarnessConfig
    runtime: RuntimeOptions
    capabilities: Any
    adapter_instance: HarnessAdapter
    warnings: tuple[str, ...] = ()


@dataclass(frozen=True)
class DoctorCheck:
    """One doctor probe: name, status and detail."""

    name: str
    status: str  # "ok" | "degraded" | "failed"
    detail: str = ""


@dataclass(frozen=True)
class DoctorReport:
    """The result of a read-only preflight check."""

    status: str  # "ok" | "degraded" | "failed"
    checks: tuple[DoctorCheck, ...] = ()

    @property
    def ok(self) -> bool:
        return self.status == "ok"
