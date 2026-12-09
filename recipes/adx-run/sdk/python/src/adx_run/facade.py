"""The AdxRun facade: plan, doctor, run, start_runtime, attach.

Reusable, no lifecycle of its own (mirrors Fabric's ``Fabric()``): one per
connection, many independent runs. Management namespaces (``templates`` /
``aliases`` / ``bindings``) and the ``low_level`` escape hatch hang off it.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import replace
from typing import Any, Mapping, Sequence

import httpx

from .adapters import AdapterRegistry, default_registry
from .client import AgentV2Client
from .config import ConnectionConfig
from .errors import NotFoundError, PlanValidationError
from .models import AliasRule, AliasSnapshot, TemplateDraft, TemplateRef
from .results import RunResult
from .run import DoctorCheck, DoctorReport, RunConfig, RunPlan
from .runtime import AgentRuntime
from .transport import validate_business_headers


class AdxRun:
    """The facade over one adx-run-ingress endpoint."""

    def __init__(
        self,
        config: ConnectionConfig,
        *,
        registry: AdapterRegistry | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._config = config
        self._registry = registry or default_registry()
        self._transport = transport
        self.low_level = AgentV2Client(config, transport=transport)
        self.templates = _TemplateNamespace(self.low_level)
        self.aliases = _AliasNamespace(self.low_level)
        self.bindings = _BindingNamespace(self.low_level)
        #: request_id -> binding id of a run whose outcome is still unresolved
        self._pending_outcomes: dict[str, str] = {}

    # ------------------------------------------------------------ planning

    def plan(self, config: RunConfig) -> RunPlan:
        """Validate one run locally; zero network requests (fail-closed)."""
        config.validate(self._registry)
        adapter = self._registry.create(config.adapter.name)
        return RunPlan(
            template_ref=config.template,
            binding=config.binding,
            adapter=config.adapter,
            runtime=config.runtime,
            capabilities=adapter.capabilities,
            adapter_instance=adapter,
        )

    async def doctor(
        self,
        config: RunConfig,
        *,
        binding_id: str | None = None,
        trace_id: str | None = None,
    ) -> DoctorReport:
        """Read-only preflight: connectivity, template, adapter fit, identity.

        Never resolves; never sends ``X-ADX-Parameters``.
        """
        checks: list[DoctorCheck] = []
        try:
            config.validate(self._registry)
            checks.append(DoctorCheck("local_validation", "ok"))
        except Exception as error:  # noqa: BLE001 - doctor reports, not raises
            checks.append(DoctorCheck("local_validation", "failed", str(error)))
            return DoctorReport("failed", tuple(checks))
        plan = self.plan(config)
        checks.append(DoctorCheck("adapter", "ok", plan.adapter.name))
        template_ref = config.template_ref()
        if template_ref is None:
            checks.append(
                DoctorCheck(
                    "template",
                    "degraded",
                    "TemplateDraft given: publish it before traffic; not checked remotely",
                )
            )
        else:
            checks.extend(await self._doctor_template(config, template_ref, plan, trace_id))
        if binding_id is not None:
            checks.append(await self._doctor_binding(config, template_ref, binding_id, trace_id))
        statuses = {check.status for check in checks}
        if "failed" in statuses:
            overall = "failed"
        elif "degraded" in statuses:
            overall = "degraded"
        else:
            overall = "ok"
        return DoctorReport(overall, tuple(checks))

    async def _doctor_template(
        self,
        config: RunConfig,
        template_ref: TemplateRef,
        plan: RunPlan,
        trace_id: str | None,
    ) -> list[DoctorCheck]:
        del config
        name = template_ref.name
        try:
            if template_ref.kind == "version":
                template = await self.low_level.get_template(name, template_ref.value, trace_id=trace_id)
            else:
                alias = await self.low_level.get_alias(name, template_ref.value, trace_id=trace_id)
                template = None
                del alias
        except NotFoundError:
            return [DoctorCheck("template", "failed", f"template {name}:{template_ref.value} not found")]
        except Exception as error:  # noqa: BLE001 - doctor reports per check
            return [DoctorCheck("template", "failed", str(error))]
        result: list[DoctorCheck] = [DoctorCheck("template", "ok")]
        if template is not None:
            preparation = template.get("snapshot_preparation")
            if isinstance(preparation, dict):
                status = preparation.get("status")
                if status == "ready":
                    result.append(DoctorCheck("golden", "ok", "prewarm ready"))
                elif status == "pending":
                    result.append(DoctorCheck("golden", "degraded", "preparation pending"))
                elif status == "failed":
                    result.append(
                        DoctorCheck("golden", "degraded", f"preparation failed: {preparation.get('reason')}")
                    )
            services = template.get("service")
            adapter_transports = plan.adapter_instance.capabilities.transports
            if isinstance(services, list) and services:
                protocols = {item.get("protocol") for item in services if isinstance(item, dict)}
                missing = [t for t in adapter_transports if t not in protocols]
                if missing:
                    result.append(
                        DoctorCheck(
                            "adapter_transport",
                            "degraded",
                            f"template declares {sorted(protocols)}, adapter needs {list(adapter_transports)}",
                        )
                    )
                else:
                    result.append(DoctorCheck("adapter_transport", "ok"))
        return result

    async def _doctor_binding(
        self,
        config: RunConfig,
        template_ref: TemplateRef | None,
        binding_id: str,
        trace_id: str | None,
    ) -> DoctorCheck:
        if template_ref is None:
            return DoctorCheck("binding", "degraded", "draft given; binding not checked")
        name = template_ref.name
        try:
            binding = await self.low_level.get_binding(
                name, template_ref.value, binding_id, trace_id=trace_id
            )
        except NotFoundError:
            return DoctorCheck("binding", "failed", f"binding {binding_id!r} not found")
        except Exception as error:  # noqa: BLE001 - per-check reporting
            return DoctorCheck("binding", "failed", str(error))
        persisted = binding.get("parameters")
        if config.binding.parameters and isinstance(persisted, dict):
            if dict(persisted) != dict(config.binding.parameters):
                return DoctorCheck(
                    "binding",
                    "degraded",
                    "existing binding pins different parameters; new ones will be ignored",
                )
        return DoctorCheck("binding", "ok")

    # ------------------------------------------------------------ execution

    async def run(
        self,
        config: RunConfig,
        *,
        input_value: object = None,
        request_id: str | None = None,
        parameters: Mapping[str, str] | None = None,
        headers: Mapping[str, str] | None = None,
        trace_id: str | None = None,
    ) -> RunResult:
        """One-shot invocation: plan, optional publish, invoke, release.

        The binding outlives the call; only the client transport is closed.
        ``parameters`` override the config's first flight; both given →
        fail-closed. A draft is published under a content-derived idempotency
        key, so a retried ``run()`` stays on the original template version;
        ``ids`` returns the binding id and, for a draft, that version.

        ``request_id`` names the operation across ``run()`` calls: after an
        ``outcome_unknown`` result, a ``run()`` with the same ``request_id``
        is the retry of that operation and continues on its original binding
        and template version. Giving that ``request_id`` another binding id
        is rejected before any request. Runs with other (or no) ``request_id``
        are independent calls with their own binding.
        """
        if request_id is not None:
            pending = self._pending_outcomes.get(request_id)
            if pending is not None:
                if config.binding.binding_id not in (None, pending):
                    raise PlanValidationError(
                        f"request_id {request_id!r} has an unresolved outcome on binding "
                        f"{pending!r}; retry on that binding or use another request_id"
                    )
                config = replace(config, binding=replace(config.binding, binding_id=pending))
        self.plan(config)
        # This call's headers reach the transport after the draft is published;
        # reject what the transport would reject while nothing was sent yet.
        validate_business_headers(headers or ())
        if parameters is not None:
            if config.binding.parameters:
                raise PlanValidationError(
                    "parameters given both in RunConfig.binding and run(); choose one"
                )
            binding = replace(config.binding, parameters=parameters or config.binding.parameters)
            config = replace(config, binding=binding)
            self.plan(config)
        published_version: str | None = None
        if isinstance(config.template, TemplateDraft):
            published_version = await self._publish_for_run(config.template, trace_id=trace_id)
            config = replace(
                config,
                template=TemplateRef.version(config.template.name, published_version),
            )
        runtime = await self.start_runtime(config)
        try:
            result = await runtime.invoke(input_value, request_id=request_id, headers=headers)
        finally:
            await runtime.stop(delete=False)
        if published_version is not None:
            # Return the scope actually used, so a retry can target it.
            result = replace(result, ids=replace(result.ids, resolved_version=published_version))
        # The unresolved outcome belongs to the operation: a later run() with
        # the same request_id continues on that binding; one that lands clears it.
        invocation_id = result.ids.invocation_id
        if result.status == "outcome_unknown" and result.ids.binding_id:
            self._pending_outcomes[invocation_id] = result.ids.binding_id
        elif result.ids.binding_id and self._pending_outcomes.get(invocation_id) == result.ids.binding_id:
            del self._pending_outcomes[invocation_id]
        return result

    async def start_runtime(
        self,
        config: RunConfig,
        *,
        binding_id: str | None = None,
        attach: bool = False,
        parameters: Mapping[str, str] | None = None,
        warmup: bool | None = None,
    ) -> AgentRuntime:
        """Start a multi-turn runtime over one binding identity.

        ``attach=True`` requires ``binding_id`` and rejects parameters (an
        existing binding ignores new ones).
        """
        from dataclasses import replace as _replace

        binding = config.binding
        if binding_id is not None:
            if config.binding.binding_id is not None and config.binding.binding_id != binding_id:
                raise PlanValidationError("binding_id given twice with different values")
            binding = _replace(binding, binding_id=binding_id)
        if parameters is not None:
            if config.binding.parameters:
                raise PlanValidationError("parameters given both in config and start_runtime()")
            binding = _replace(binding, parameters=parameters)
        if warmup is not None:
            binding = _replace(binding, warmup=warmup)
        config = _replace(config, binding=binding)
        self.plan(config)
        if isinstance(config.template, TemplateDraft):
            raise PlanValidationError(
                "start_runtime requires a published TemplateRef; use run() to publish"
            )
        http_client = config_runtime_client(config, self._config, transport=self._transport)
        return AgentRuntime(
            config,
            client=self.low_level,
            http_client=http_client,
            registry=self._registry,
            attach=attach,
        )

    async def attach(
        self,
        template: str | TemplateRef,
        binding_id: str,
        *,
        adapter: Any = None,
        port: int | None = None,
        timeout_seconds: float | None = None,
    ) -> AgentRuntime:
        """Re-attach to an existing binding: identity is the session handle.

        Equivalent to Fabric's session resume, but zero-cost: the server-side
        state under the binding id is durable. Parameters cannot be passed.
        """
        from .run import BindingOptions, HarnessConfig, RuntimeOptions

        template_ref = template if isinstance(template, TemplateRef) else _parse_target(str(template))
        harness = HarnessConfig(name=adapter) if isinstance(adapter, str) else adapter or HarnessConfig()
        runtime_options = (
            RuntimeOptions(timeout_seconds=timeout_seconds) if timeout_seconds is not None else RuntimeOptions()
        )
        from .run import RunConfig as _RunConfig

        config = _RunConfig(
            template=template_ref,
            binding=BindingOptions(binding_id=binding_id),
            adapter=harness,
            runtime=runtime_options,
            port=port,
        )
        return await self.start_runtime(config, attach=True)

    async def close(self) -> None:
        """Release the management client."""
        await self.low_level.close()

    # ------------------------------------------------------------ internals

    async def _publish_for_run(self, draft: TemplateDraft, *, trace_id: str | None) -> str:
        published = await self.low_level.publish_template(
            draft, idempotency_key=_publication_key(draft), trace_id=trace_id
        )
        version = published.get("version")
        if not isinstance(version, str):
            raise PlanValidationError("publish response has no version")
        return version


def config_runtime_client(
    config: RunConfig,
    connection: ConnectionConfig,
    *,
    transport: httpx.AsyncBaseTransport | None = None,
) -> httpx.AsyncClient:
    """Build the per-runtime HTTP client with the run's deadline budget."""
    from .config import CONNECT_TIMEOUT_SECONDS

    timeout = httpx.Timeout(
        config.runtime.timeout_seconds,
        connect=min(CONNECT_TIMEOUT_SECONDS, config.runtime.timeout_seconds),
        # No body read timeout: the deadline above ends at the response headers
        # and an established stream is never cut.
        read=None,
    )
    return httpx.AsyncClient(
        base_url=connection.endpoint,
        verify=connection.ca or True,
        timeout=timeout,
        follow_redirects=False,
        trust_env=False,
        transport=transport,
    )


class _TemplateNamespace:
    """``adx.templates``: publish, read, prewarm."""

    def __init__(self, client: AgentV2Client) -> None:
        self._client = client

    async def publish(self, draft: TemplateDraft, *, idempotency_key: str | None = None) -> dict[str, Any]:
        return await self._client.publish_template(draft, idempotency_key=idempotency_key)

    async def get(self, name: str, version: str) -> dict[str, Any]:
        return await self._client.get_template(name, version)

    async def wait_prewarm_ready(
        self, name: str, version: str, *, timeout_seconds: float = 900.0
    ) -> dict[str, Any]:
        return await self._client.wait_prewarm_ready(
            name, version, timeout_seconds=timeout_seconds, poll_interval_seconds=2.0
        )

    async def retire_prewarm(self, snapshot_id: str) -> None:
        await self._client.retire_prewarm(snapshot_id)


class _AliasNamespace:
    """``adx.aliases``: read, put (CAS)."""

    def __init__(self, client: AgentV2Client) -> None:
        self._client = client

    async def get(self, template: str, alias: str) -> AliasSnapshot:
        return await self._client.get_alias(template, alias)

    async def put(
        self,
        template: str,
        alias: str,
        *,
        seed: str,
        versions: Sequence[Any],
        expected_revision: str | None = None,
        rules: Sequence[AliasRule] | None = None,
    ) -> AliasSnapshot:
        """Read-modify-write under CAS; ``rules=None`` keeps, ``()`` clears."""
        return await self._client.put_alias(
            template,
            alias,
            seed=seed,
            versions=versions,
            expected_revision=expected_revision,
            rules=rules,
        )


class _BindingNamespace:
    """``adx.bindings``: list, get, delete, resolve."""

    def __init__(self, client: AgentV2Client) -> None:
        self._client = client

    async def get(self, template: str, reference: str | TemplateRef, binding_id: str) -> dict[str, Any]:
        return await self._client.get_binding(template, reference, binding_id)

    async def delete(self, template: str, reference: str | TemplateRef, binding_id: str) -> None:
        await self._client.delete_binding(template, reference, binding_id)

    async def list(
        self,
        template: str,
        reference: str | TemplateRef,
        *,
        page_size: int = 50,
    ) -> dict[str, Any]:
        return await self._client.list_bindings(
            template, reference, page_size=page_size
        )

    async def iter_all(
        self,
        template: str,
        reference: str | TemplateRef,
        *,
        page_size: int = 50,
    ):
        async for binding in self._client.iter_bindings(template, reference, page_size=page_size):
            yield binding

    async def resolve(
        self,
        template: str,
        reference: str | TemplateRef,
        binding_id: str,
        *,
        protocol: str,
        port: int | None = None,
        bypass_cache: bool = False,
    ) -> dict[str, Any]:
        """Resolve triggers activation: only for deliberate warmup/diagnostics."""
        return await self._client.resolve(
            template,
            reference,
            binding_id,
            protocol=protocol,
            port=port,
            bypass_cache=bypass_cache,
        )


def _publication_key(draft: TemplateDraft) -> str:
    """Content-derived publication idempotency key.

    The same draft always maps to the same key, so a retried ``run()`` — even
    after an unknown publish outcome — lands on the original template version
    instead of allocating another one: the version is part of the binding scope.
    """
    canonical = json.dumps(draft.to_json(), sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return f"sdk-{hashlib.sha256(canonical.encode('utf-8')).hexdigest()}"


def _parse_target(target: str) -> TemplateRef:
    """Parse ``name:reference`` into a TemplateRef (reference required)."""
    name, separator, reference = target.partition(":")
    if not separator:
        raise PlanValidationError(f"attach target {target!r} must be 'name:version' or 'name:alias'")
    return TemplateRef.parse(name, reference)
