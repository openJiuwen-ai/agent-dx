"""AgentV2Client: a typed boundary over the Agent v2 management API.

One client owns one :class:`~httpx.AsyncClient`. Requests are never replayed:
failures before the request is sent (connection setup) raise retry-safe
:class:`TransportError`; any failure after it was sent — timeouts, mid-flight
connection breaks — raises :class:`OutcomeUnknownError` for writes (may be
committed; never replay blind) and :class:`UnavailableError` for reads, and
every non-success response is mapped through the error envelope.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any, AsyncIterator, Mapping, Sequence

import httpx

from .config import ConnectionConfig
from .encoding import encode_segment
from .errors import (
    AdxRunError,
    ConflictError,
    OutcomeUnknownError,
    PlanValidationError,
    PrewarmFailedError,
    RevisionConflictError,
    TransportError,
    UnavailableError,
    error_from_response,
)
from .models import AliasConfig, AliasRule, AliasSnapshot, TemplateDraft, TemplateRef, VersionWeight
from .validation import validate_alias_name, validate_identifier, validate_port

DEFAULT_PAGE_SIZE = 50
MAX_PAGE_SIZE = 100
PROTOCOLS = ("http", "ws", "ssh")

_MANAGEMENT_PREFIX = ("api", "agent", "v2")


def _route(*segments: str) -> str:
    """Build a management path with validated, encoded segments."""
    encoded: list[str] = []
    for segment in segments:
        if not isinstance(segment, str):
            raise PlanValidationError("path segments must be strings")
        validate_identifier(segment, "path segment")
        if segment in (".", ".."):
            raise PlanValidationError("path segments cannot be '.' or '..'")
        encoded.append(encode_segment(segment))
    return "/" + "/".join(encoded)


def _ref_kind(reference: TemplateRef) -> str:
    return "versions" if reference.kind == "version" else "aliases"


def _as_template_ref(reference: str | TemplateRef, template: str = "") -> TemplateRef:
    if isinstance(reference, TemplateRef):
        return reference
    return TemplateRef.parse(template, reference)


def _bindings_route(template: str, template_ref: TemplateRef, binding_id: str) -> str:
    return _route(
        *_MANAGEMENT_PREFIX,
        "templates",
        template,
        _ref_kind(template_ref),
        template_ref.value,
        "bindings",
        binding_id,
    )


def _inner(value: Any, key: str, label: str) -> dict[str, Any]:
    if not isinstance(value, dict) or not isinstance(value.get(key), dict):
        raise PlanValidationError(f"server returned an invalid {label}")
    return value[key]


def _version_weight(item: VersionWeight | tuple[str, int]) -> VersionWeight:
    if isinstance(item, VersionWeight):
        return item
    if isinstance(item, tuple) and len(item) == 2:
        if isinstance(item[0], str) and isinstance(item[1], int):
            return VersionWeight(version=item[0], weight=item[1])
    raise PlanValidationError("alias versions must be VersionWeight objects or (version, weight) tuples")


def _validate_trace_id(trace_id: str) -> None:
    if not isinstance(trace_id, str):
        raise PlanValidationError("trace id must be a string")
    # The gateway accepts visible ASCII only and answers anything else with 400.
    if (
        not trace_id.strip()
        or len(trace_id.encode("utf-8")) > 512
        or not all(" " <= character <= "~" for character in trace_id)
    ):
        raise PlanValidationError(
            "trace id must be nonempty ASCII, at most 512 bytes and contain no control characters"
        )


class AgentV2Client:
    """The Agent v2 management-plane client."""

    def __init__(self, config: ConnectionConfig, *, transport: httpx.AsyncBaseTransport | None = None) -> None:
        self._config = config
        self._client = config.build_client(transport=transport)

    async def __aenter__(self) -> "AgentV2Client":
        return self

    async def __aexit__(self, *_unused: object) -> None:
        await self.close()

    async def close(self) -> None:
        await self._client.aclose()

    @property
    def config(self) -> ConnectionConfig:
        """The connection settings this client was built from."""
        return self._config

    # ------------------------------------------------------------ requests

    async def _request(
        self,
        method: str,
        path: str,
        *,
        json_body: Any | None = None,
        params: dict[str, Any] | None = None,
        trace_id: str | None = None,
        write: bool = False,
        extra_headers: dict[str, str] | None = None,
    ) -> Any:
        headers: dict[str, str] = {}
        if self._config.token:
            headers["X-ADX-AUTH"] = f"Bearer {self._config.token}"
        if trace_id is not None:
            _validate_trace_id(trace_id)
            headers["x-trace-id"] = trace_id
        if extra_headers:
            headers.update(extra_headers)
        try:
            response = await self._client.request(
                method, path, json=json_body, params=params, headers=headers
            )
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout) as error:
            # Nothing was sent: a pool timeout is raised while still waiting
            # for a connection, on reads and writes alike.
            raise TransportError(f"connection to the gateway failed: {error}") from error
        except httpx.TimeoutException as error:
            if write:
                raise OutcomeUnknownError(f"request timed out: {error}") from error
            raise UnavailableError(f"request timed out: {error}") from error
        except (httpx.TransportError, httpx.DecodingError) as error:
            # The request was already sent (mid-body write, response read,
            # protocol break, broken content encoding); the server may have
            # processed it. DecodingError rides under RequestError, not
            # TransportError, and is a read failure the same way.
            if write:
                raise OutcomeUnknownError(f"request failed after being sent: {error}") from error
            raise UnavailableError(f"request failed after being sent: {error}") from error
        trace = response.headers.get("x-trace-id")
        if response.status_code >= 400:
            raise error_from_response(
                response.status_code,
                response.content,
                trace_id=trace,
                token=self._config.token,
            )
        try:
            return response.json()
        except ValueError as error:
            if write:
                raise OutcomeUnknownError("server returned a non-JSON success body") from error
            raise UnavailableError("server returned a non-JSON success body") from error

    # ----------------------------------------------------------- templates

    async def publish_template(
        self,
        draft: TemplateDraft,
        *,
        idempotency_key: str | None = None,
        trace_id: str | None = None,
    ) -> dict[str, Any]:
        """Publish one immutable template version (fail-closed local validation first)."""
        draft.validate()
        extra_headers: dict[str, str] | None = None
        if idempotency_key is not None:
            validate_identifier(idempotency_key, "publication idempotency key")
            extra_headers = {"idempotency-key": idempotency_key}
        value = await self._request(
            "POST",
            _route(*_MANAGEMENT_PREFIX, "templates"),
            json_body=draft.to_json(),
            trace_id=trace_id,
            write=True,
            extra_headers=extra_headers,
        )
        return _inner(value, "template", "publish response")

    async def get_template(
        self, name: str, version: str, *, trace_id: str | None = None
    ) -> dict[str, Any]:
        """Read one template version view, including Golden preparation state."""
        value = await self._request(
            "GET",
            _route(*_MANAGEMENT_PREFIX, "templates", name, "versions", version),
            trace_id=trace_id,
        )
        return _inner(value, "template", "template response")

    async def wait_prewarm_ready(
        self,
        name: str,
        version: str,
        *,
        timeout_seconds: float = 900.0,
        poll_interval_seconds: float = 2.0,
        trace_id: str | None = None,
    ) -> dict[str, Any]:
        """Poll a published template until Golden preparation reaches a terminal state."""
        deadline = time.monotonic() + timeout_seconds
        while True:
            template = await self.get_template(name, version, trace_id=trace_id)
            state = template.get("snapshot_preparation")
            status = state.get("status") if isinstance(state, dict) else None
            if status == "ready":
                return template
            if status == "failed":
                reason = state.get("reason") if isinstance(state, dict) else None
                raise PrewarmFailedError(
                    f"Golden preparation failed for template {name}:{version}",
                    reason=reason or "",
                    template=template,
                )
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f"Golden preparation for template {name}:{version} did not finish "
                    f"within {timeout_seconds} seconds (status {status!r})"
                )
            await asyncio.sleep(poll_interval_seconds)

    async def retire_prewarm(self, snapshot_id: str, *, trace_id: str | None = None) -> None:
        """Retire one Golden snapshot; holders are rejected with a conflict."""
        await self._request(
            "DELETE",
            _route(*_MANAGEMENT_PREFIX, "prewarm-artifacts", snapshot_id),
            trace_id=trace_id,
            write=True,
        )

    # ------------------------------------------------------------- aliases

    async def get_alias(
        self, template: str, alias: str, *, trace_id: str | None = None
    ) -> AliasSnapshot:
        """Read one alias snapshot: weights plus the CAS revision."""
        value = await self._request(
            "GET",
            _route(*_MANAGEMENT_PREFIX, "templates", template, "aliases", alias),
            trace_id=trace_id,
        )
        return AliasSnapshot.from_json(_inner(value, "alias", "alias response"))

    async def put_alias(
        self,
        template: str,
        alias: str,
        *,
        seed: str,
        versions: Sequence[VersionWeight | tuple[str, int]],
        expected_revision: str | None = None,
        trace_id: str | None = None,
        rules: Sequence[AliasRule] | None = None,
        service_pool: Mapping[str, Any] | None = None,
        operation_id: str | None = None,
    ) -> AliasSnapshot:
        """Create or update an alias with compare-and-set on ``expected_revision``.

        CAS conflict (only when a revision was given) →
        :class:`RevisionConflictError` carrying the observed revision. Another
        409 — the create on an existing alias, a service-pool capacity limit —
        surfaces as the plain :class:`ConflictError` the server answered: a
        revision that did not move is not a compare-and-set failure.

        ``rules`` is tri-state like the wire body: ``None`` (default) omits
        the field, so the server keeps the existing rules — and rejects the
        update if that would erase some; an empty sequence sends ``[]``, the
        explicit clear; otherwise the given rules replace the old ones.

        ``service_pool`` is the shared-service policy of the alias (the
        server's ``ServicePoolPolicy`` JSON, validated there). Updating an
        alias that has one also needs ``operation_id``, the id the server
        deduplicates that update under.
        """
        entries = [_version_weight(item) for item in versions]
        rule_entries = tuple(rules) if rules is not None else None
        AliasConfig(seed=seed, versions=entries, rules=rule_entries or ()).validate()
        validate_identifier(template, "template")
        validate_alias_name(alias)
        body: dict[str, Any] = {"seed": seed, "versions": [entry.to_json() for entry in entries]}
        if rule_entries is not None:
            body["rules"] = [rule.to_json() for rule in rule_entries]
        if service_pool is not None:
            body["service_pool"] = dict(service_pool)
        if operation_id is not None:
            validate_identifier(operation_id, "operation_id")
            body["operation_id"] = operation_id
        if expected_revision is not None:
            body["expected_revision"] = expected_revision
        try:
            value = await self._request(
                "PUT",
                _route(*_MANAGEMENT_PREFIX, "templates", template, "aliases", alias),
                json_body=body,
                trace_id=trace_id,
                write=True,
            )
        except ConflictError as error:
            if expected_revision is None:
                raise
            current = await self._current_revision(template, alias, trace_id=trace_id)
            if current is None or current == expected_revision:
                # The re-read failed (the original 409 stands, unattributed),
                # or the revision is still the one compared against: the
                # server refused the update for another reason (a capacity
                # limit, an operation-id reuse), not a moved revision.
                raise
            raise RevisionConflictError(
                f"alias {template}:{alias} changed on the server",
                current_revision=current,
                status=error.status,
                trace_id=error.trace_id,
                raw_body=error.raw_body,
            ) from error
        return AliasSnapshot.from_json(_inner(value, "alias", "alias response"))

    async def _current_revision(self, template: str, alias: str, *, trace_id: str | None) -> str | None:
        try:
            snapshot = await self.get_alias(template, alias, trace_id=trace_id)
        except AdxRunError:
            # The re-read is best effort: a failed read must not swallow the
            # original 409 — the caller keeps it instead of a misattributed
            # revision conflict.
            return None
        return snapshot.revision

    # ------------------------------------------------------------ bindings

    async def list_bindings(
        self,
        template: str,
        reference: str | TemplateRef,
        *,
        page_size: int = DEFAULT_PAGE_SIZE,
        page_token: str | None = None,
        trace_id: str | None = None,
    ) -> dict[str, Any]:
        """Read one page of binding metadata (product metadata only, no health)."""
        if not isinstance(page_size, int) or isinstance(page_size, bool) or not 1 <= page_size <= MAX_PAGE_SIZE:
            raise PlanValidationError(f"page_size must be between 1 and {MAX_PAGE_SIZE}")
        template_ref = _as_template_ref(reference, template)
        params: dict[str, Any] = {"page_size": page_size}
        if page_token is not None:
            params["page_token"] = page_token
        value = await self._request(
            "GET",
            _route(
                *_MANAGEMENT_PREFIX,
                "templates",
                template,
                _ref_kind(template_ref),
                template_ref.value,
                "bindings",
            ),
            params=params,
            trace_id=trace_id,
        )
        if not isinstance(value, dict) or not isinstance(value.get("bindings"), list):
            raise PlanValidationError("server returned an invalid binding page")
        return value

    async def iter_bindings(
        self,
        template: str,
        reference: str | TemplateRef,
        *,
        page_size: int = DEFAULT_PAGE_SIZE,
        trace_id: str | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        """Iterate every binding page by page; the page token chain is opaque."""
        page_token: str | None = None
        while True:
            page = await self.list_bindings(
                template,
                reference,
                page_size=page_size,
                page_token=page_token,
                trace_id=trace_id,
            )
            for binding in page["bindings"]:
                yield binding
            page_token = page.get("next_page_token")
            if not page_token:
                return

    async def get_binding(
        self,
        template: str,
        reference: str | TemplateRef,
        binding_id: str,
        *,
        trace_id: str | None = None,
    ) -> dict[str, Any]:
        """Read one binding record by scope."""
        template_ref = _as_template_ref(reference, template)
        value = await self._request(
            "GET",
            _bindings_route(template, template_ref, binding_id),
            trace_id=trace_id,
        )
        return _inner(value, "binding", "binding response")

    async def delete_binding(
        self,
        template: str,
        reference: str | TemplateRef,
        binding_id: str,
        *,
        expected_generation: str | None = None,
        trace_id: str | None = None,
    ) -> None:
        """Delete one binding; an unknown outcome keeps the server-side record.

        ``expected_generation`` makes the deletion conditional: the server
        answers 409 and deletes nothing unless the record has that generation.
        """
        template_ref = _as_template_ref(reference, template)
        params: dict[str, Any] | None = None
        if expected_generation is not None:
            validate_identifier(expected_generation, "expected_generation")
            params = {"expected_generation": expected_generation}
        await self._request(
            "DELETE",
            _bindings_route(template, template_ref, binding_id),
            params=params,
            trace_id=trace_id,
            write=True,
        )

    async def resolve(
        self,
        template: str,
        reference: str | TemplateRef,
        binding_id: str,
        *,
        protocol: str,
        port: int | None = None,
        bypass_cache: bool = False,
        trace_id: str | None = None,
    ) -> dict[str, Any]:
        """Resolve one binding scope to ``{"environment_id", "port", "protocol"}``.

        This request triggers activation (it is the read path with side
        effects). Only call it when activation is intended; ``plan()`` and
        ``doctor()`` never do.

        An :class:`OutcomeUnknownError` means the activation may already be
        under way: read the binding back (:meth:`get_binding`, its ``current``
        and ``phase``) before resolving the same scope again.
        """
        if protocol not in PROTOCOLS:
            raise PlanValidationError(f"protocol must be one of: {', '.join(PROTOCOLS)}")
        if port is not None:
            validate_port(port)
        template_ref = _as_template_ref(reference, template)
        body: dict[str, Any] = {"protocol": protocol, "bypasscache": bypass_cache}
        if port is not None:
            body["port"] = port
        value = await self._request(
            "POST",
            f"{_bindings_route(template, template_ref, binding_id)}/resolve",
            json_body=body,
            trace_id=trace_id,
            write=True,
        )
        if not isinstance(value, dict) or "environment_id" not in value:
            raise PlanValidationError("server returned an invalid resolve response")
        return value
