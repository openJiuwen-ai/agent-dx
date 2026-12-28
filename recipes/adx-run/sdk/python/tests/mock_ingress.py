"""An in-memory mock adx-run-ingress for contract-level integration tests.

Implements the observable server behavior the SDK is contractually bound to:
management endpoints (template publish with idempotency, alias CAS, binding
list/get/delete/resolve) and the data plane (``/agent/http`` target routing,
binding first-flight creation, ``X-ADX-Binding-Id`` echo, platform error
envelopes). Business responses are scripted per test.
"""

from __future__ import annotations

import inspect
import json
import re
from typing import Any, Callable
from urllib.parse import parse_qsl, unquote

import httpx

TOKEN = "tenant-token-abcdef0123456789"


def envelope(kind: str, message: Any = None, status: int = 503) -> bytes:
    """The gateway's error body: a unit error kind (``not_found``) carries no message."""
    error = {"kind": kind} if message is None else {"kind": kind, "message": message}
    return json.dumps({"code": status, "message": "outer", "error": error}).encode("utf-8")


def parse_first_flight(header: str) -> dict[str, str]:
    """``X-ADX-Parameters`` decoded with the standard library, independently of the SDK.

    ``key=value`` pairs, strict ``%XX`` escapes, ``+`` as a space, UTF-8. The
    mock only decodes the header: the rules on names and values stay with the
    server and are not copied here.
    """
    if re.search(r"%(?![0-9A-Fa-f]{2})", header):
        raise ValueError("malformed parameters")
    try:
        pairs = parse_qsl(header, keep_blank_values=True, strict_parsing=True, encoding="utf-8", errors="strict")
    except ValueError:  # a malformed pair or UTF-8 sequence
        raise ValueError("malformed parameters") from None
    return dict(pairs)


class MockIngress:
    """One shared transport handler covering both planes."""

    def __init__(self, *, token: str = TOKEN):
        self.token = token
        self.templates: dict[tuple[str, str], dict[str, Any]] = {}
        self.next_version: dict[str, int] = {}
        self.publications: dict[str, dict[str, Any]] = {}
        self.aliases: dict[tuple[str, str], dict[str, Any]] = {}
        self.alias_revision: dict[tuple[str, str], int] = {}
        self.bindings: dict[tuple[str, str, str, str], dict[str, Any]] = {}
        self.binding_seq = 0
        self.deleted_scopes: set[tuple[str, str, str, str]] = set()
        #: (template, reference, binding_id) -> business responder
        self.business: dict[tuple[str, str, str], Callable[[httpx.Request], httpx.Response]] = {}
        self.requests: list[httpx.Request] = []
        self.data_plane_requests: list[httpx.Request] = []

    # ------------------------------------------------------------ plumbing

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handle)

    @staticmethod
    def default_business(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"ok": True})

    async def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        path = request.url.path
        if path.startswith("/api/agent/v2"):
            return self._management(request, path)
        if path.startswith("/agent/http") or path.startswith("/agent/ws"):
            return await self._data_plane(request)
        return httpx.Response(404, content=envelope("not_found", None, 404))

    # ------------------------------------------------------------ helpers

    def on_business(
        self,
        template: str,
        reference: str,
        binding_id: str | None,
        responder: Callable[[httpx.Request], httpx.Response],
    ) -> None:
        self.business[(template, reference, binding_id or "*")] = responder

    def binding_record(self, template: str, reference: str, binding_id: str) -> dict[str, Any] | None:
        for (tenant, tpl, ref, bid), record in self.bindings.items():
            if tpl == template and ref == reference and bid == binding_id:
                return record
        return None

    def _authorized(self, request: httpx.Request) -> bool:
        header = request.headers.get("x-adx-auth", "")
        secret = header[7:] if header.startswith("Bearer ") else header
        return secret == self.token

    @staticmethod
    def _error(status: int, kind: str, message: Any = None) -> httpx.Response:
        return httpx.Response(
            status,
            content=envelope(kind, message, status),
            headers={"x-trace-id": "trace-server"},
        )

    # ------------------------------------------------------------ management

    def _management(self, request: httpx.Request, path: str) -> httpx.Response:
        if not self._authorized(request):
            return httpx.Response(401, content=b"unauthorized")
        parts = [segment for segment in path.split("/") if segment]
        # ["api", "agent", "v2", ...]
        rest = parts[3:]
        method = request.method
        if rest == ["templates"] and method == "POST":
            return self._publish(request)
        if len(rest) >= 3 and rest[0] == "templates":
            return self._template_scope(request, method, rest)
        if len(rest) >= 2 and rest[0] == "prewarm-artifacts" and method == "DELETE":
            return httpx.Response(200, json={})
        return self._error(404, "not_found")

    def _publish(self, request: httpx.Request) -> httpx.Response:
        draft = json.loads(request.content)
        name = draft.get("name", "")
        if "version" in draft or "prewarm_recipe" in draft:
            return self._error(400, "invalid", "draft carries server fields")
        key = request.headers.get("idempotency-key")
        if key is not None and key in self.publications:
            previous = self.publications[key]
            if previous.get("draft") != draft:
                return self._error(409, "conflict", "idempotency key reused for another draft")
            return httpx.Response(200, json={"template": previous["template"]})
        version = str(self.next_version.get(name, 0) + 1)
        self.next_version[name] = int(version)
        template = {**draft, "version": version}
        self.templates[(name, version)] = template
        if key is not None:
            self.publications[key] = {"draft": draft, "template": template}
        return httpx.Response(200, json={"template": template})

    def _template_scope(self, request: httpx.Request, method: str, rest: list[str]) -> httpx.Response:
        name = rest[1]
        kind = rest[2] if len(rest) > 2 else ""
        reference = rest[3] if len(rest) > 3 else ""
        tail = rest[4:]
        if kind == "versions" and not tail and method == "GET":
            template = self.templates.get((name, reference))
            if template is None:
                return self._error(404, "not_found")
            return httpx.Response(200, json={"template": template})
        if kind == "aliases" and not tail and method == "GET":
            return self._alias_get(name, reference)
        if kind == "aliases" and not tail and method == "PUT":
            return self._alias_put(request, name, reference)
        if kind in ("versions", "aliases") and tail and tail[0] == "bindings":
            return self._bindings(request, method, name, kind, reference, tail[1:])
        return self._error(404, "not_found")

    def _alias_get(self, name: str, alias: str) -> httpx.Response:
        record = self.aliases.get((name, alias))
        if record is None:
            return self._error(404, "not_found")
        return httpx.Response(200, json={"alias": record})

    def _alias_put(self, request: httpx.Request, name: str, alias: str) -> httpx.Response:
        body = json.loads(request.content)
        expected = body.get("expected_revision")
        current = self.alias_revision.get((name, alias))
        existing = self.aliases.get((name, alias))
        if expected is not None and str(current) != expected:
            # A compare-and-set failure changes nothing server-side.
            return self._error(409, "conflict", "alias revision changed")
        # Server rule: an update that omits "rules" must not erase existing
        # rules; "rules": [] is the explicit clear.
        kept_rules = (existing["config"].get("rules", []) if existing else []) or []
        if "rules" not in body and kept_rules:
            return self._error(400, "invalid", "include rules or explicitly clear them with []")
        # Server rule: a service alias (its pool kept from the previous update
        # when the body omits one) is updated under an operation id.
        pool = body.get("service_pool") if "service_pool" in body else (existing or {}).get("service_pool")
        if pool is not None and body.get("operation_id") is None:
            return self._error(400, "invalid", "operation_id is required for a service alias update")
        revision = (current or 0) + 1
        record = {
            "config": {
                "tenant": "e2e",
                "template": name,
                "alias": alias,
                "seed": body.get("seed", ""),
                "rules": body["rules"] if "rules" in body else kept_rules,
                "versions": body.get("versions", []),
            },
            "revision": str(revision),
        }
        if pool is not None:
            record["service_pool"] = pool
        self.aliases[(name, alias)] = record
        self.alias_revision[(name, alias)] = revision
        return httpx.Response(200, json={"alias": record})

    def _bindings(
        self,
        request: httpx.Request,
        method: str,
        name: str,
        kind: str,
        reference: str,
        tail: list[str],
    ) -> httpx.Response:
        if kind == "aliases" and not self.aliases.get((name, reference)):
            return self._error(404, "not_found")
        if kind == "versions" and not self.templates.get((name, reference)):
            return self._error(404, "not_found")
        if not tail and method == "GET":
            items = [
                record
                for (tenant, tpl, ref, bid), record in sorted(self.bindings.items())
                if tpl == name and ref == reference
            ]
            return httpx.Response(200, json={"bindings": items, "next_page_token": None})
        if len(tail) == 1 and method == "GET":
            record = self.binding_record(name, reference, tail[0])
            if record is None:
                return self._error(404, "not_found")
            return httpx.Response(200, json={"binding": record})
        if len(tail) == 1 and method == "DELETE":
            scope = ("e2e", name, reference, tail[0])
            record = self.bindings.get(scope)
            expected = request.url.params.get("expected_generation")
            if record is None:
                # Like the server: a conditional DELETE on a missing record
                # conflicts; only the plain DELETE answers 404.
                if expected is not None:
                    return self._error(409, "conflict", "binding missing")
                return self._error(404, "not_found")
            if expected is not None and record["generation"] != expected:
                # The generation changed: the newer binding is kept.
                return self._error(409, "conflict", "binding lifecycle changed")
            self.bindings[scope]["phase"] = "deleting"
            self.bindings.pop(scope)
            self.deleted_scopes.add(scope)
            return httpx.Response(200, json={"status": "deleted"})
        if len(tail) == 2 and tail[1] == "resolve" and method == "POST":
            body = json.loads(request.content)
            record = self.binding_record(name, reference, tail[0])
            if record is None:
                # Like the server, resolve activates: a binding that does not
                # exist yet comes to exist (and be activated) by it.
                record = self._new_binding(name, reference, tail[0], {})
            return httpx.Response(
                200,
                json={
                    "environment_id": record["current"]["environment_id"],
                    "port": body.get("port") or 18092,
                    "protocol": body["protocol"],
                },
            )
        return self._error(404, "not_found")

    def _new_binding(self, name: str, reference: str, binding_id: str, parameters: dict) -> dict[str, Any]:
        """Create one active binding record, as activation does."""
        scope = ("e2e", name, reference, binding_id)
        self.bindings[scope] = {
            "scope": {
                "tenant": "e2e",
                "template": name,
                "template_ref": {"version": reference} if reference.isdigit() else {"alias": reference},
                "binding_id": binding_id,
            },
            "generation": f"adx-{binding_seq_for(scope)}",
            "current": {"version": reference, "environment_id": f"env-{binding_id}"},
            "phase": "active",
            "parameters": parameters,
        }
        return self.bindings[scope]

    # ------------------------------------------------------------ data plane

    async def _data_plane(self, request: httpx.Request) -> httpx.Response:
        self.data_plane_requests.append(request)
        if not self._authorized(request):
            return httpx.Response(401, content=b"unauthorized")
        target = request.url.params.get("target", "")
        parts = target.split(":")
        if len(parts) != 5 or parts[:3] != ["urn", "adx", "template"]:
            return self._error(400, "invalid", "bad target")
        name, reference = parts[3], parts[4]
        raw_binding = request.headers.get("x-adx-binding-id")
        parameters = request.headers.get("x-adx-parameters")
        if raw_binding is not None:
            # Decoded like the gateway does, independently of the SDK's codec:
            # one ASCII, percent-encoded identifier without whitespace.
            if not raw_binding.isascii() or any(character.isspace() or character == "," for character in raw_binding):
                return self._error(400, "invalid", "invalid Binding ID header")
            binding_id = unquote(raw_binding)
        else:
            self.binding_seq += 1
            binding_id = f"auto-{self.binding_seq:04d}"
        scope = ("e2e", name, reference, binding_id)
        if scope not in self.bindings:
            # First flight: the parameters are decoded, then persisted
            # with the new binding.
            try:
                parsed = parse_first_flight(parameters) if parameters else {}
            except ValueError:
                return self._error(400, "invalid", "invalid parameters")
            self._new_binding(name, reference, binding_id, parsed)
        # Business routing: exact binding or the default responder.
        responder = self.business.get((name, reference, binding_id)) or self.business.get(
            (name, reference, "*")
        )
        result = (responder or self.default_business)(request)
        if inspect.isawaitable(result):
            response = await result
        else:
            response = result
        response.headers["x-adx-binding-id"] = raw_binding or binding_id
        response.headers["x-trace-id"] = "trace-data"
        return response


_BINDING_SEQ: dict[tuple[str, str, str, str], int] = {}


def binding_seq_for(scope: tuple[str, str, str, str]) -> int:
    _BINDING_SEQ[scope] = _BINDING_SEQ.get(scope, len(_BINDING_SEQ)) + 1
    return _BINDING_SEQ[scope]
