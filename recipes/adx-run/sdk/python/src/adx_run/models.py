"""Dataclass mirrors of the public ``adx-agent-core`` types.

Write side is strict: unknown fields raise :class:`PlanValidationError`
(mirrors ``deny_unknown_fields``); ``to_json`` emits exactly the fields the
server would serialize, so bodies round-trip against the Rust types.
"""

from __future__ import annotations

import dataclasses
from dataclasses import dataclass, field
from typing import Any, Mapping

from .codec import (
    JsonCodec,
    _boolean,
    _enum,
    _integer,
    _integer_or_default,
    _nested,
    _nested_list,
    _optional_integer,
    _optional_string,
    _string,
    _string_or_default,
    _string_tuple,
)
from .errors import PlanValidationError
from .validation import (
    MAX_RULE_IDS,
    validate_absolute_path,
    validate_alias_name,
    validate_alias_rule_pattern,
    validate_create_options,
    validate_identifier,
    validate_lifecycle,
    validate_lifecycle_hook,
    validate_lifecycle_hooks,
    validate_mount_options,
    validate_relative_path,
    validate_template_ref,
    validate_template_draft,
    validate_volume_id,
    validate_volume_identifier,
)

PROTOCOLS = ("http", "ws", "ssh")
_MOUNT_OPTIONS = ("ro", "rw", "nosuid", "nodev", "noexec")


# ------------------------------------------------------------- core scalars


@dataclass(frozen=True)
class TemplateRef:
    """Template name plus a version (numeric) or alias (non-numeric) reference."""

    name: str
    kind: str  # "version" | "alias"
    value: str

    @classmethod
    def version(cls, name: str, value: str) -> "TemplateRef":
        return cls(name, "version", value)

    @classmethod
    def alias(cls, name: str, value: str) -> "TemplateRef":
        return cls(name, "alias", value)

    @classmethod
    def parse(cls, name: str, value: str) -> "TemplateRef":
        """Interpret one reference segment: all-ASCII digits mean a version."""
        if value and value.isascii() and value.isdigit():
            return cls.version(name, value)
        return cls.alias(name, value)

    def reference(self) -> str:
        """The reference segment (version number or alias name)."""
        return self.value

    def validate(self) -> None:
        validate_identifier(self.name, "template name")
        validate_template_ref(self.kind, self.value)

    @classmethod
    def from_json(cls, data: Any) -> "TemplateRef":
        raise PlanValidationError("template_ref requires a template name; use Scope.from_json")

    def to_json(self) -> dict[str, str]:
        return {self.kind: self.value}


@dataclass(frozen=True)
class Service(JsonCodec):
    """One declared service port of a template."""

    protocol: str  # "http" | "ws" | "ssh"
    port: int

    _JSON_FIELDS = (
        ("protocol", "protocol", (_enum(PROTOCOLS, ""), None, None)),
        ("port", "port", (_integer, None, None)),
    )


@dataclass(frozen=True)
class Resources(JsonCodec):
    """Scheduling requests with optional runtime limits."""

    cpu_millis: int
    memory_mib: int
    cpu_limit_millis: int | None = None
    memory_limit_mib: int | None = None

    _JSON_FIELDS = (
        ("cpu_millis", "cpu_millis", (_integer, None, None)),
        ("memory_mib", "memory_mib", (_integer, None, None)),
        ("cpu_limit_millis", "cpu_limit_millis", (_optional_integer, "if_none", None)),
        ("memory_limit_mib", "memory_limit_mib", (_optional_integer, "if_none", None)),
    )


@dataclass(frozen=True)
class CreateOptions(JsonCodec):
    """Ownership and permissions applied only when a source directory is created."""

    uid: int
    gid: int
    mode: str  # "0000" through "0777"

    _JSON_FIELDS = (
        ("uid", "uid", (_integer, None, None)),
        ("gid", "gid", (_integer, None, None)),
        ("mode", "mode", (_string, None, None)),
    )

    def validate(self) -> None:
        validate_create_options(self)


# ------------------------------------------------------------------- mounts


@dataclass(frozen=True)
class Mount:
    """One bind mount: an inline host path or a stable Volume reference."""

    target: str
    host_path: str = ""
    volume_id: str | None = None
    volume_uid: str | None = None
    options: tuple[str, ...] = ()
    create_if_missing: bool = False
    create_options: CreateOptions | None = None

    @classmethod
    def from_json(cls, data: Any) -> "Mount":
        if not isinstance(data, dict):
            raise PlanValidationError("mount must be a JSON object")
        if data.get("type", "bind") != "bind":
            raise PlanValidationError("mount.type must be 'bind'")
        create_options = data.get("create_options")
        return cls(
            target=_string(data, "target", "mount"),
            host_path=data.get("host_path") or "",
            volume_id=_optional_string(data, "volume_id", "mount"),
            volume_uid=_optional_string(data, "volume_uid", "mount"),
            options=_string_tuple(data, "options", "mount"),
            create_if_missing=_boolean()(data, "create_if_missing", "mount"),
            create_options=None if create_options is None else CreateOptions.from_json(create_options),
        )

    def to_json(self) -> dict[str, Any]:
        result: dict[str, Any] = {"type": "bind", "target": self.target, "options": list(self.options)}
        if self.host_path:
            result["host_path"] = self.host_path
        if self.volume_id is not None:
            result["volume_id"] = self.volume_id
        if self.volume_uid is not None:
            result["volume_uid"] = self.volume_uid
        if self.create_if_missing:
            result["create_if_missing"] = True
        if self.create_options is not None:
            result["create_options"] = self.create_options.to_json()
        return result

    def validate(self) -> None:
        """Syntax validation without parameters (publication-time semantics)."""
        from .validation import render_mount_host_path, render_template_string

        if self.volume_id is not None:
            validate_mount_options(list(self.options), self.target)
            validate_absolute_path(self.target)
            if self.create_options is not None:
                if not self.create_if_missing:
                    raise PlanValidationError("create_options requires create_if_missing")
                self.create_options.validate()
            if self.host_path or self.create_if_missing or self.create_options is not None:
                raise PlanValidationError("Volume reference cannot include inline source or initialization")
            validate_volume_id(render_template_string(self.volume_id, None))
            if self.volume_uid is not None:
                validate_volume_identifier(self.volume_uid)
            return
        if self.volume_uid is not None:
            raise PlanValidationError("volume_uid requires volume_id")
        if not isinstance(self.host_path, str):
            raise PlanValidationError("mount host_path must be a string")
        if len(self.host_path.encode("utf-8")) > 4096:
            raise PlanValidationError("mount path too long")
        validate_mount_options(list(self.options), self.target)
        validate_absolute_path(self.target)
        if self.create_options is not None:
            if not self.create_if_missing:
                raise PlanValidationError("create_options requires create_if_missing")
            self.create_options.validate()
        render_mount_host_path(self, None)


# ------------------------------------------------------------------ volumes


@dataclass(frozen=True)
class VolumeSpec:
    """A stable directory definition rendered before Environment creation."""

    id: str
    storage_domain: str
    path: str
    access_mode: str = "shared"  # "shared" | "exclusive"
    create_if_missing: bool = False
    create_options: CreateOptions | None = None

    @classmethod
    def from_json(cls, data: Any) -> "VolumeSpec":
        if not isinstance(data, dict):
            raise PlanValidationError("volume must be a JSON object")
        source = data.get("source")
        if not isinstance(source, dict):
            raise PlanValidationError("volume.source must be a JSON object")
        if sorted(source) != ["path", "storage_domain", "type"] or source.get("type") != "directory":
            raise PlanValidationError("volume.source must be a directory with path and storage_domain")
        create_options = data.get("create_options")
        return cls(
            id=_string(data, "id", "volume"),
            storage_domain=_string(source, "storage_domain", "volume.source"),
            path=_string(source, "path", "volume.source"),
            access_mode=_enum(("shared", "exclusive"), "shared")(data, "access_mode", "volume"),
            create_if_missing=_boolean()(data, "create_if_missing", "volume"),
            create_options=None if create_options is None else CreateOptions.from_json(create_options),
        )

    def to_json(self) -> dict[str, Any]:
        result: dict[str, Any] = {
            "id": self.id,
            "source": {"type": "directory", "storage_domain": self.storage_domain, "path": self.path},
            "access_mode": self.access_mode,
            "create_if_missing": self.create_if_missing,
        }
        if self.create_options is not None:
            result["create_options"] = self.create_options.to_json()
        return result

    def validate(self) -> None:
        from .validation import render_template_string

        validate_volume_id(render_template_string(self.id, None))
        validate_volume_identifier(render_template_string(self.storage_domain, None))
        validate_relative_path(render_template_string(self.path, None))
        if self.create_options is not None:
            if not self.create_if_missing:
                raise PlanValidationError("Volume create_options requires create_if_missing")
            self.create_options.validate()


# ----------------------------------------------------------------- lifecycle


@dataclass(frozen=True)
class LifecycleHook:
    """One pause/resume hook with Template's exec command and timeout shape."""

    command: tuple[str, ...]
    timeout_seconds: int

    def __post_init__(self) -> None:
        if isinstance(self.command, list):
            object.__setattr__(self, "command", tuple(self.command))

    @classmethod
    def from_json(cls, data: Any, name: str = "hook") -> "LifecycleHook":
        if not isinstance(data, dict):
            raise PlanValidationError(f"{name} must be a JSON object")
        if set(data) != {"exec", "timeout_seconds"}:
            raise PlanValidationError(f"{name} requires only exec and timeout_seconds")
        exec_spec = data["exec"]
        if not isinstance(exec_spec, dict):
            raise PlanValidationError(f"{name}.exec must be a JSON object")
        if set(exec_spec) != {"command"}:
            raise PlanValidationError(f"{name}.exec requires only command")
        command = exec_spec["command"]
        if not isinstance(command, list) or not all(isinstance(item, str) for item in command):
            raise PlanValidationError(f"{name}.exec.command must be a list of strings")
        return cls(
            command=tuple(command),
            timeout_seconds=_integer(data, "timeout_seconds", name),
        )

    def to_json(self) -> dict[str, Any]:
        return {
            "exec": {"command": list(self.command)},
            "timeout_seconds": self.timeout_seconds,
        }

    def validate(self) -> None:
        validate_lifecycle_hook(self, "hook")


@dataclass(frozen=True)
class LifecycleHooks:
    """Optional pre-pause/post-resume hook pair using Template's snake_case keys."""

    pre_pause: LifecycleHook | None = None
    post_resume: LifecycleHook | None = None

    def __post_init__(self) -> None:
        for name in ("pre_pause", "post_resume"):
            value = getattr(self, name)
            if isinstance(value, Mapping):
                hook = LifecycleHook.from_json(value, name)
                object.__setattr__(self, name, hook)

    @classmethod
    def from_json(cls, data: Any) -> "LifecycleHooks":
        if not isinstance(data, dict):
            raise PlanValidationError("lifecycle.hooks must be a JSON object")
        unknown = sorted(set(data) - {"pre_pause", "post_resume"})
        if unknown:
            raise PlanValidationError(f"lifecycle.hooks has unknown field(s): {', '.join(unknown)}")

        def parse(name: str) -> LifecycleHook | None:
            value = data.get(name)
            if value is None:
                return None
            return LifecycleHook.from_json(value, name)

        return cls(pre_pause=parse("pre_pause"), post_resume=parse("post_resume"))

    def is_empty(self) -> bool:
        return self.pre_pause is None and self.post_resume is None

    def to_json(self) -> dict[str, Any]:
        result: dict[str, Any] = {}
        if self.pre_pause is not None:
            result["pre_pause"] = self.pre_pause.to_json()
        if self.post_resume is not None:
            result["post_resume"] = self.post_resume.to_json()
        return result

    def validate(self) -> None:
        validate_lifecycle_hooks(self)


@dataclass(frozen=True)
class LifecyclePolicy:
    """Idle reclamation settings forwarded to the Sandbox lifecycle API."""

    idle_timeout_seconds: int = 0
    idle_action: str = "delete"  # "delete" | "pause"
    pause: "PausePolicy | None" = None
    hooks: LifecycleHooks | None = None
    termination_grace_period_seconds: int = 0

    def __post_init__(self) -> None:
        if isinstance(self.hooks, Mapping):
            object.__setattr__(self, "hooks", LifecycleHooks.from_json(self.hooks))

    @classmethod
    def from_json(cls, data: Any) -> "LifecyclePolicy":
        if not isinstance(data, dict):
            raise PlanValidationError("lifecycle must be a JSON object")
        allowed = {
            "idle_timeout_seconds",
            "idle_action",
            "pause",
            "hooks",
            "termination_grace_period_seconds",
        }
        unknown = sorted(set(data) - allowed)
        if unknown:
            raise PlanValidationError(f"lifecycle has unknown field(s): {', '.join(unknown)}")
        pause = data.get("pause")
        hooks = data.get("hooks")
        return cls(
            idle_timeout_seconds=_integer_or_default(0)(data, "idle_timeout_seconds", "lifecycle"),
            idle_action=_enum(("delete", "pause"), "delete")(data, "idle_action", "lifecycle"),
            pause=None if pause is None else PausePolicy.from_json(pause),
            hooks=None if hooks is None else LifecycleHooks.from_json(hooks),
            termination_grace_period_seconds=_integer_or_default(0)(
                data, "termination_grace_period_seconds", "lifecycle"
            ),
        )

    def to_json(self) -> dict[str, Any]:
        result: dict[str, Any] = {
            "idle_timeout_seconds": self.idle_timeout_seconds,
            "idle_action": self.idle_action,
        }
        if self.pause is not None:
            result["pause"] = self.pause.to_json()
        if self.hooks is not None:
            result["hooks"] = self.hooks.to_json()
        if self.termination_grace_period_seconds != 0:
            result["termination_grace_period_seconds"] = self.termination_grace_period_seconds
        return result

    def is_default(self) -> bool:
        if self.idle_timeout_seconds != 0:
            return False
        if self.idle_action != "delete":
            return False
        if self.pause is not None or self.hooks is not None:
            return False
        return self.termination_grace_period_seconds == 0

    def validate(self) -> None:
        validate_lifecycle(self)


@dataclass(frozen=True)
class PausePolicy:
    """Checkpoint behavior when the idle action pauses a sandbox."""

    retention_ttl_seconds: int = 90000
    retention_kind: str = "ttl"  # "ttl" | "forever"
    timeout_seconds: int = 300
    storage: str = "configured"  # "configured" | "local" | "shared"

    @classmethod
    def from_json(cls, data: Any) -> "PausePolicy":
        if not isinstance(data, dict):
            raise PlanValidationError("pause must be a JSON object")
        # Like the server, every field is optional: ``{}`` is the default policy.
        retention = data.get("retention") if "retention" in data else {"kind": "ttl", "ttl_seconds": 90000}
        if not isinstance(retention, dict):
            raise PlanValidationError("pause.retention must be a JSON object")
        if retention.get("kind") not in ("ttl", "forever"):
            raise PlanValidationError("pause.retention.kind must be 'ttl' or 'forever'")
        unknown = sorted(set(retention))
        expected = ["kind", "ttl_seconds"] if retention.get("kind") == "ttl" else ["kind"]
        if unknown != expected:
            raise PlanValidationError("pause.retention has unknown field(s) for its kind")
        retention_kind = retention.get("kind")
        return cls(
            retention_ttl_seconds=(
                _integer(retention, "ttl_seconds", "pause.retention") if retention_kind == "ttl" else 0
            ),
            retention_kind=retention_kind,
            timeout_seconds=_integer_or_default(300)(data, "timeout_seconds", "pause"),
            storage=_enum(("configured", "local", "shared"), "configured")(data, "storage", "pause"),
        )

    def to_json(self) -> dict[str, Any]:
        if self.retention_kind == "forever":
            retention: dict[str, Any] = {"kind": "forever"}
        else:
            retention = {"kind": "ttl", "ttl_seconds": self.retention_ttl_seconds}
        return {"retention": retention, "timeout_seconds": self.timeout_seconds, "storage": self.storage}


# ------------------------------------------------------------------- probes


@dataclass(frozen=True)
class HttpGetProbe(JsonCodec):
    port: int
    path: str = "/"

    _JSON_FIELDS = (
        ("port", "port", (_integer, None, None)),
        ("path", "path", (_string_or_default("/"), None, None)),
    )


@dataclass(frozen=True)
class TcpSocketProbe(JsonCodec):
    port: int

    _JSON_FIELDS = (("port", "port", (_integer, None, None)),)


@dataclass(frozen=True)
class ExecProbe(JsonCodec):
    command: tuple[str, ...]

    _JSON_FIELDS = (("command", "command", (_string_tuple, None, "string_list")),)


@dataclass(frozen=True)
class ReadinessProbe(JsonCodec):
    """A one-shot readiness probe with exactly one action."""

    initial_delay_seconds: int = 0
    period_seconds: int = 2
    timeout_seconds: int = 1
    http_get: HttpGetProbe | None = None
    tcp_socket: TcpSocketProbe | None = None
    exec: ExecProbe | None = None

    _JSON_FIELDS = (
        ("initial_delay_seconds", "initial_delay_seconds", (_integer_or_default(0), None, None)),
        ("period_seconds", "period_seconds", (_integer_or_default(2), None, None)),
        ("timeout_seconds", "timeout_seconds", (_integer_or_default(1), None, None)),
        ("http_get", "http_get", (_nested(HttpGetProbe), "if_none", "nested")),
        ("tcp_socket", "tcp_socket", (_nested(TcpSocketProbe), "if_none", "nested")),
        ("exec", "exec", (_nested(ExecProbe), "if_none", "nested")),
    )

    def validate(self) -> None:
        from .validation import validate_readiness_probe

        validate_readiness_probe(self)


@dataclass(frozen=True)
class Healthcheck:
    """A periodic readiness probe with a positive failure threshold."""

    probe: ReadinessProbe
    failure_threshold: int = 3

    @classmethod
    def from_json(cls, data: Any) -> "Healthcheck":
        if not isinstance(data, dict):
            raise PlanValidationError("healthcheck must be a JSON object")
        return cls(
            # ``probe`` is flattened on the wire: the threshold is not one of its fields.
            probe=ReadinessProbe.from_json({key: value for key, value in data.items() if key != "failure_threshold"}),
            failure_threshold=_integer_or_default(3)(data, "failure_threshold", "healthcheck"),
        )

    def to_json(self) -> dict[str, Any]:
        result = self.probe.to_json()
        result["failure_threshold"] = self.failure_threshold
        return result

    def validate(self) -> None:
        from .validation import validate_healthcheck

        validate_healthcheck(self)


# ------------------------------------------------------------------- network


@dataclass(frozen=True)
class PortRange(JsonCodec):
    first: int
    last: int

    _JSON_FIELDS = (("first", "first", (_integer, None, None)), ("last", "last", (_integer, None, None)))


@dataclass(frozen=True)
class EgressRule(JsonCodec):
    """One IPv4 egress rule; ports only with TCP or UDP."""

    cidr: str
    protocol: str  # "any" | "tcp" | "udp" | "icmp"
    ports: PortRange | None = None

    _JSON_FIELDS = (
        ("cidr", "cidr", (_string, None, None)),
        ("protocol", "protocol", (_enum(("any", "tcp", "udp", "icmp"), ""), None, None)),
        ("ports", "ports", (_nested(PortRange), "if_none", "nested")),
    )


@dataclass(frozen=True)
class EgressRules(JsonCodec):
    allow: tuple[EgressRule, ...] = ()
    deny: tuple[EgressRule, ...] = ()

    _JSON_FIELDS = (
        ("allow", "allow", (_nested_list(EgressRule), None, "nested_list")),
        ("deny", "deny", (_nested_list(EgressRule), None, "nested_list")),
    )


@dataclass(frozen=True)
class TemplateNetwork:
    """Agent-managed network policy: bounded egress allow/deny rules."""

    egress: EgressRules = field(default_factory=EgressRules)

    @classmethod
    def from_json(cls, data: Any) -> "TemplateNetwork":
        if not isinstance(data, dict):
            raise PlanValidationError("network must be a JSON object")
        return cls(egress=EgressRules.from_json(data.get("egress", {})))

    def to_json(self) -> dict[str, Any]:
        return {"egress": self.egress.to_json()}

    def validate(self) -> None:
        from .validation import validate_egress_rules

        validate_egress_rules(self.egress)


# --------------------------------------------------------------- alias types


@dataclass(frozen=True)
class VersionWeight(JsonCodec):
    """One weighted alias entry; weights may have any positive total."""

    version: str
    weight: int

    _JSON_FIELDS = (("version", "version", (_string, None, None)), ("weight", "weight", (_integer, None, None)))


@dataclass(frozen=True)
class AliasRule(JsonCodec):
    """One ordered ID rule: a bounded anchored literal pattern pinning a version."""

    pattern: str
    version: str

    _JSON_FIELDS = (("pattern", "pattern", (_string, None, None)), ("version", "version", (_string, None, None)))


@dataclass(frozen=True)
class AliasConfig:
    """Declarative version weights selected stably per logical binding.

    ``rules`` are the ordered ID rules evaluated before the weights.
    """

    seed: str
    versions: tuple[VersionWeight, ...]
    rules: tuple[AliasRule, ...] = ()

    def validate(self) -> None:
        for label, value in (("seed", self.seed),):
            validate_identifier(value, label)
        names: set[str] = set()
        total = 0
        for entry in self.versions:
            validate_template_ref("version", entry.version)
            if entry.version in names:
                raise PlanValidationError("duplicate alias version")
            names.add(entry.version)
            if entry.weight < 0:
                raise PlanValidationError("alias weight must be a nonnegative integer")
            total += entry.weight
            if total > 0xFFFF_FFFF_FFFF_FFFF:
                raise PlanValidationError("alias weight sum overflow")
        if total == 0:
            raise PlanValidationError("alias total weight must be positive")
        if len(self.rules) > 100:
            raise PlanValidationError("at most 100 alias rules")
        explicit_ids = 0
        for rule in self.rules:
            if rule.version not in names:
                raise PlanValidationError("rule version must be in versions")
            explicit_ids += validate_alias_rule_pattern(rule.pattern)
            if explicit_ids > MAX_RULE_IDS:
                raise PlanValidationError(f"alias rules exceed {MAX_RULE_IDS} explicit IDs")

    def to_json(self) -> dict[str, Any]:
        return {
            "seed": self.seed,
            "versions": [entry.to_json() for entry in self.versions],
            "rules": [rule.to_json() for rule in self.rules],
        }


@dataclass(frozen=True)
class AliasSnapshot:
    """Read-side mirror of ``core::activator::AliasSnapshot``.

    The config is flattened; ``revision`` is required (the CAS token),
    identity fields are best-effort so a partial fixture never hides the
    revision. ``rules`` round-trips so an update can send them back unchanged;
    so does ``service_pool``, the alias's shared-service policy when it has one.
    """

    revision: str = ""
    seed: str = ""
    versions: tuple[VersionWeight, ...] = ()
    rules: tuple[AliasRule, ...] = ()
    tenant: str = ""
    template: str = ""
    alias: str = ""
    service_pool: Mapping[str, Any] | None = None

    @classmethod
    def from_json(cls, data: Any) -> "AliasSnapshot":
        if not isinstance(data, dict):
            raise PlanValidationError("alias must be a JSON object")
        revision = data.get("revision")
        if not isinstance(revision, str):
            raise PlanValidationError("alias snapshot has no revision")
        service_pool = data.get("service_pool")
        if service_pool is not None and not isinstance(service_pool, dict):
            raise PlanValidationError("alias.service_pool must be a JSON object")
        config = data.get("config")
        if config is not None and not isinstance(config, dict):
            raise PlanValidationError("alias.config must be a JSON object")
        config = config or {}
        raw_versions = config.get("versions")
        if raw_versions is None:
            versions: tuple[VersionWeight, ...] = ()
        elif isinstance(raw_versions, list):
            versions = tuple(VersionWeight.from_json(item, ignore_unknown=True) for item in raw_versions)
        else:
            raise PlanValidationError("alias.config.versions must be a list")
        raw_rules = config.get("rules")
        if raw_rules is None:
            rules: tuple[AliasRule, ...] = ()
        elif isinstance(raw_rules, list):
            rules = tuple(AliasRule.from_json(item, ignore_unknown=True) for item in raw_rules)
        else:
            raise PlanValidationError("alias.config.rules must be a list")
        return cls(
            revision=revision,
            seed=_optional_string(config, "seed", "alias.config") or "",
            versions=versions,
            rules=rules,
            tenant=_optional_string(config, "tenant", "alias.config") or "",
            template=_optional_string(config, "template", "alias.config") or "",
            alias=_optional_string(config, "alias", "alias.config") or "",
            service_pool=service_pool,
        )

    def to_json(self) -> dict[str, Any]:
        result: dict[str, Any] = {
            "config": {
                "tenant": self.tenant,
                "template": self.template,
                "alias": self.alias,
                "seed": self.seed,
                "rules": [rule.to_json() for rule in self.rules],
                "versions": [entry.to_json() for entry in self.versions],
            },
            "revision": self.revision,
        }
        if self.service_pool is not None:
            result["service_pool"] = dict(self.service_pool)
        return result


@dataclass(frozen=True)
class Scope:
    """The full logical binding scope (tenant, template, reference, id)."""

    tenant: str
    template: str
    template_ref: TemplateRef
    binding_id: str

    def validate(self) -> None:
        for label, value in (
            ("tenant", self.tenant),
            ("template", self.template),
            ("binding_id", self.binding_id),
        ):
            validate_identifier(value, label)
        if self.template_ref.kind == "alias":
            validate_alias_name(self.template_ref.value)
        self.template_ref.validate()

    def to_json(self) -> dict[str, Any]:
        return {
            "tenant": self.tenant,
            "template": self.template,
            "template_ref": self.template_ref.to_json(),
            "binding_id": self.binding_id,
        }


# ------------------------------------------------------------- template draft


@dataclass(frozen=True)
class TemplateDraft:
    """An immutable template version before publication."""

    name: str
    image: str
    isolation_runtime: str
    resources: Resources
    env: Mapping[str, str] = field(default_factory=dict)
    service: tuple[Service, ...] = ()
    mounts: tuple[Mount, ...] = ()
    volumes: tuple[VolumeSpec, ...] = ()
    lifecycle: LifecyclePolicy | None = None
    network: TemplateNetwork | None = None
    init_timeout_seconds: int | None = None
    readiness_probe: ReadinessProbe | None = None
    healthcheck: Healthcheck | None = None
    auto_prepare_snapshot: bool = False
    prefer_golden_snapshot_source: bool = True
    #: Opt in to serving isolated Sessions from a shared Harness.
    shared_service: bool = False
    #: Default admission wait for this published version, in milliseconds.
    admission_wait_timeout_ms: int | None = None

    @classmethod
    def from_json(cls, data: Any) -> "TemplateDraft":
        if not isinstance(data, dict):
            raise PlanValidationError("template must be a JSON object")
        known = {item.name for item in dataclasses.fields(cls)}
        unknown = sorted(set(data) - known)
        if unknown:
            raise PlanValidationError(f"template has unknown field(s): {', '.join(unknown)}")
        lifecycle = data.get("lifecycle")
        network = data.get("network")
        readiness_probe = data.get("readiness_probe")
        healthcheck = data.get("healthcheck")
        env = data.get("env", {})
        service = data.get("service", [])
        mounts = data.get("mounts", [])
        volumes = data.get("volumes", [])
        if not isinstance(env, dict) or not all(
            isinstance(key, str) and isinstance(value, str) for key, value in env.items()
        ):
            raise PlanValidationError("template.env must be an object of strings")
        for key, items in (("service", service), ("mounts", mounts), ("volumes", volumes)):
            if not isinstance(items, list):
                raise PlanValidationError(f"template.{key} must be a list")
        return cls(
            name=_string(data, "name", "template"),
            image=_string(data, "image", "template"),
            isolation_runtime=_string(data, "isolation_runtime", "template"),
            resources=Resources.from_json(data.get("resources")),
            env=dict(env),
            service=tuple(Service.from_json(item) for item in service),
            mounts=tuple(Mount.from_json(item) for item in mounts),
            volumes=tuple(VolumeSpec.from_json(item) for item in volumes),
            lifecycle=None if lifecycle is None else LifecyclePolicy.from_json(lifecycle),
            network=None if network is None else TemplateNetwork.from_json(network),
            init_timeout_seconds=_optional_integer(data, "init_timeout_seconds", "template"),
            readiness_probe=None if readiness_probe is None else ReadinessProbe.from_json(readiness_probe),
            healthcheck=None if healthcheck is None else Healthcheck.from_json(healthcheck),
            auto_prepare_snapshot=_boolean()(data, "auto_prepare_snapshot", "template"),
            prefer_golden_snapshot_source=_boolean(True)(data, "prefer_golden_snapshot_source", "template"),
            shared_service=_boolean()(data, "shared_service", "template"),
            admission_wait_timeout_ms=_optional_integer(data, "admission_wait_timeout_ms", "template"),
        )

    def to_json(self) -> dict[str, Any]:
        result: dict[str, Any] = {
            "name": self.name,
            "image": self.image,
            "isolation_runtime": self.isolation_runtime,
            "env": dict(sorted(self.env.items())),
            "resources": self.resources.to_json(),
            "service": [item.to_json() for item in self.service],
        }
        if self.auto_prepare_snapshot:
            result["auto_prepare_snapshot"] = True
        if not self.prefer_golden_snapshot_source:
            result["prefer_golden_snapshot_source"] = False
        if self.shared_service:
            result["shared_service"] = True
        if self.admission_wait_timeout_ms is not None:
            result["admission_wait_timeout_ms"] = self.admission_wait_timeout_ms
        if self.mounts:
            result["mounts"] = [item.to_json() for item in self.mounts]
        if self.volumes:
            result["volumes"] = [item.to_json() for item in self.volumes]
        if self.lifecycle is not None and not self.lifecycle.is_default():
            result["lifecycle"] = self.lifecycle.to_json()
        if self.network is not None:
            result["network"] = self.network.to_json()
        if self.init_timeout_seconds is not None:
            result["init_timeout_seconds"] = self.init_timeout_seconds
        if self.readiness_probe is not None:
            result["readiness_probe"] = self.readiness_probe.to_json()
        if self.healthcheck is not None:
            result["healthcheck"] = self.healthcheck.to_json()
        return result

    def validate(self) -> None:
        validate_template_draft(self)
