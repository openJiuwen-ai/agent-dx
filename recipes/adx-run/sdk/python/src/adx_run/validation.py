"""Local validation rules mirroring ``adx-agent-core``.

Every rule is a faithful port of the server-side check it names, so that
``plan()`` can reject invalid configuration without sending a request
(fail-closed). Byte counts are UTF-8 byte counts, matching Rust ``len()``.
"""

from __future__ import annotations

import ipaddress
import unicodedata
from typing import Any, Mapping

from .errors import PlanValidationError

IDENTIFIER_BYTES = 512
_MAX_PATH_BYTES = 4096
_U64_MAX = 0xFFFF_FFFF_FFFF_FFFF
_I64_MAX = 0x7FFF_FFFF_FFFF_FFFF

#: Reserved platform environment names (core/src/lib.rs "reserved for the platform").
RESERVED_ENV_NAMES = frozenset(
    {
        "ADX_AGENT_EXECUTION_HASH",
        "ADX_ENVIRONMENT_ID",
        "ADX_RUNTIME_ID",
        "ADX_OWNERSHIP_GENERATION",
        "ADX_IMAGE_PROCESS_CONFIG",
        "EXECD_HTTP_TOKEN",
        "EXECD_HTTP_PORT",
        "EXECD_HTTP_ONLY",
    }
)
#: Reserved for Golden preparation and restore (core/src/prewarm.rs).
GOLDEN_PHASE = "GOLDEN_PHASE"


def _is_control(character: str) -> bool:
    return unicodedata.category(character) == "Cc"


def _byte_len(value: str) -> int:
    return len(value.encode("utf-8"))


def _fail(message: str) -> None:
    raise PlanValidationError(message)


def validate_identifier(value: str, label: str) -> None:
    """Nonempty after trim, at most 512 bytes, no control characters."""
    if not isinstance(value, str):
        _fail(f"{label} must be a string")
    if not value.strip() or _byte_len(value) > IDENTIFIER_BYTES or any(_is_control(c) for c in value):
        _fail(f"{label} must be nonempty, at most {IDENTIFIER_BYTES} bytes and contain no control characters")


def validate_version_number(value: str) -> None:
    """Canonical positive decimal u64: no zero, leading zeros or overflow."""
    if not isinstance(value, str) or not value:
        _fail("version must be a positive decimal u64")
    if not value.isascii() or not value.isdigit():
        _fail("version must be a positive decimal u64")
    number = int(value)
    if number == 0 or number > _U64_MAX or str(number) != value:
        _fail("version must be a canonical positive decimal u64")


def validate_alias_name(value: str) -> None:
    """An identifier that is not purely numeric."""
    validate_identifier(value, "alias")
    if value.isascii() and value.isdigit():
        _fail("alias must not be purely numeric")


def validate_template_ref(kind: str, value: str) -> None:
    """Validate one template reference: version or alias."""
    if kind == "version":
        validate_version_number(value)
    elif kind == "alias":
        validate_alias_name(value)
    else:
        _fail("template reference kind must be 'version' or 'alias'")


def validate_resources(resources: Any) -> None:
    """cpu_millis/memory_mib positive; limits at least requests; memory fits u64 bytes."""
    cpu_millis = resources.cpu_millis
    memory_mib = resources.memory_mib
    if cpu_millis <= 0 or memory_mib <= 0:
        _fail("cpu_millis and memory_mib must be positive")
    cpu_limit = cpu_millis if resources.cpu_limit_millis is None else resources.cpu_limit_millis
    memory_limit = memory_mib if resources.memory_limit_mib is None else resources.memory_limit_mib
    if cpu_limit < cpu_millis or memory_limit < memory_mib:
        _fail("resource limits must not be below requests")
    if memory_limit * 1048576 > _U64_MAX:
        _fail("memory limit exceeds representable byte count")


def render_template_string(value: str, parameters: Mapping[str, str] | None = None) -> str:
    """Render ``${name}`` placeholders; reject malformed names/missing values.

    Without parameters each renders to the literal ``parameter``
    (publication-time syntax check); never recurses into substituted values.
    """
    remaining = value
    output: list[str] = []
    while True:
        start = remaining.find("${")
        if start < 0:
            output.append(remaining)
            return "".join(output)
        output.append(remaining[:start])
        tail = remaining[start + 2:]
        end = tail.find("}")
        if end < 0:
            _fail("unterminated template parameter")
        name = tail[:end]
        if not parameter_name(name):
            _fail("invalid template parameter name")
        if parameters is None:
            output.append("parameter")
        else:
            if name not in parameters:
                _fail(f"missing template parameter: {name}")
            output.append(parameters[name])
        remaining = tail[end + 1:]


def validate_parameter_name(name: str) -> None:
    if not parameter_name(name):
        _fail("invalid binding parameter name")


def parameter_name(name: str) -> bool:
    """1-64 ASCII letters, digits or underscores."""
    return bool(name) and len(name) <= 64 and all(c.isascii() and (c.isalnum() or c == "_") for c in name)


def validate_parameters(parameters: Mapping[str, str]) -> None:
    """At most 64 entries; names follow :func:`parameter_name`; values bounded."""
    if len(parameters) > 64:
        _fail("at most 64 binding parameters are allowed")
    for key, value in parameters.items():
        if not parameter_name(key):
            _fail("invalid binding parameter name")
        if not isinstance(value, str) or _byte_len(value) > 8192 or "\0" in value:
            _fail("invalid parameter value")


def validate_relative_path(value: str) -> None:
    """Nonempty relative path: no traversal, backslash, control or expansion characters."""
    if not value or _byte_len(value) > _MAX_PATH_BYTES:
        _fail("mount paths require nonempty components without traversal or expansion")
    if any(_is_control(c) or c in "\\${}" for c in value) or any(
        part in ("", ".", "..") for part in value.split("/")
    ):
        _fail("mount paths require nonempty components without traversal or expansion")


def validate_absolute_path(value: str) -> None:
    """Absolute form of :func:`validate_relative_path`."""
    if not value.startswith("/"):
        _fail("mount path must be absolute")
    validate_relative_path(value[1:])


def validate_mount_parameter_value(value: str) -> None:
    """A parameter used for host_path or volume rendering must be a safe relative path."""
    validate_relative_path(value)


def validate_env(env: Mapping[str, str]) -> None:
    """Environment names, NUL, reserved names and placeholder syntax."""
    for key, value in env.items():
        render_template_string(value, None)
        if not key or "=" in key:
            _fail("invalid environment variable")
        if "\0" in key or "\0" in value:
            _fail("invalid environment variable")
        if key == GOLDEN_PHASE:
            _fail("GOLDEN_PHASE is reserved for Golden preparation and restore")
        if key in RESERVED_ENV_NAMES:
            _fail(f"{key} is reserved for the platform")


def validate_services(services: Any) -> None:
    """Nonzero ports and unique (protocol, port) pairs."""
    seen: set[tuple[str, int]] = set()
    for service in services:
        if service.port == 0 or (service.protocol, service.port) in seen:
            _fail("service ports must be nonzero and protocol/port pairs unique")
        seen.add((service.protocol, service.port))


def validate_create_options(options: Any) -> None:
    """uid/gid below 4294967295 and a four octal digit mode from 0000 to 0777."""
    if options.uid == 4294967295 or options.gid == 4294967295:
        _fail("create_options uid/gid must be below 4294967295")
    mode = options.mode
    if not isinstance(mode, str) or len(mode) != 4:
        _fail("create_options mode must be four octal digits from 0000 to 0777")
    if not mode.startswith("0") or not all(c in "01234567" for c in mode):
        _fail("create_options mode must be four octal digits from 0000 to 0777")


_MOUNT_OPTIONS = frozenset({"ro", "rw", "nosuid", "nodev", "noexec"})


def validate_mount_options(options: list[str], target: str) -> None:
    """Supported options, no duplicates, never both read-only and read-write."""
    del target  # target path itself is validated with the mount
    seen: set[str] = set()
    for option in options:
        if option not in _MOUNT_OPTIONS or option in seen:
            _fail("unsupported or duplicate Agent mount option")
        seen.add(option)
    if "ro" in seen and "rw" in seen:
        _fail("mount cannot be both read-only and read-write")


def validate_volume_id(value: str) -> None:
    """1-256 URL-safe ASCII characters, not ``.`` or ``..``."""
    if not value or len(value) > 256 or value in (".", ".."):
        _fail("invalid Volume ID: expected 1-256 URL-safe ASCII characters")
    if not all(c.isascii() and (c.isalnum() or c in "._-") for c in value):
        _fail("invalid Volume ID: expected 1-256 URL-safe ASCII characters")


def validate_volume_identifier(value: str) -> None:
    """Volume storage_domain identity: bounded, no control or expansion characters."""
    if not value.strip() or len(value) > 256 or any(_is_control(c) or c in "${}" for c in value):
        _fail("invalid Volume identifier")


def validate_mount_count(mounts: Any) -> None:
    if len(mounts) > 32:
        _fail("at most 32 Agent mounts are allowed")


def validate_mount_targets_unique(mounts: Any) -> None:
    targets: set[str] = set()
    for mount in mounts:
        if mount.target in targets:
            _fail("duplicate mount target")
        targets.add(mount.target)


def validate_lifecycle(policy: Any) -> None:
    """Idle timeout within the public Sandbox API range; pause rules consistent."""
    if policy.idle_timeout_seconds > _I64_MAX:
        _fail("idle timeout exceeds the public Sandbox API range")
    if policy.idle_action == "pause" and policy.idle_timeout_seconds == 0:
        _fail("idle pause requires a positive idle timeout")
    pause = policy.pause
    if pause is not None:
        if not 1 <= pause.timeout_seconds <= 3600:
            _fail("pause timeout must be between 1 and 3600 seconds")
        if pause.retention_kind == "ttl" and pause.retention_ttl_seconds == 0:
            _fail("pause retention TTL must be positive")


_PROBE_TIMING = "readiness probe timing is out of range"


def validate_probe_timing(*, initial_delay_seconds: int, period_seconds: int, timeout_seconds: int) -> None:
    if initial_delay_seconds > 86400 or period_seconds > 86400:
        _fail(_PROBE_TIMING)
    if period_seconds == 0 or timeout_seconds == 0 or timeout_seconds > 3600:
        _fail(_PROBE_TIMING)


def validate_http_probe(port: int, path: str) -> None:
    if port == 0 or not path.startswith("/") or path.startswith("//"):
        _fail("HTTP readiness probe requires a port and an origin-form path")
    if len(path) > 2048 or any(ord(c) <= 0x20 or ord(c) == 0x7F for c in path):
        _fail("HTTP readiness probe requires a port and an origin-form path")


def validate_exec_probe(command: list[str]) -> None:
    if not command or not command[0]:
        _fail("exec readiness probe requires a bounded nonempty argv without NUL")
    if len(command) > 256:
        _fail("exec readiness probe requires a bounded nonempty argv without NUL")
    if any("\0" in argument for argument in command):
        _fail("exec readiness probe requires a bounded nonempty argv without NUL")
    if sum(len(argument) for argument in command) > 16384:
        _fail("exec readiness probe requires a bounded nonempty argv without NUL")


def validate_readiness_probe(probe: Any) -> None:
    """Exactly one action and in-range timing."""
    actions = int(probe.http_get is not None) + int(probe.tcp_socket is not None) + int(probe.exec is not None)
    if actions != 1:
        _fail("readiness probe requires exactly one action")
    validate_probe_timing(
        initial_delay_seconds=probe.initial_delay_seconds,
        period_seconds=probe.period_seconds,
        timeout_seconds=probe.timeout_seconds,
    )
    if probe.http_get is not None:
        validate_http_probe(probe.http_get.port, probe.http_get.path)
    elif probe.tcp_socket is not None:
        if probe.tcp_socket.port == 0:
            _fail("readiness probe port must be positive")
    else:
        validate_exec_probe(probe.exec.command)


def validate_healthcheck(healthcheck: Any) -> None:
    """A readiness probe plus a positive failure threshold."""
    validate_readiness_probe(healthcheck.probe)
    if healthcheck.failure_threshold == 0:
        _fail("healthcheck failure_threshold must be positive")


_EGRESS_LIMIT = 128


def validate_cidr(cidr: str) -> None:
    try:
        ipaddress.IPv4Network(cidr, strict=False)
    except (ValueError, TypeError):
        _fail(f"invalid egress CIDR: {cidr!r}")


def validate_port_range(protocol: str, ports: Any) -> None:
    if ports is None:
        return
    if protocol not in ("tcp", "udp"):
        _fail("invalid egress port range or priority")
    if ports.first == 0 or ports.first > ports.last:
        _fail("invalid egress port range or priority")


def validate_egress_rules(rules: Any) -> None:
    """At most 128 rules across allow and deny; well-formed port ranges."""
    if len(rules.allow) + len(rules.deny) > _EGRESS_LIMIT:
        _fail(f"egress accepts at most {_EGRESS_LIMIT} rules across allow and deny")
    for rule in list(rules.allow) + list(rules.deny):
        validate_cidr(rule.cidr)
        validate_port_range(rule.protocol, rule.ports)


def validate_init_timeout_seconds(seconds: int | None) -> None:
    if seconds is not None and (seconds == 0 or seconds > 86400):
        _fail("init_timeout_seconds must be between 1 and 86400")


def validate_binding_against_template(draft: Any, parameters: Mapping[str, str]) -> None:
    """Cross-render a draft with binding parameters before any traffic.

    Server's render_env/mounts/volumes contract: parameters cover every
    placeholder, rendered values satisfy the path rules.
    """
    validate_parameters(parameters)
    for value in draft.env.values():
        render_template_string(value, parameters)
    for mount in draft.mounts:
        if mount.volume_id is not None:
            render_template_string(mount.volume_id, parameters)
        else:
            render_mount_host_path(mount, parameters)
    for volume in draft.volumes:
        render_template_string(volume.id, parameters)
        render_template_string(volume.storage_domain, parameters)
        render_template_string(volume.path, parameters)


def render_mount_host_path(mount: Any, parameters: Mapping[str, str]) -> str:
    """Render a bind mount host_path with concrete parameters (server semantics)."""
    prefix = ""
    host_path = mount.host_path
    first = host_path.find("${")
    if first >= 0:
        prefix = host_path[:first]
        slash = prefix.rfind("/")
        if slash < 0:
            _fail("mount requires a fixed absolute root")
        validate_absolute_path(prefix[:slash])
    rendered = render_template_string(host_path, parameters)
    validate_absolute_path(rendered)
    return rendered


def validate_template_draft(draft: Any) -> None:
    """Full TemplateDraft validation, mirroring core validate()."""
    if draft.env and GOLDEN_PHASE in draft.env:
        _fail("GOLDEN_PHASE is reserved for Golden preparation and restore")
    if draft.auto_prepare_snapshot:
        name, _, digest = draft.image.rpartition("@")
        if "@" in draft.image and (not name or not _is_sha256_digest(digest)):
            _fail("invalid Golden image digest reference")
    validate_version_number("1")  # server attaches the version after validation
    for label, value in (
        ("name", draft.name),
        ("image", draft.image),
        ("isolation_runtime", draft.isolation_runtime),
    ):
        validate_identifier(value, label)
    validate_env(draft.env)
    validate_services(draft.service)
    validate_mount_count(draft.mounts)
    validate_mount_targets_unique(draft.mounts)
    for mount in draft.mounts:
        mount.validate()
    if len(draft.volumes) > 32:
        _fail("at most 32 Volumes are allowed")
    volume_ids: set[str] = set()
    for volume in draft.volumes:
        volume.validate()
        if volume.id in volume_ids:
            _fail("duplicate Volume ID")
        volume_ids.add(volume.id)
    if draft.lifecycle is not None:
        draft.lifecycle.validate()
    if draft.network is not None:
        validate_egress_rules(draft.network.egress)
    validate_init_timeout_seconds(draft.init_timeout_seconds)
    if draft.readiness_probe is not None:
        validate_readiness_probe(draft.readiness_probe)
    if draft.healthcheck is not None:
        validate_healthcheck(draft.healthcheck)
    validate_resources(draft.resources)


def _is_sha256_digest(digest: str) -> bool:
    return digest.startswith("sha256:") and len(digest) == 71 and all(
        c in "0123456789abcdef" for c in digest[7:]
    )
