import ipaddress
import json
import math
import os
import re
from dataclasses import dataclass, field
from datetime import datetime
from itertools import combinations
from types import MappingProxyType
from enum import Enum
from typing import Any, Callable, Dict, Mapping, Optional, Sequence, Tuple, TypeGuard, Union

import idna

# Default action timeout in seconds.
ADX_GET_DEFAULT_TIMEOUT = 300

# Extra seconds added to the user-specified timeout for the RPC call,
# to account for network overhead and serialization.
ADX_GET_TIMEOUT_BUFFER = 30


class IdleAction(str, Enum):
    DELETE = "delete"
    PAUSE = "pause"


class CheckpointStorage(str, Enum):
    CONFIGURED = "configured"
    LOCAL = "local"
    SHARED = "shared"


@dataclass(frozen=True)
class RetentionPolicy:
    """An explicit finite TTL or retention until the Environment is deleted."""

    ttl_seconds: Optional[int]

    def __post_init__(self):
        value = self.ttl_seconds
        if value is not None and (isinstance(value, bool) or not isinstance(value, int) or not 0 < value < (1 << 64)):
            raise ValueError("retention TTL must be a positive uint64 integer")

    @classmethod
    def forever(cls) -> "RetentionPolicy":
        return cls(None)

    @classmethod
    def for_seconds(cls, seconds: int) -> "RetentionPolicy":
        if seconds is None:
            raise ValueError("use RetentionPolicy.forever() for permanent retention")
        return cls(seconds)

    def to_dict(self) -> Dict[str, Any]:
        return {"kind": "forever"} if self.ttl_seconds is None else {"kind": "ttl", "ttlSeconds": self.ttl_seconds}


@dataclass(frozen=True)
class PausePolicy:
    """Anonymous recovery-point retention and publication policy."""

    retention: RetentionPolicy = field(default_factory=lambda: RetentionPolicy.for_seconds(90_000))
    timeout_seconds: int = 300
    storage: CheckpointStorage = CheckpointStorage.CONFIGURED

    def __post_init__(self):
        if not isinstance(self.retention, RetentionPolicy):
            raise TypeError("retention must be a RetentionPolicy")
        if (
            isinstance(self.timeout_seconds, bool)
            or not isinstance(self.timeout_seconds, int)
            or not 0 < self.timeout_seconds <= 3600
        ):
            raise ValueError("timeout_seconds must be an integer from 1 through 3600")
        if not isinstance(self.storage, CheckpointStorage):
            raise TypeError("storage must be a CheckpointStorage")

    def to_dict(self) -> Dict[str, Any]:
        return {
            "retention": self.retention.to_dict(),
            "timeoutSeconds": self.timeout_seconds,
            "storage": self.storage.value,
        }


@dataclass(frozen=True)
class RestartPolicy:
    """Bounded node-local restart after an unexpected runtime exit."""

    max_attempts: int = 3
    initial_backoff_seconds: int = 1
    max_backoff_seconds: int = 30

    def __post_init__(self):
        for value, limit in (
            (self.max_attempts, (1 << 32) - 1),
            (self.initial_backoff_seconds, (1 << 64) - 1),
            (self.max_backoff_seconds, (1 << 64) - 1),
        ):
            if isinstance(value, bool) or not isinstance(value, int) or not 0 < value <= limit:
                raise ValueError("restart limits must be positive integers within protocol bounds")
        if self.initial_backoff_seconds > self.max_backoff_seconds:
            raise ValueError("initial restart backoff must not exceed maximum backoff")

    def to_dict(self) -> Dict[str, int]:
        return {
            "maxAttempts": self.max_attempts,
            "initialBackoffSeconds": self.initial_backoff_seconds,
            "maxBackoffSeconds": self.max_backoff_seconds,
        }


def _hook_command(value: Any, name: str) -> Tuple[str, ...]:
    if isinstance(value, (str, bytes)) or not isinstance(value, Sequence):
        raise TypeError(f"{name}.exec.command must be an argv sequence")
    command = tuple(value)
    if not command:
        raise ValueError(f"{name}.exec.command must be a bounded nonempty argv without NUL")
    if not isinstance(command[0], str) or not command[0]:
        raise ValueError(f"{name}.exec.command must be a bounded nonempty argv without NUL")
    if len(command) > 256:
        raise ValueError(f"{name}.exec.command must be a bounded nonempty argv without NUL")
    if any(not isinstance(arg, str) or "\0" in arg for arg in command):
        raise ValueError(f"{name}.exec.command must be a bounded nonempty argv without NUL")
    if sum(len(arg.encode()) for arg in command) > 16384:
        raise ValueError(f"{name}.exec.command must be a bounded nonempty argv without NUL")
    return command


def _hook_timeout(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= 3600:
        raise ValueError(f"{name}.timeout_seconds must be an integer from 1 through 3600")
    return value


@dataclass(frozen=True)
class LifecycleHook:
    """One in-sandbox lifecycle hook with the Template command/timeout shape."""

    command: Tuple[str, ...]
    timeout_seconds: int

    def __post_init__(self):
        object.__setattr__(self, "command", _hook_command(self.command, "hook"))
        _hook_timeout(self.timeout_seconds, "hook")

    @classmethod
    def from_value(cls, value: Any, name: str = "hook") -> "LifecycleHook":
        if isinstance(value, cls):
            return value
        if not isinstance(value, Mapping):
            raise TypeError(f"{name} must be a mapping or LifecycleHook")
        if set(value.keys()) != {"exec", "timeout_seconds"}:
            raise ValueError(f"{name} requires only exec and timeout_seconds")
        exec_spec = value["exec"]
        if not isinstance(exec_spec, Mapping):
            raise TypeError(f"{name}.exec must be a mapping")
        if set(exec_spec.keys()) != {"command"}:
            raise ValueError(f"{name}.exec requires only command")
        return cls(
            command=_hook_command(exec_spec["command"], name),
            timeout_seconds=_hook_timeout(value["timeout_seconds"], name),
        )

    def to_wire(self) -> Dict[str, Any]:
        return {
            "exec": {"command": list(self.command)},
            "timeoutSeconds": self.timeout_seconds,
        }


@dataclass(frozen=True)
class LifecycleHooks:
    """Optional pause/resume hook pair using Template's snake_case keys."""

    pre_pause: Optional[Union[LifecycleHook, Mapping[str, Any]]] = None
    post_resume: Optional[Union[LifecycleHook, Mapping[str, Any]]] = None

    def __post_init__(self):
        if self.pre_pause is not None:
            object.__setattr__(
                self, "pre_pause", LifecycleHook.from_value(self.pre_pause, "pre_pause")
            )
        if self.post_resume is not None:
            object.__setattr__(
                self, "post_resume", LifecycleHook.from_value(self.post_resume, "post_resume")
            )
        _validate_hooks_budget(self)

    @classmethod
    def from_value(cls, value: Any) -> "LifecycleHooks":
        if isinstance(value, cls):
            return value
        if not isinstance(value, Mapping):
            raise TypeError("lifecycle_hooks must be a mapping or LifecycleHooks")
        unknown = set(value.keys()) - {"pre_pause", "post_resume"}
        if unknown:
            raise ValueError(f"unknown lifecycle_hooks keys: {sorted(unknown)}")
        hooks = cls(
            pre_pause=value.get("pre_pause"),
            post_resume=value.get("post_resume"),
        )
        return hooks

    def is_empty(self) -> bool:
        return self.pre_pause is None and self.post_resume is None

    def to_wire(self) -> Dict[str, Any]:
        value: Dict[str, Any] = {}
        if self.pre_pause is not None:
            value["prePause"] = self.pre_pause.to_wire()
        if self.post_resume is not None:
            value["postResume"] = self.post_resume.to_wire()
        return value


def _validate_hooks_budget(hooks: LifecycleHooks) -> None:
    encoded = json.dumps(
        hooks.to_wire(), separators=(",", ":"), ensure_ascii=False
    ).encode()
    template_hooks = {}
    for key, hook in (("pre_pause", hooks.pre_pause), ("post_resume", hooks.post_resume)):
        if hook is not None:
            template_hooks[key] = {
                "exec": {"command": list(hook.command)},
                "timeout_seconds": hook.timeout_seconds,
            }
    template_encoded = json.dumps(
        template_hooks,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode()
    if max(len(encoded), len(template_encoded)) > 32 * 1024:
        raise ValueError("encoded lifecycle_hooks exceed the control message budget")


_DNS_LABEL_PATTERN = re.compile(r"^[a-z0-9_-]+$")
_NETWORK_ACTIONS = frozenset({"allow", "deny"})
_NETWORK_DIRECTIONS = frozenset({"ingress", "egress", "both"})
_NETWORK_PROTOCOLS = frozenset({"any", "tcp", "udp", "icmp"})
_TRAFFIC_POLICY_MODES = frozenset({"stateless", "stateful"})
_MAX_TRAFFIC_RULES = 256
# UINT32_MAX is reserved for ADX control-plane and published-port
# rules, which must remain effective even when user traffic is default-deny.
_MAX_USER_RULE_PRIORITY = (1 << 32) - 2


def _connection_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(f"{name} is not set")
    return value


def _connection_env_flag(name: str, default: bool) -> bool:
    raw = os.environ.get(name, "1" if default else "0")
    return raw.strip().lower() not in ("0", "false", "no")


@dataclass(frozen=True)
class ConnectionConfig:
    """Connection settings shared by all transports for one environment.

    Passing this object to :class:`adx_environment.Environment` avoids process-global
    ``ADX_*`` connection state. :meth:`from_env` preserves the environment-based
    configuration used by existing callers.

    ``server_address`` and ``use_tls`` select the frontend control plane.
    ``gateway_address`` selects tunnel, user-port, and PTY routes and falls back
    to ``server_address`` when omitted. ``gateway_use_tls`` selects WSS for the
    reverse tunnel and for PTY when a separate gateway is configured.
    ``verify_tls`` controls frontend HTTP and WebSocket certificate verification.
    """

    server_address: str
    token: str = field(repr=False)
    use_tls: bool = True
    gateway_address: Optional[str] = None
    gateway_use_tls: bool = False
    verify_tls: bool = False
    token_provider: Optional[Callable[[], str]] = field(default=None, repr=False)
    communication_margin_seconds: float = ADX_GET_TIMEOUT_BUFFER
    request_max_attempts: int = 3

    def __post_init__(self) -> None:
        if (
            isinstance(self.request_max_attempts, bool)
            or not isinstance(self.request_max_attempts, int)
            or self.request_max_attempts < 1
        ):
            raise ValueError("request_max_attempts must be a positive integer")
        margin = self.communication_margin_seconds
        numeric_margin = isinstance(margin, (int, float)) and not isinstance(margin, bool)
        if not numeric_margin or not math.isfinite(margin) or not 0 <= margin <= 3600:
            raise ValueError("communication_margin_seconds must be finite and between 0 and 3600")
        for field_name in ("server_address", "token"):
            value = getattr(self, field_name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{field_name} must be a non-empty string")
        object.__setattr__(
            self,
            "server_address",
            self.server_address.strip().rstrip("/"),
        )
        if not self.server_address:
            raise ValueError("server_address must be a non-empty string")
        object.__setattr__(self, "token", self.token.strip())
        if self.gateway_address is not None:
            if not isinstance(self.gateway_address, str) or not self.gateway_address.strip():
                raise ValueError("gateway_address must be a non-empty string")
            object.__setattr__(
                self,
                "gateway_address",
                self.gateway_address.strip().rstrip("/"),
            )
            if not self.gateway_address:
                raise ValueError("gateway_address must be a non-empty string")
        for field_name in ("use_tls", "gateway_use_tls", "verify_tls"):
            if not isinstance(getattr(self, field_name), bool):
                raise TypeError(f"{field_name} must be a boolean")
        if self.token_provider is not None and not callable(self.token_provider):
            raise TypeError("token_provider must be callable")

    def resolved_token(self) -> str:
        """Return a fresh token when a provider is configured."""
        token = self.token_provider() if self.token_provider is not None else self.token
        if not isinstance(token, str) or not token.strip():
            raise ValueError("token_provider must return a non-empty string")
        return token.strip()

    @classmethod
    def from_env(
        cls,
        *,
        server_address: Optional[str] = None,
        token: Optional[str] = None,
        verify_tls: bool = False,
    ) -> "ConnectionConfig":
        """Build a snapshot of the current ``ADX_*`` connection settings."""

        gateway_address = os.environ.get("ADX_GATEWAY_ADDRESS", "").strip()
        return cls(
            server_address=server_address or _connection_env("ADX_SERVER_ADDRESS"),
            token=token or _connection_env("ADX_TOKEN"),
            use_tls=_connection_env_flag("ADX_TLS", True),
            gateway_address=gateway_address or None,
            gateway_use_tls=_connection_env_flag("ADX_GATEWAY_TLS", False),
            verify_tls=verify_tls,
            communication_margin_seconds=float(
                os.environ.get("ADX_COMMUNICATION_MARGIN_SECONDS", str(ADX_GET_TIMEOUT_BUFFER))
            ),
            request_max_attempts=int(os.environ.get("ADX_REQUEST_MAX_ATTEMPTS", "3")),
        )


def _normalize_domain_pattern(pattern: str, description: str) -> str:
    if not isinstance(pattern, str):
        raise TypeError(f"{description} patterns must be strings")
    value = pattern.strip().lower()
    if value.endswith("."):
        value = value[:-1]
    wildcard = value.startswith("*.")
    if wildcard:
        value = value[2:]
    if not value or "*" in value or "?" in value:
        raise ValueError(f"invalid {description} pattern: {pattern!r}")
    try:
        value = idna.encode(value, uts46=True).decode("ascii")
    except idna.IDNAError:
        # Preserve the existing DNS-SD-compatible underscore behavior for
        # ASCII owner names while normalizing ordinary IDNs to punycode.
        if any(ord(char) > 127 for char in value):
            raise ValueError(f"invalid {description} pattern: {pattern!r}") from None
    if len(value) > 253:
        raise ValueError(f"invalid {description} pattern: {pattern!r}")
    for label in value.split("."):
        dns_label_invalid = (
            not label
            or len(label) > 63
            or label.startswith("-")
            or label.endswith("-")
            or _DNS_LABEL_PATTERN.fullmatch(label) is None
        )
        if dns_label_invalid:
            raise ValueError(f"invalid {description} pattern: {pattern!r}")
    return f"*.{value}" if wildcard else value


def _normalize_dns_pattern(pattern: str) -> str:
    return _normalize_domain_pattern(pattern, "DNS blacklist")


def _normalize_choice(value: str, name: str, allowed: frozenset[str]) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{name} must be a string")
    normalized = value.strip().lower()
    if normalized not in allowed:
        choices = ", ".join(sorted(allowed))
        raise ValueError(f"{name} must be one of: {choices}")
    return normalized


def _normalize_cidr(value: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("cidr must be a non-empty IPv4 address or CIDR")
    try:
        network = ipaddress.ip_network(value.strip(), strict=False)
    except ValueError as error:
        raise ValueError(f"invalid IPv4 address or CIDR: {value!r}") from error
    if network.version != 4:
        raise ValueError(f"invalid IPv4 address or CIDR: {value!r}")
    return str(network)


@dataclass(frozen=True)
class PortRange:
    """Inclusive TCP or UDP port range.

    Omit ``last`` to select one port. Both endpoints must be in 1..65535.
    """

    first: int
    last: Optional[int] = None

    def __post_init__(self) -> None:
        last = self.first if self.last is None else self.last
        for name, value in (("first", self.first), ("last", last)):
            if isinstance(value, bool) or not isinstance(value, int):
                raise TypeError(f"port range {name} must be an integer")
            if value < 1 or value > 65535:
                raise ValueError(f"port range {name} must be in 1..65535")
        if self.first > last:
            raise ValueError("port range first must not exceed last")
        object.__setattr__(self, "last", last)

    def to_dict(self) -> Dict[str, int]:
        if not (self.last is not None):
            raise AssertionError()
        return {"first": self.first, "last": self.last}


def _normalize_port_range(value: Optional[object], name: str) -> Optional[PortRange]:
    if value is None or isinstance(value, PortRange):
        return value
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an integer, PortRange, or None")
    return PortRange(value)


@dataclass(frozen=True)
class NetworkRule:
    """One IPv4 traffic rule expressed from the environment's point of view.

    ``cidr`` and ``domain`` are mutually exclusive. Omitting both matches any
    peer address. A domain is valid only for egress and may be exact or start
    with ``*.``. ``port_range`` selects the peer port and
    ``environment_port_range`` selects the local environment port.
    """

    action: str = "allow"
    direction: str = "egress"
    protocol: str = "any"
    cidr: Optional[str] = None
    domain: Optional[str] = None
    port_range: Optional[Union[PortRange, int]] = None
    environment_port_range: Optional[Union[PortRange, int]] = None
    priority: int = 100

    def __post_init__(self) -> None:
        action = _normalize_choice(self.action, "action", _NETWORK_ACTIONS)
        direction = _normalize_choice(self.direction, "direction", _NETWORK_DIRECTIONS)
        protocol = _normalize_choice(self.protocol, "protocol", _NETWORK_PROTOCOLS)
        if self.cidr is not None and self.domain is not None:
            raise ValueError("cidr and domain cannot be combined in one rule")
        cidr = _normalize_cidr(self.cidr) if self.cidr is not None else None
        domain = _normalize_domain_pattern(self.domain, "domain") if self.domain is not None else None
        if domain is not None and direction != "egress":
            raise ValueError("domain rules are valid only for egress")
        port_range = _normalize_port_range(self.port_range, "port_range")
        environment_port_range = _normalize_port_range(self.environment_port_range, "environment_port_range")
        if (port_range is not None or environment_port_range is not None) and (protocol not in ("tcp", "udp")):
            raise ValueError("port ranges require protocol='tcp' or 'udp'")
        if isinstance(self.priority, bool) or not isinstance(self.priority, int):
            raise TypeError("priority must be an integer")
        if self.priority < 1 or self.priority > _MAX_USER_RULE_PRIORITY:
            raise ValueError(f"priority must be in 1..{_MAX_USER_RULE_PRIORITY}")
        object.__setattr__(self, "action", action)
        object.__setattr__(self, "direction", direction)
        object.__setattr__(self, "protocol", protocol)
        object.__setattr__(self, "cidr", cidr)
        object.__setattr__(self, "domain", domain)
        object.__setattr__(self, "port_range", port_range)
        object.__setattr__(self, "environment_port_range", environment_port_range)

    def to_dict(self) -> Dict[str, Any]:
        value: Dict[str, Any] = {
            "action": self.action,
            "direction": self.direction,
            "protocol": self.protocol,
            "priority": self.priority,
        }
        peer: Dict[str, Any] = {}
        if self.cidr is not None:
            peer["cidr"] = self.cidr
        if self.domain is not None:
            peer["domain"] = self.domain
        if self.port_range is not None:
            if not (isinstance(self.port_range, PortRange)):
                raise AssertionError()
            peer["portRange"] = self.port_range.to_dict()
        if peer:
            value["peer"] = peer
        if self.environment_port_range is not None:
            if not (isinstance(self.environment_port_range, PortRange)):
                raise AssertionError()
            value["environmentPortRange"] = self.environment_port_range.to_dict()
        return value


@dataclass(frozen=True)
class TrafficPolicy:
    """Generic IPv4 packet policy with independent direction defaults."""

    ingress_default_action: str = "allow"
    egress_default_action: str = "allow"
    rules: Sequence[NetworkRule] = ()
    mode: str = "stateful"

    def __post_init__(self) -> None:
        ingress = _normalize_choice(
            self.ingress_default_action,
            "ingress_default_action",
            _NETWORK_ACTIONS,
        )
        egress = _normalize_choice(
            self.egress_default_action,
            "egress_default_action",
            _NETWORK_ACTIONS,
        )
        mode = _normalize_choice(self.mode, "mode", _TRAFFIC_POLICY_MODES)
        if isinstance(self.rules, (str, bytes)):
            raise TypeError("rules must be a sequence of NetworkRule values")
        rules = tuple(self.rules)
        if len(rules) > _MAX_TRAFFIC_RULES:
            raise ValueError(f"traffic policies support at most {_MAX_TRAFFIC_RULES} rules")
        if any(not isinstance(rule, NetworkRule) for rule in rules):
            raise TypeError("rules must contain only NetworkRule values")
        object.__setattr__(self, "ingress_default_action", ingress)
        object.__setattr__(self, "egress_default_action", egress)
        object.__setattr__(self, "rules", rules)
        object.__setattr__(self, "mode", mode)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "ingressDefaultAction": self.ingress_default_action,
            "egressDefaultAction": self.egress_default_action,
            "mode": self.mode,
            "rules": [rule.to_dict() for rule in self.rules],
        }


@dataclass(frozen=True)
class DNSRule:
    """One exact or leading-wildcard DNS query rule."""

    pattern: str
    action: str = "deny"

    def __post_init__(self) -> None:
        object.__setattr__(self, "action", _normalize_choice(self.action, "action", _NETWORK_ACTIONS))
        object.__setattr__(self, "pattern", _normalize_domain_pattern(self.pattern, "DNS"))

    def to_dict(self) -> Dict[str, str]:
        return {"action": self.action, "pattern": self.pattern}


@dataclass(frozen=True)
class DNSPolicy:
    """DNS query policy evaluated by sandboxd's managed DNS proxy."""

    default_action: str = "allow"
    rules: Sequence[DNSRule] = ()

    def __post_init__(self) -> None:
        default = _normalize_choice(self.default_action, "default_action", _NETWORK_ACTIONS)
        if isinstance(self.rules, (str, bytes)):
            raise TypeError("rules must be a sequence of DNSRule values")
        rules = tuple(self.rules)
        if any(not isinstance(rule, DNSRule) for rule in rules):
            raise TypeError("rules must contain only DNSRule values")
        object.__setattr__(self, "default_action", default)
        object.__setattr__(self, "rules", rules)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "defaultAction": self.default_action,
            "rules": [rule.to_dict() for rule in self.rules],
        }


@dataclass(frozen=True)
class NetworkPolicy:
    """Network policy for environment creation and atomic runtime replacement.

    ``block_network`` denies new environment network flows except the adx
    control proxy and published environment ports required by SDK routes and
    explicit port forwarding. Replies to allowed flows are stateful.
    ``dns_blacklist`` denies conventional DNS queries matching exact names or
    leading ``*.`` suffix patterns. ``traffic`` and ``dns`` expose the generic
    schema v2 policy. Legacy fields and schema v2 sections cannot be mixed.
    """

    block_network: bool = False
    dns_blacklist: Tuple[str, ...] = ()
    traffic: Optional[TrafficPolicy] = None
    dns: Optional[DNSPolicy] = None

    def __post_init__(self) -> None:
        if not isinstance(self.block_network, bool):
            raise TypeError("block_network must be a boolean")
        if isinstance(self.dns_blacklist, (str, bytes)):
            raise TypeError("dns_blacklist must be a sequence of patterns")
        normalized = tuple(dict.fromkeys(_normalize_dns_pattern(item) for item in self.dns_blacklist))
        if self.block_network and normalized:
            raise ValueError("block_network and dns_blacklist cannot be combined")
        network_policy_versions_mixed = (self.block_network or normalized) and (
            self.traffic is not None or self.dns is not None
        )
        if network_policy_versions_mixed:
            raise ValueError("legacy and schema v2 network policies cannot be combined")
        if self.traffic is not None and not isinstance(self.traffic, TrafficPolicy):
            raise TypeError("traffic must be a TrafficPolicy or None")
        if self.dns is not None and not isinstance(self.dns, DNSPolicy):
            raise TypeError("dns must be a DNSPolicy or None")
        object.__setattr__(self, "dns_blacklist", normalized)

    @classmethod
    def block(cls) -> "NetworkPolicy":
        """Deny new flows except required adx and published-port paths."""
        return cls(block_network=True)

    @classmethod
    def deny_dns(cls, *patterns: str) -> "NetworkPolicy":
        """Deny DNS queries matching the supplied domain patterns."""
        if not patterns:
            raise ValueError("deny_dns requires at least one domain pattern")
        return cls(dns_blacklist=patterns)

    @classmethod
    def allowlist(
        cls,
        rules: Sequence[NetworkRule],
        *,
        default_action: str = "deny",
        ingress_default_action: str = "allow",
        mode: str = "stateful",
    ) -> "NetworkPolicy":
        """Allow selected egress rules and apply a default action to the rest."""

        normalized = tuple(rules)
        if not normalized:
            raise ValueError("allowlist requires at least one NetworkRule")
        return cls(
            traffic=TrafficPolicy(
                ingress_default_action=ingress_default_action,
                egress_default_action=default_action,
                rules=normalized,
                mode=mode,
            )
        )

    @property
    def is_empty(self) -> bool:
        return not self.block_network and not self.dns_blacklist and self.traffic is None and self.dns is None

    def to_dict(self) -> Dict[str, Any]:
        result: Dict[str, Any] = {}
        if self.block_network:
            result["blockNetwork"] = True
        if self.dns_blacklist:
            result["dnsBlacklist"] = list(self.dns_blacklist)
        if self.traffic is not None or self.dns is not None:
            result["schemaVersion"] = 2
            if self.traffic is not None:
                result["traffic"] = self.traffic.to_dict()
            if self.dns is not None:
                result["dns"] = self.dns.to_dict()
        return result


@dataclass(frozen=True)
class PortForwarding:
    """Port-forwarding descriptor.

    Port forwarding is requested at environment creation time. The SDK builds
    router URLs as ``http://<gateway>/<safeID>/<port>`` through
    :meth:`adx_environment.Environment.get_port_url`.
    """

    port: int
    protocol: str = "TCP"


@dataclass(frozen=True)
class DataPlaneSecurityPolicy:
    """Per-environment client security for tunnel and port-forwarding.

    Accepted values are ``"tls"`` and ``"tls-token"``. ``None`` inherits the
    server deployment default. Direct access is always ``"tls-token"``.
    """

    tunnel_mode: Optional[str] = None
    port_forward_mode: Optional[str] = None

    def __post_init__(self) -> None:
        for name, value in (
            ("tunnel_mode", self.tunnel_mode),
            ("port_forward_mode", self.port_forward_mode),
        ):
            if value is not None and value not in ("tls", "tls-token"):
                raise ValueError(f"{name} must be 'tls', 'tls-token', or None")

    def to_dict(self) -> Dict[str, str]:
        result: Dict[str, str] = {}
        if self.tunnel_mode is not None:
            result["tunnelSecurityMode"] = self.tunnel_mode
        if self.port_forward_mode is not None:
            result["portForwardSecurityMode"] = self.port_forward_mode
        return result


@dataclass(frozen=True)
class EntryInfo:
    name: str
    path: str
    type: str  # "file" | "dir" | "symlink"
    size: int
    permissions: str
    modified_time: float


class CommandStatus(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    TIMED_OUT = "TIMED_OUT"
    KILLED = "KILLED"


@dataclass(frozen=True)
class CommandResult:
    stdout: str
    stderr: str
    exit_code: Optional[int]
    status: CommandStatus = CommandStatus.SUCCEEDED
    truncated: bool = False
    error_code: Optional[str] = None
    error_message: Optional[str] = None
    stdout_truncated: bool = False
    stderr_truncated: bool = False
    exit_signal: Optional[int] = None
    output_complete: Optional[bool] = None
    stdout_end_reason: Optional[str] = None
    stderr_end_reason: Optional[str] = None


@dataclass(frozen=True)
class EnvironmentFailure:
    """Terminal backend reason, scoped to the current Environment execution."""
    reason: str
    exit_code: Optional[int] = None
    message: str = ""
    probe_failure: Optional[Dict[str, Any]] = None


@dataclass(frozen=True)
class EnvironmentInfo:
    id: str
    state: str  # "running" | "paused" | "failed" | other lifecycle states
    cpu: Optional[int]
    memory: Optional[int]
    image: Optional[str]
    failure: Optional[EnvironmentFailure] = None


@dataclass(frozen=True)
class SnapshotInfo:
    """Stable public identity and aliases of a reusable Snapshot."""

    snapshot_id: str
    names: Tuple[str, ...] = ()


@dataclass(frozen=True)
class PauseResult:
    """Authoritative result of a synchronous environment Pause."""

    environment_id: str
    snapshot_id: str
    size: int
    state: str
    expires_at: Optional[int]


@dataclass(frozen=True)
class ResumeResult:
    """Authoritative result of a synchronous environment Resume."""

    environment_id: str
    state: str
    route_address: str
    function_proxy_id: str
    node_id: str
    port_mappings: Mapping[str, int]


@dataclass(frozen=True)
class LocalRootfs:
    """Root filesystem path on the execution node, prepared by the caller."""

    path: str

    def __post_init__(self) -> None:
        message = "local rootfs path must be absolute without control characters or traversal"
        if not isinstance(self.path, str) or not self.path.startswith("/"):
            raise ValueError(message)
        if (any(ord(char) < 32 or 127 <= ord(char) <= 159 for char in self.path)
                or any(part in (".", "..") for part in self.path.split("/"))):
            raise ValueError(message)


@dataclass(frozen=True)
class S3Config:
    """S3 object storage configuration."""

    endpoint: str
    bucket: str
    object: str
    access_key: Optional[str] = None
    secret_key: Optional[str] = field(default=None, repr=False)

    def __post_init__(self) -> None:
        for field_name in ("endpoint", "bucket", "object"):
            value = getattr(self, field_name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{field_name} must be a non-empty string")

    def to_dict(self) -> Dict[str, Any]:
        d: Dict[str, Any] = {
            "endpoint": self.endpoint,
            "bucket": self.bucket,
            "object": self.object,
        }
        if self.access_key is not None:
            d["accessKey"] = self.access_key
        if self.secret_key is not None:
            d["secretKey"] = self.secret_key
        return d


@dataclass(frozen=True)
class ProcessUser:
    """Numeric user of sandboxd's initial process; omitted preserves the OCI default."""

    uid: int
    gid: int

    def __post_init__(self) -> None:
        for label, value in (("uid", self.uid), ("gid", self.gid)):
            if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value < 4294967295:
                raise ValueError(f"process_user {label} must be an integer from 0 to 4294967294")

    def to_dict(self) -> Dict[str, int]:
        return {"uid": self.uid, "gid": self.gid}


@dataclass(frozen=True)
class CreateOptions:
    """Ownership and permissions for a newly created Local bind directory only."""

    uid: int
    gid: int
    mode: str

    def __post_init__(self) -> None:
        for label, value in (("uid", self.uid), ("gid", self.gid)):
            if type(value) is not int or not 0 <= value < 4294967295:
                raise ValueError(f"create_options {label} must be an integer from 0 to 4294967294")
        if not isinstance(self.mode, str) or re.fullmatch(r"0[0-7]{3}", self.mode) is None:
            raise ValueError("create_options mode must be four octal digits from 0000 to 0777")

    def to_dict(self) -> Dict[str, Any]:
        return {"uid": self.uid, "gid": self.gid, "mode": self.mode}


def _volume_id(value: str) -> None:
    if not isinstance(value, str) or re.fullmatch(r"[A-Za-z0-9._-]{1,256}", value) is None or value in (".", ".."):
        raise ValueError(
            "Volume ID must contain 1–256 ASCII letters, digits, dots, underscores or hyphens; '.' and '..' are invalid"
        )


def _volume_identifier(value: str) -> None:
    nonempty_string = isinstance(value, str) and bool(value.strip())
    if not nonempty_string or len(value.encode()) > 256 or any(ord(c) < 32 or ord(c) == 127 for c in value):
        raise ValueError("Volume identifiers must be nonempty strings of at most 256 bytes without control characters")


@dataclass(frozen=True)
class DirectoryVolumeSource:
    storage_domain: str
    path: str

    def __post_init__(self) -> None:
        _volume_identifier(self.storage_domain)
        bounded_path = isinstance(self.path, str) and len(self.path.encode()) <= 4096
        if (
            not bounded_path
            or any(p in ("", ".", "..") for p in self.path.split("/"))
            or any(ord(c) < 32 or ord(c) == 127 or c == "\\" for c in self.path)
        ):
            raise ValueError("Volume path must be a relative directory without traversal")

    def to_dict(self) -> Dict[str, Any]:
        return {"type": "directory", "storage_domain": self.storage_domain, "path": self.path}


@dataclass(frozen=True)
class VolumeSpec:
    id: str
    source: DirectoryVolumeSource
    access_mode: str = "shared"
    create_if_missing: bool = False
    create_options: Optional[CreateOptions] = None

    def __post_init__(self) -> None:
        _volume_id(self.id)
        if not isinstance(self.source, DirectoryVolumeSource):
            raise ValueError("source must be DirectoryVolumeSource")
        if self.access_mode not in ("shared", "exclusive"):
            raise ValueError("access_mode must be shared or exclusive")
        if not isinstance(self.create_if_missing, bool):
            raise ValueError("create_if_missing must be a boolean")
        if self.create_options is not None and (
            not isinstance(self.create_options, CreateOptions) or not self.create_if_missing
        ):
            raise ValueError("Volume create_options requires create_if_missing and CreateOptions")

    def to_dict(self) -> Dict[str, Any]:
        value = {
            "id": self.id,
            "source": self.source.to_dict(),
            "access_mode": self.access_mode,
            "create_if_missing": self.create_if_missing,
        }
        if self.create_options is not None:
            value["create_options"] = self.create_options.to_dict()
        return value

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "VolumeSpec":
        source = value["source"]
        if source.get("type") != "directory":
            raise ValueError("unsupported Volume source")
        options = value.get("create_options")
        return cls(
            id=value["id"],
            source=DirectoryVolumeSource(storage_domain=source["storage_domain"], path=source["path"]),
            access_mode=value["access_mode"],
            create_if_missing=value["create_if_missing"],
            create_options=None if options is None else CreateOptions(**options),
        )


@dataclass(frozen=True)
class VolumeInfo:
    uid: str
    spec: VolumeSpec
    revision: int
    environment_ids: Tuple[str, ...] = ()
    owner_ids: Tuple[str, ...] = ()
    snapshot_ids: Tuple[str, ...] = ()
    occupancy: Optional[Mapping[str, Any]] = None
    initialization: Optional[Mapping[str, Any]] = None

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "VolumeInfo":
        _volume_identifier(value["uid"])
        if type(value["revision"]) is not int or value["revision"] <= 0:
            raise ValueError("invalid Volume revision")
        return cls(
            uid=value["uid"],
            spec=VolumeSpec.from_dict(value["spec"]),
            revision=value["revision"],
            environment_ids=tuple(value.get("environment_ids", ())),
            owner_ids=tuple(value.get("owner_ids", ())),
            snapshot_ids=tuple(value.get("snapshot_ids", ())),
            occupancy=value.get("occupancy"),
            initialization=value.get("initialization"),
        )


@dataclass(frozen=True)
class Mount:
    """Image/S3 read-only, inline host bind, or managed Volume reference mount.

    ``host_path`` refers to a path visible to the worker (including a mounted
    shared filesystem such as MooseFS). ADX does not mount the filesystem itself.
    Local binds support ``rw`` and optional directory creation. Only verified
    worker roots allow missing parents. Image/S3 sources remain read-only.
    """

    target: str
    image_url: Optional[str] = None
    s3_config: Optional[S3Config] = None
    type: str = "bind"
    host_path: Optional[str] = None
    volume_id: Optional[str] = None
    volume_uid: Optional[str] = None
    options: Sequence[str] = ("ro",)
    create_if_missing: bool = False
    create_options: Optional[CreateOptions] = None

    def __post_init__(self) -> None:
        for label, path in (("target", self.target), ("host_path", self.host_path)):
            if path is None and label == "host_path":
                continue
            if not isinstance(path, str) or not path.startswith("/"):
                raise ValueError(f"{label} must be an absolute path without parent traversal or NUL")
            if "\0" in path or ".." in path.split("/"):
                raise ValueError(f"{label} must be an absolute path without parent traversal or NUL")
        count = sum(source is not None for source in (self.image_url, self.s3_config, self.host_path, self.volume_id))
        if count != 1:
            raise ValueError(
                f"Exactly one of image_url, s3_config, host_path, volume_id must be specified, got {count}"
            )
        if self.volume_uid is not None:
            _volume_identifier(self.volume_uid)
            if self.volume_id is None:
                raise ValueError("volume_uid requires volume_id")
        if self.volume_id is not None:
            _volume_id(self.volume_id)
            if self.type != "bind":
                raise ValueError("Volume references require bind mounts")
        if self.image_url is not None and (not isinstance(self.image_url, str) or not self.image_url.strip()):
            raise ValueError("image_url must be a non-empty string")
        if self.s3_config is not None and not isinstance(self.s3_config, S3Config):
            raise ValueError("s3_config must be an S3Config")
        if self.type not in ("bind", "erofs"):
            raise ValueError(f"type must be 'bind' or 'erofs', got {self.type!r}")
        if isinstance(self.options, str):
            raise ValueError("options must be a sequence of mount flags")
        options = tuple(self.options)
        if any(flag not in {"ro", "rw", "nosuid", "nodev", "noexec", "disable_file_handle_sharing"}
               for flag in options):
            raise ValueError("unsupported mount option")
        if len(set(options)) != len(options) or ("ro" in options and "rw" in options):
            raise ValueError("mount options must be unique and cannot contain both ro and rw")
        if "ro" not in options and "rw" not in options:
            options = ("ro",) + options
        directory_bind = self.type == "bind" and (self.host_path is not None or self.volume_id is not None)
        if "disable_file_handle_sharing" in options and not directory_bind:
            raise ValueError("disable_file_handle_sharing requires a host or Volume bind mount")
        if "rw" in options and not directory_bind:
            raise ValueError("only directory bind mounts may be writable")
        if not isinstance(self.create_if_missing, bool):
            raise ValueError("create_if_missing must be a boolean")
        if self.create_if_missing and (self.host_path is None or self.type != "bind"):
            raise ValueError("create_if_missing requires a local bind mount")
        if self.create_options is not None:
            if not isinstance(self.create_options, CreateOptions):
                raise ValueError("create_options must be CreateOptions")
            if not self.create_if_missing:
                raise ValueError("create_options requires create_if_missing")
        object.__setattr__(self, "options", options)

    def to_dict(self) -> Dict[str, Any]:
        d: Dict[str, Any] = {"type": self.type, "target": self.target, "options": list(self.options)}
        if self.image_url is not None:
            d["image_url"] = self.image_url
        if self.s3_config is not None:
            d["s3_config"] = self.s3_config.to_dict()
        if self.host_path is not None:
            d["host_path"] = self.host_path
            d["create_if_missing"] = self.create_if_missing
        if self.volume_id is not None:
            d["volume_id"] = self.volume_id
        if self.volume_uid is not None:
            d["volume_uid"] = self.volume_uid
        if self.create_options is not None:
            d["create_options"] = self.create_options.to_dict()
        return d


@dataclass(frozen=True)
class NodeInfo:
    id: str
    status: int
    capacity: Mapping[str, float]
    allocatable: Mapping[str, float]
    labels: Mapping[str, Any]


@dataclass(frozen=True)
class CommandInfo:
    pid: Optional[int]
    command: str
    running: bool
    id: str = ""
    status: CommandStatus = CommandStatus.RUNNING
    exit_code: Optional[int] = None
    created_at: Optional[datetime] = None
    started_at: Optional[datetime] = None
    finished_at: Optional[datetime] = None
    exit_signal: Optional[int] = None

    @property
    def command_id(self) -> str:
        return self.id


_ACCESS_METHODS = frozenset({"GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"})
_ACCESS_FORBIDDEN_HEADERS = frozenset(
    {
        "host",
        "content-length",
        "transfer-encoding",
        "connection",
        "upgrade",
        "keep-alive",
        "te",
        "trailer",
        "proxy-connection",
        "expect",
    }
)
_ACCESS_HEADER_TOKEN_CHARS = frozenset("!#$%&'*+-.^_`|~")
_MAX_ACCESS_RULES = 100
_MAX_ACCESS_HOST_BYTES = 253
_MAX_ACCESS_PATH_BYTES = 1024
_MAX_ACCESS_HEADER_NAME_BYTES = 128
_MAX_ACCESS_HEADER_VALUE_BYTES = 8192


def _bounded_ascii(value: object, limit: int) -> TypeGuard[str]:
    return isinstance(value, str) and 0 < len(value) <= limit and value.isascii()


def _validate_access_header(name: object, value: object) -> None:
    if not _bounded_ascii(name, _MAX_ACCESS_HEADER_NAME_BYTES) or not all(
        c.isalnum() or c in _ACCESS_HEADER_TOKEN_CHARS for c in name
    ):
        raise ValueError("request header name must be a valid HTTP header token")
    if name.lower() in _ACCESS_FORBIDDEN_HEADERS:
        raise ValueError(f"request header {name} is a control header and cannot be overridden")
    if (
        not _bounded_ascii(value, _MAX_ACCESS_HEADER_VALUE_BYTES)
        or not value.strip(" \t")
        or any(not (c == "\t" or 0x20 <= ord(c) <= 0x7E) for c in value)
    ):
        raise ValueError(
            f"request header {name} value must be a non-empty printable ASCII string within 8192 bytes"
        )


def _valid_access_host(host: object) -> bool:
    if not _bounded_ascii(host, _MAX_ACCESS_HOST_BYTES):
        return False
    try:
        ipaddress.ip_address(host)
    except ValueError:
        pass
    else:
        return False
    all_numeric = True
    for label in host.split("."):
        if not 1 <= len(label) <= 63 or label.startswith("-") or label.endswith("-"):
            return False
        if not all(c.isalnum() or c == "-" for c in label):
            return False
        if not label.isdigit():
            all_numeric = False
    return not ("." in host and all_numeric)


def _access_same_headers(left: Mapping[str, str], right: Mapping[str, str]) -> bool:
    if len(left) != len(right):
        return False
    for name, value in left.items():
        if not any(
            name.lower() == other.lower() and value == other_value
            for other, other_value in right.items()
        ):
            return False
    return True


def _access_option_overlaps(left: Optional[str], right: Optional[str]) -> bool:
    return left is None or right is None or left == right


@dataclass(frozen=True)
class Rule:
    """One inline egress rule matching an HTTP/1.1 request.

    Use only non-secret ``set_request_headers`` values. The Environment
    record stores them as plain configuration. The SDK omits them from
    ``repr`` and validation errors.
    """

    host: str
    port: int = 80
    method: Optional[str] = None
    path_exact: Optional[str] = None
    set_request_headers: Mapping[str, str] = field(default_factory=dict, repr=False)

    def __post_init__(self) -> None:
        if not _valid_access_host(self.host):
            raise ValueError("rule host must be an exact domain within 253 ASCII hostname bytes")
        if isinstance(self.port, bool) or not isinstance(self.port, int) or not 1 <= self.port <= 65535:
            raise ValueError("rule port must be an integer from 1 through 65535")
        if self.method is not None and (
            not isinstance(self.method, str) or self.method not in _ACCESS_METHODS
        ):
            raise ValueError("method must be an uppercase HTTP verb")
        if self.path_exact is not None:
            path = self.path_exact
            if not _bounded_ascii(path, _MAX_ACCESS_PATH_BYTES) or not path.startswith("/") or any(
                c == "?" or not 0x21 <= ord(c) <= 0x7E for c in path
            ):
                raise ValueError(
                    "path_exact must start with /, exclude query strings, and stay within 1024 printable bytes"
                )
        headers = self.set_request_headers
        if not isinstance(headers, Mapping):
            raise TypeError("set_request_headers must map header names to strings")
        copied: Dict[str, str] = {}
        seen: set[str] = set()
        for name, value in headers.items():
            _validate_access_header(name, value)
            lowered = name.lower()
            if lowered in seen:
                raise ValueError(f"duplicate request header name {name} (names are case-insensitive)")
            seen.add(lowered)
            copied[name] = value
        object.__setattr__(self, "set_request_headers", MappingProxyType(copied))

    @classmethod
    def http(
        cls,
        host: str,
        *,
        port: int = 80,
        method: Optional[str] = None,
        path_exact: Optional[str] = None,
        set_request_headers: Optional[Mapping[str, str]] = None,
    ) -> "Rule":
        """Build a rule matching an HTTP/1.1 request to ``host``."""
        return cls(
            host=host,
            port=port,
            method=method,
            path_exact=path_exact,
            set_request_headers={} if set_request_headers is None else set_request_headers,
        )

    def to_dict(self) -> Dict[str, Any]:
        match: Dict[str, Any] = {"scheme": "http", "host": self.host, "port": self.port}
        if self.method is not None:
            match["method"] = self.method
        if self.path_exact is not None:
            match["pathExact"] = self.path_exact
        result: Dict[str, Any] = {"match": match}
        if self.set_request_headers:
            result["setRequestHeaders"] = dict(self.set_request_headers)
        return result


def _access_rules_overlap(left: Rule, right: Rule) -> bool:
    return (
        left.host.lower() == right.host.lower()
        and left.port == right.port
        and _access_option_overlaps(left.method, right.method)
        and _access_option_overlaps(left.path_exact, right.path_exact)
    )


@dataclass(frozen=True)
class Access:
    """Inline egress access configuration for one Environment.

    Configure exact HTTP targets with Access(rules=[...]). Other targets
    retain their network policy. Set only non-secret request headers.
    """

    rules: Sequence[Rule] = field(default_factory=tuple, repr=False)

    def __post_init__(self) -> None:
        raw = self.rules
        if isinstance(raw, (str, bytes)) or not isinstance(raw, Sequence):
            raise TypeError("rules must be a sequence of Rule objects")
        rules = tuple(raw)
        if not all(isinstance(rule, Rule) for rule in rules):
            raise TypeError("rules must contain only Rule objects")
        if not rules or len(rules) > _MAX_ACCESS_RULES:
            raise ValueError("inlinePolicy must carry 1..=100 rules")
        for left, right in combinations(rules, 2):
            if _access_rules_overlap(left, right) and not _access_same_headers(
                left.set_request_headers, right.set_request_headers
            ):
                raise ValueError(
                    "rules that can match the same request must set the same request headers"
                )
        object.__setattr__(self, "rules", rules)

    def __repr__(self) -> str:
        return f"Access(rules={list(self.rules)!r})"

    def to_dict(self) -> Dict[str, Any]:
        return {"inlinePolicy": {"rules": [rule.to_dict() for rule in self.rules]}}
