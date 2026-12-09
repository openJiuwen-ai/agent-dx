"""Connection settings aligned with the ``adx`` CLI environment variables.

Resolution order mirrors the CLI: environment variables, then the explicit
JSON config file (``ADX_CONFIG``), then defaults. Credentials never appear in
``repr`` output or error text.
"""

from __future__ import annotations

import json
import math
import os
import ssl
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping
from urllib.parse import urlsplit

import httpx

from .errors import ConfigError

DEFAULT_ENDPOINT = "https://localhost:8443"
DEFAULT_TIMEOUT_SECONDS = 60.0
CONNECT_TIMEOUT_SECONDS = 3.0

_ENV_ENDPOINT = "ADX_SERVER_ADDRESS"
_ENV_TOKEN = "ADX_TOKEN"
_ENV_CA_CERT = "ADX_CA_CERT"
_ENV_TIMEOUT_SECONDS = "ADX_TIMEOUT_SECONDS"
_ENV_ALLOW_HTTP = "ADX_ALLOW_HTTP"
_ENV_CONFIG = "ADX_CONFIG"

#: The CLI's config file fields. ``ssh_address`` / ``ssh_identity`` only serve
#: the CLI's ``ssh`` command: a file written for the CLI stays valid here.
#: Every other key fails closed.
CONFIG_FILE_FIELDS = frozenset(
    {"endpoint", "token_file", "ca", "timeout_seconds", "allow_http", "ssh_address", "ssh_identity"}
)


@dataclass
class ConnectionConfig:
    """Validated connection settings for one adx-run-ingress endpoint."""

    endpoint: str
    token: str = ""
    ca: str | None = None
    timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS
    allow_http: bool = False

    def __post_init__(self) -> None:
        self._validate()

    def _validate(self) -> None:
        split = urlsplit(self.endpoint)
        scheme_allowed = split.scheme == "https" or (self.allow_http and split.scheme == "http")
        url_shape_ok = (
            not split.username
            and not split.password
            and split.path in ("", "/")
            and not split.query
            and not split.fragment
        )
        if not scheme_allowed or not split.hostname or not url_shape_ok:
            raise ConfigError(
                "endpoint must be an HTTPS origin; plaintext HTTP requires explicit allow_http"
            )
        if any(ord(character) < 32 or ord(character) == 127 for character in self.token):
            raise ConfigError("credentials must not contain control characters")
        if self.ca is not None and not self.ca:
            raise ConfigError("ca path must not be empty; unset it to use the default trust store")
        if isinstance(self.timeout_seconds, bool) or not isinstance(self.timeout_seconds, (int, float)):
            raise ConfigError("request timeout must be a number")
        if not math.isfinite(self.timeout_seconds) or self.timeout_seconds <= 0:
            # NaN and infinities would make httpx wait forever (or not at all).
            raise ConfigError("request timeout must be a positive finite number")

    def __repr__(self) -> str:
        token = "[redacted]" if self.token else ""
        return (
            f"ConnectionConfig(endpoint={self.endpoint!r}, token={token!r}, ca={self.ca!r}, "
            f"timeout_seconds={self.timeout_seconds!r}, allow_http={self.allow_http!r})"
        )

    @classmethod
    def from_env(
        cls,
        env: Mapping[str, str] | None = None,
        *,
        config_file: str | Path | None = None,
    ) -> "ConnectionConfig":
        """Build a configuration from the environment, the config file and defaults."""
        source = os.environ if env is None else env
        file_data = _read_config_file(config_file or source.get(_ENV_CONFIG))
        # An empty environment variable is an explicit empty value, like the
        # CLI's ``Some("")``: it never falls back to the file, whose saved
        # credentials must not follow an endpoint the variable switched to.
        endpoint = (
            source[_ENV_ENDPOINT]
            if _ENV_ENDPOINT in source
            else file_data.get("endpoint") or DEFAULT_ENDPOINT
        )
        token = source[_ENV_TOKEN] if _ENV_TOKEN in source else _read_token_file(file_data.get("token_file"))
        timeout_seconds = _resolve_timeout(source.get(_ENV_TIMEOUT_SECONDS), file_data.get("timeout_seconds"))
        allow_http = _resolve_allow_http(source.get(_ENV_ALLOW_HTTP), file_data.get("allow_http"))
        ca = source[_ENV_CA_CERT] if _ENV_CA_CERT in source else file_data.get("ca")
        return cls(
            endpoint=endpoint,
            token=token,
            ca=ca,
            timeout_seconds=timeout_seconds,
            allow_http=allow_http,
        )

    def build_client(self, transport: httpx.AsyncBaseTransport | None = None) -> httpx.AsyncClient:
        """One async client for the whole SDK lifetime: no redirects, direct connections."""
        return httpx.AsyncClient(
            base_url=self.endpoint,
            verify=tls_verify(self.ca),
            timeout=httpx.Timeout(self.timeout_seconds, connect=min(CONNECT_TIMEOUT_SECONDS, self.timeout_seconds)),
            follow_redirects=False,
            trust_env=False,
            transport=transport,
        )


def tls_verify(ca: str | None) -> ssl.SSLContext | bool:
    """The httpx ``verify`` value: a private CA file becomes an SSL context.

    Like ``verify=<file>`` in httpx and requests, the file is then the only
    trust anchor. httpx deprecates ``verify=<str>``; this is the context it
    used to build from that path.
    """
    return ssl.create_default_context(cafile=ca) if ca else True


def _read_config_file(path: str | Path | None) -> dict[str, Any]:
    if path is None:
        return {}
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise ConfigError(f"invalid CLI JSON configuration: {error}") from error
    if not isinstance(data, dict):
        raise ConfigError("invalid CLI JSON configuration: expected an object")
    unknown = sorted(set(data) - CONFIG_FILE_FIELDS)
    if unknown:
        raise ConfigError(f"configuration has unknown field(s): {', '.join(unknown)}")
    return data


def _read_token_file(path: str | Path | None) -> str:
    if path is None:
        return ""
    try:
        return Path(path).read_text(encoding="utf-8").rstrip("\r\n")
    except OSError as error:
        raise ConfigError(f"cannot read token file: {error}") from error


def _resolve_timeout(env_value: str | None, file_value: Any) -> float:
    raw = env_value if env_value is not None else file_value
    if raw is None:
        return DEFAULT_TIMEOUT_SECONDS
    if env_value is None and (isinstance(raw, bool) or not isinstance(raw, int)):
        # The file's value follows the CLI's u64: a JSON number, not a string,
        # a bool or a float.
        raise ConfigError(f"invalid timeout_seconds in the config file: {raw!r}")
    try:
        timeout = float(raw)
    except (TypeError, ValueError) as error:
        raise ConfigError(f"invalid {_ENV_TIMEOUT_SECONDS}: {raw!r}") from error
    if not math.isfinite(timeout) or timeout <= 0:
        # "nan"/"inf"/"1e309" parse as floats; none of them is a deadline.
        raise ConfigError("request timeout must be a positive finite number")
    return timeout


def _resolve_allow_http(env_value: str | None, file_value: Any) -> bool:
    raw = env_value if env_value is not None else file_value
    if raw is None:
        return False
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, str) and raw.lower() in ("true", "false"):
        return raw.lower() == "true"
    raise ConfigError(f"invalid {_ENV_ALLOW_HTTP}: {raw!r}")
