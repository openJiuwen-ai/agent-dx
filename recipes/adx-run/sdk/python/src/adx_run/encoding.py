"""Wire encodings for target URNs, binding identifiers and first-flight parameters.

Reproduces the Rust encoders byte-for-byte: URN segments and
``X-ADX-Binding-Id`` follow ``crates/core/src/target.rs::encode`` (safe set
``A-Za-z0-9 * - . _``, space → ``%20`` never ``+``, ``~`` escaped);
``X-ADX-Parameters`` follows ``crates/core/src/parameters.rs`` (form
encoding, ``+`` means space).
"""

from __future__ import annotations

from typing import Mapping
from urllib.parse import parse_qsl, unquote

from .errors import PlanValidationError
from .validation import IDENTIFIER_BYTES, validate_identifier, validate_parameters

TARGET_URN_PREFIX = "urn:adx:template"
BINDING_ID_HEADER = "x-adx-binding-id"
PARAMETERS_HEADER = "x-adx-parameters"

_SEGMENT_SAFE = frozenset(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789*-._"
)
_PARAMETERS_INPUT_BYTES = 65536
_ASCII_WHITESPACE = frozenset(" \t\n\r\x0b\x0c")


def encode_segment(value: str) -> str:
    """Percent-encode one URN or binding-id segment (byte-for-byte Rust parity)."""
    output: list[str] = []
    for byte in value.encode("utf-8"):
        character = chr(byte)
        if character in _SEGMENT_SAFE:
            output.append(character)
        else:
            output.append(f"%{byte:02X}")
    return "".join(output)


def decode_segment(value: str, label: str) -> str:
    """Strictly percent-decode one segment, then apply the identifier rules."""
    decoded = decode_percent(value, label)
    validate_identifier(decoded, label)
    return decoded


def decode_percent(value: str, label: str) -> str:
    """Decode ``%XX`` escapes strictly; malformed escapes are rejected."""
    if not value.isascii():
        _fail_encoding(f"{label} must be ASCII percent-encoded text")
    output = bytearray()
    index = 0
    while index < len(value):
        character = value[index]
        if character != "%":
            output.extend(character.encode("ascii"))
            index += 1
            continue
        if index + 2 >= len(value) or not _is_hex(value[index + 1]) or not _is_hex(value[index + 2]):
            _fail_encoding(f"invalid percent escape in {label}")
        output.append(int(value[index + 1:index + 3], 16))
        index += 3
    try:
        return output.decode("utf-8")
    except UnicodeDecodeError:
        _fail_encoding(f"{label} must decode to valid UTF-8")
        raise  # pragma: no cover - _fail_encoding always raises


def _is_hex(character: str) -> bool:
    return character in "0123456789abcdefABCDEF"


def build_target_urn(name: str, reference: str) -> str:
    """Build the managed template target URN with encoded segments."""
    return f"{TARGET_URN_PREFIX}:{encode_segment(name)}:{encode_segment(reference)}"


def encode_binding_id(binding_id: str) -> str:
    """Validate then percent-encode a binding id for the request header."""
    validate_identifier(binding_id, "binding_id")
    return encode_segment(binding_id)


def decode_binding_id(value: str) -> str:
    """Decode a response ``X-ADX-Binding-Id``.

    Mirrors ``target.rs::decode_binding_id`` (ASCII, ≤ ``512*3`` chars, no
    bare whitespace/commas, strict escapes, identifier rules).
    """
    if not value.isascii() or len(value) > IDENTIFIER_BYTES * 3:
        _fail_encoding("binding_id must be a single percent-encoded identifier")
    if any(character in _ASCII_WHITESPACE or character == "," for character in value):
        _fail_encoding("binding_id must be a single percent-encoded identifier")
    return decode_segment(value, "binding_id")


def _form_encode(value: str) -> str:
    """Standard form encoding: ``+`` for spaces, ``%2B`` for literal plus."""
    output: list[str] = []
    for byte in value.encode("utf-8"):
        character = chr(byte)
        if character in _SEGMENT_SAFE:
            output.append(character)
        elif character == " ":
            output.append("+")
        else:
            output.append(f"%{byte:02X}")
    return "".join(output)


def encode_parameters(parameters: Mapping[str, str]) -> str:
    """Encode binding parameters as the ``X-ADX-Parameters`` header value."""
    validate_parameters(parameters)
    header = "&".join(f"{_form_encode(key)}={_form_encode(value)}" for key, value in parameters.items())
    if len(header.encode("utf-8")) > _PARAMETERS_INPUT_BYTES:
        # The server rejects a first flight over its 64 KiB header limit; the
        # same bound applies to what this side builds (parse_parameters too).
        _fail_encoding("parameters exceed size limit")
    return header


def parse_parameters(header: str) -> dict[str, str]:
    """Parse ``X-ADX-Parameters`` with server strictness.

    ≤65536 bytes, ``key=value`` pairs, strict ``%XX``, ``+`` = space, no
    duplicates.
    """
    if len(header.encode("utf-8")) > _PARAMETERS_INPUT_BYTES:
        _fail_encoding("parameters exceed size limit")
    if not header:
        return {}
    parameters: dict[str, str] = {}
    for pair in header.split("&"):
        key, separator, value = pair.partition("=")
        if not separator:
            _fail_encoding("parameters require key=value pairs")
        decoded_key = _decode_form_component(key)
        decoded_value = _decode_form_component(value)
        if decoded_key in parameters:
            _fail_encoding("duplicate parameter name")
        parameters[decoded_key] = decoded_value
    validate_parameters(parameters)
    return parameters


def _decode_form_component(component: str) -> str:
    for index, character in enumerate(component):
        if character != "%":
            continue
        if (
            index + 2 >= len(component)
            or not _is_hex(component[index + 1])
            or not _is_hex(component[index + 2])
        ):
            _fail_encoding("invalid parameter escape")
    decoded = component.replace("+", " ")
    try:
        return unquote(decoded, encoding="utf-8", errors="strict")
    except UnicodeDecodeError:
        _fail_encoding("parameters must be UTF-8")
        raise  # pragma: no cover


def validate_business_path(path: str) -> None:
    """Validate a business path (optional query) for ``/agent/http``.

    Mirrors the CLI — absolute, no ``//``/``#``/backslash/control, no
    ``.``/``..`` (post ``%2e`` folding), no ``target``/``port`` query keys.
    """
    if not isinstance(path, str) or not path:
        _fail_encoding("path must be a nonempty absolute path")
    main, _, query = path.partition("?")
    has_control_character = any(
        character in _ASCII_WHITESPACE or ord(character) < 0x20 or ord(character) == 0x7F
        for character in path
    )
    if not main.startswith("/") or main.startswith("//") or "#" in path:
        _fail_encoding("path must be an absolute Harness path, optionally with a business query")
    if "\\" in path or has_control_character:
        _fail_encoding("path must be an absolute Harness path, optionally with a business query")
    for segment in main.split("/"):
        folded = segment.lower().replace("%2e", ".")
        if folded in (".", ".."):
            _fail_encoding("path must be an absolute Harness path, optionally with a business query")
    for key, _ in parse_qsl(query, keep_blank_values=True):
        if key in ("target", "port"):
            _fail_encoding("business query cannot contain target or port")


def _fail_encoding(message: str) -> None:
    raise PlanValidationError(message)
