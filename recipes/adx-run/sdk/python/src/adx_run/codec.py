"""Declarative JSON codec for the mirror dataclasses.

Each class declares ``_JSON_FIELDS``: an ordered tuple of (dataclass field,
JSON key, (parser, skip, serialize)) where the three slots say how to parse
the key, when to skip emitting it, and how to serialize the value. The
:meth:`JsonCodec.from_json` / :meth:`JsonCodec.to_json` drivers interpret the
table so the mirror classes do not hand-write mechanical field forwarding.
Classes with genuinely custom wire shapes (TemplateRef, AliasSnapshot,
PausePolicy, Scope, TemplateDraft, Mount, VolumeSpec) keep hand-written
methods.

Skip rules mirror the Rust ``skip_serializing_if`` defaults:
``None`` (always emit), ``"if_false"``, ``"if_none"``, ``"if_empty"``.
Serialize slots: ``None`` (plain value), ``"string_list"`` (tuple → list),
``"nested"`` / ``"nested_list"`` (recurse into ``to_json``).
"""

from __future__ import annotations

import dataclasses
from typing import Any, Callable, ClassVar, Mapping

from .errors import PlanValidationError

# A parser: (data dict, JSON key, label) -> value; raises PlanValidationError.
Parser = Callable[[Mapping[str, Any], str, str], Any]


class JsonCodec:
    """Table-driven ``from_json``/``to_json`` for mirror dataclasses.

    Subclasses are frozen dataclasses that define ``_JSON_FIELDS`` and
    (optionally) ``_JSON_LABEL`` (the error-message prefix, defaults to the
    first JSON key).
    """

    _JSON_FIELDS: ClassVar[tuple[tuple[str, str, tuple[Any, ...]], ...]] = ()
    _JSON_LABEL: ClassVar[str] = ""

    @classmethod
    def _label(cls) -> str:
        return cls._JSON_LABEL or (cls._JSON_FIELDS[0][1] if cls._JSON_FIELDS else cls.__name__.lower())

    @classmethod
    def from_json(cls, data: Any, *, ignore_unknown: bool = False) -> Any:
        """Validate declared fields. Only response readers may ignore extra keys."""
        if not isinstance(data, dict):
            raise PlanValidationError(f"{cls._label()} must be a JSON object")
        label = cls._label()
        kwargs: dict[str, Any] = {}
        for field_name, json_key, spec in cls._JSON_FIELDS:
            parser, _skip, _serialize_mode = spec
            kwargs[field_name] = parser(data, json_key, label)
        if not ignore_unknown:
            known = {item.name for item in dataclasses.fields(cls)}
            unknown = sorted(set(data) - known)
            if unknown:
                raise PlanValidationError(f"{label} has unknown field(s): {', '.join(unknown)}")
        return cls(**kwargs)

    def to_json(self) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for field_name, json_key, spec in self._JSON_FIELDS:
            _parser, skip, serialize_mode = spec
            value = getattr(self, field_name)
            if skip == "if_false" and value is False:
                continue
            if skip == "if_none" and value is None:
                continue
            if skip == "if_empty" and not value:
                continue
            result[json_key] = _serialize(value, serialize_mode)
        return result


def _serialize(value: Any, mode: str | None) -> Any:
    if mode == "string_list":
        return list(value)
    if mode == "nested":
        return value.to_json()
    if mode == "nested_list":
        return [item.to_json() for item in value]
    return value


# ------------------------------------------------------------ parsers


def _string(data: Mapping[str, Any], key: str, label: str) -> str:
    value = data.get(key)
    if not isinstance(value, str):
        raise PlanValidationError(f"{label}.{key} must be a string")
    return value


def _string_or_default(default: str) -> Parser:
    def parse(data: Mapping[str, Any], key: str, label: str) -> str:
        value = data.get(key, default)
        if not isinstance(value, str):
            raise PlanValidationError(f"{label}.{key} must be a string")
        return value

    return parse


def _optional_string(data: Mapping[str, Any], key: str, label: str) -> str | None:
    if key not in data or data[key] is None:
        return None
    return _string(data, key, label)


def _integer(data: Mapping[str, Any], key: str, label: str) -> int:
    value = data.get(key)
    if isinstance(value, bool) or not isinstance(value, int):
        raise PlanValidationError(f"{label}.{key} must be an integer")
    return value


def _optional_integer(data: Mapping[str, Any], key: str, label: str) -> int | None:
    if key not in data or data[key] is None:
        return None
    return _integer(data, key, label)


def _integer_or_default(default: int) -> Parser:
    """A Rust ``#[serde(default)]`` integer: a missing key takes the default, a present one must be an integer."""

    def parse(data: Mapping[str, Any], key: str, label: str) -> int:
        if key not in data:
            return default
        return _integer(data, key, label)

    return parse


def _boolean(default: bool = False) -> Parser:
    def parse(data: Mapping[str, Any], key: str, label: str) -> bool:
        if key not in data or data[key] is None:
            return default
        value = data[key]
        if not isinstance(value, bool):
            raise PlanValidationError(f"{label}.{key} must be a boolean")
        return value

    return parse


def _enum(values: tuple[str, ...], default: str) -> Parser:
    def parse(data: Mapping[str, Any], key: str, label: str) -> str:
        if key not in data or data[key] is None:
            return default
        value = data[key]
        if not isinstance(value, str) or value not in values:
            raise PlanValidationError(f"{label}.{key} must be one of: {', '.join(values)}")
        return value

    return parse


def _string_tuple(data: Mapping[str, Any], key: str, label: str) -> tuple[str, ...]:
    value = data.get(key, [])
    if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
        raise PlanValidationError(f"{label}.{key} must be a list of strings")
    return tuple(value)


def _nested(cls: type) -> Parser:
    def parse(data: Mapping[str, Any], key: str, label: str) -> Any:
        value = data.get(key)
        return None if value is None else cls.from_json(value)

    return parse


def _nested_list(cls: type) -> Parser:
    def parse(data: Mapping[str, Any], key: str, label: str) -> tuple[Any, ...]:
        value = data.get(key, [])
        if not isinstance(value, list):
            raise PlanValidationError(f"{label}.{key} must be a list")
        return tuple(cls.from_json(item) for item in value)

    return parse
