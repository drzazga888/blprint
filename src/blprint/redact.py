"""JSON conversion and masking of sensitive values."""

from __future__ import annotations

import dataclasses
import json
import math
from collections.abc import Iterable, Mapping
from enum import Enum
from typing import Any

from .values import UNSET, Unknown

MASK = "***"

#: Shorter values are masked by path only: replacing every "a" or "1" in a
#: report would destroy it without protecting anything.
MIN_SECRET_LENGTH = 4


def json_safe(value: Any) -> Any:
    """Convert arbitrary values into JSON-compatible primitives."""
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, Unknown):
        return "(known after apply)"
    if isinstance(value, Enum):
        return json_safe(value.value)
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else str(value)
    if isinstance(value, str):
        return value
    if isinstance(value, Mapping):
        return {
            str(key): json_safe(item)
            for key, item in value.items()
            if item is not UNSET
        }
    if isinstance(value, (list, tuple, set, frozenset)):
        return [json_safe(item) for item in value]
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {
            item.name: json_safe(getattr(value, item.name))
            for item in dataclasses.fields(value)
            if getattr(value, item.name) is not UNSET
        }
    if hasattr(type(value), "model_dump"):
        return json_safe(value.model_dump())
    return str(value)


def _at_path(value: Any, segments: list[str]) -> Iterable[Any]:
    if not segments:
        yield value
    elif isinstance(value, Mapping):
        if segments[0] in value:
            yield from _at_path(value[segments[0]], segments[1:])
    elif isinstance(value, (list, tuple)):
        for item in value:
            yield from _at_path(item, segments)


def _mask_path(value: Any, segments: list[str]) -> Any:
    if not segments:
        return value if value is None else MASK
    if isinstance(value, dict):
        if segments[0] not in value:
            return value
        return {
            **value,
            segments[0]: _mask_path(value[segments[0]], segments[1:]),
        }
    if isinstance(value, list):
        return [_mask_path(item, segments) for item in value]
    return value


class Redactor:
    """Masks values by field path and every later occurrence by content.

    Masking by content covers secrets that travel: into other objects through a
    ``Ref``, into adapter error messages, or into outputs.
    """

    def __init__(self) -> None:
        self._secrets: set[str] = set()

    def add(self, value: Any) -> None:
        """Remember every scalar inside ``value`` as a secret."""
        if isinstance(value, Unknown) or value is None or isinstance(value, bool):
            return
        safe = json_safe(value)
        if isinstance(safe, dict):
            for item in safe.values():
                self.add(item)
        elif isinstance(safe, list):
            for item in safe:
                self.add(item)
        elif safe is not None and len(str(safe)) >= MIN_SECRET_LENGTH:
            text = str(safe)
            # Error messages often quote payloads as JSON or repr().
            self._secrets.update(
                (text, json.dumps(text)[1:-1], repr(text)[1:-1])
            )

    def add_paths(self, data: Any, paths: Iterable[str]) -> None:
        for path in paths:
            for value in _at_path(data, path.split(".")):
                self.add(value)

    def text(self, value: str) -> str:
        for secret in sorted(self._secrets, key=len, reverse=True):
            value = value.replace(secret, MASK)
        return value

    def data(self, value: Any, paths: Iterable[str] = ()) -> Any:
        """Return a JSON-safe, masked copy."""
        safe = json_safe(value)
        for path in paths:
            safe = _mask_path(safe, path.split("."))
        return self._mask_values(safe) if self._secrets else safe

    def _mask_values(self, value: Any) -> Any:
        if isinstance(value, str):
            return self.text(value)
        if isinstance(value, dict):
            return {key: self._mask_values(item) for key, item in value.items()}
        if isinstance(value, list):
            return [self._mask_values(item) for item in value]
        if value is not None and str(value) in self._secrets:
            return MASK
        return value


__all__ = ["MASK", "Redactor", "json_safe"]
