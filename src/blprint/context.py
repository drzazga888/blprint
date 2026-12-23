"""Execution context exposed to recipes and hooks."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from .errors import ResolutionError, UnresolvedObjectError
from .resolve import resolve_value

PLANNED_ID_PREFIX = "__blprint_planned_id__:"


def planned_id(key: str) -> str:
    return f"{PLANNED_ID_PREFIX}{key}"


def has_planned_id(value: Any) -> bool:
    """Return true if ``value`` contains a preflight planned-id placeholder."""
    if isinstance(value, str):
        return PLANNED_ID_PREFIX in value
    if isinstance(value, Mapping):
        return any(
            has_planned_id(key) or has_planned_id(item)
            for key, item in value.items()
        )
    if isinstance(value, (list, tuple, set, frozenset)):
        return any(has_planned_id(item) for item in value)
    return False


def _traverse(current: Any, segments: list[str], original_path: str) -> Any:
    for segment in segments:
        if isinstance(current, Mapping):
            if segment in current:
                current = current[segment]
                continue
            raise ResolutionError(
                f"Cannot resolve {original_path!r}: missing key {segment!r}"
            )
        if isinstance(current, (list, tuple)):
            try:
                index = int(segment)
            except ValueError as exc:
                raise ResolutionError(
                    f"Cannot resolve {original_path!r}: invalid list index {segment!r}"
                ) from exc
            try:
                current = current[index]
            except IndexError as exc:
                raise ResolutionError(
                    f"Cannot resolve {original_path!r}: index {index} out of range"
                ) from exc
            continue
        if hasattr(current, segment):
            current = getattr(current, segment)
            continue
        raise ResolutionError(
            f"Cannot resolve {original_path!r}: missing attribute {segment!r}"
        )
    return current


class Context:
    """Runtime context: inputs, computed values, and object results."""

    def __init__(self, inputs: Any = None) -> None:
        self.inputs = inputs
        self.computed: dict[str, Any] = {}
        self.objects: dict[str, Any] = {}
        self.report: Any = None
        # In PLAN, an object planned for creation has no external id yet.
        self.allow_missing_object_ids = False
        # During APPLY preflight, missing ids are replaced with placeholders so
        # dependent payloads can still be resolved and validated.
        self.use_planned_placeholders = False

    def resolve_path(self, path: str) -> Any:
        parts = path.split(".")
        root = parts[0]
        if root == "inputs":
            if len(parts) == 1:
                return self.inputs
            return _traverse(self.inputs, parts[1:], path)
        if root == "objects":
            if len(parts) != 3 or parts[2] != "id":
                raise ResolutionError(
                    "Object references must use the form objects.<key>.id"
                )
            key = parts[1]
            if key not in self.objects:
                raise ResolutionError(
                    f"Cannot resolve {path!r}: object {key!r} has not been processed"
                )
            result = self.objects[key]
            if result.external_id is None:
                if self.use_planned_placeholders:
                    return planned_id(key)
                if self.allow_missing_object_ids:
                    raise UnresolvedObjectError(key)
                raise ResolutionError(
                    f"Cannot resolve {path!r}: object {key!r} has no external id"
                )
            return result.external_id
        if root not in self.computed:
            raise ResolutionError(
                f"Cannot resolve {path!r}: computed value {root!r} is not available"
            )
        return _traverse(self.computed[root], parts[1:], path)

    def resolve(self, value: Any) -> Any:
        """Resolve all Refs and templates inside ``value``."""
        return resolve_value(value, self)

    def __getitem__(self, name: str) -> Any:
        return self.computed[name]

    def get(self, name: str, default: Any = None) -> Any:
        return self.computed.get(name, default)

    def __getattr__(self, name: str) -> Any:
        computed = self.__dict__.get("computed", {})
        if name in computed:
            return computed[name]
        raise AttributeError(name)

    def __contains__(self, name: str) -> bool:
        return name in self.computed


__all__ = ["Context"]
