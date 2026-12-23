"""Execution context exposed to recipes and hooks."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from .errors import ResolutionError
from .resolve import resolve_value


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
        # In PREVALIDATE, an object planned for creation has no external id yet.
        self.allow_missing_object_ids = False

    def resolve_path(self, path: str) -> Any:
        parts = path.split(".")
        root = parts[0]
        if root == "inputs":
            if len(parts) == 1:
                return self.inputs
            return _traverse(self.inputs, parts[1:], path)
        if root == "objects":
            if len(parts) < 2:
                raise ResolutionError(f"Invalid object reference {path!r}")
            key = parts[1]
            if key not in self.objects:
                raise ResolutionError(
                    f"Cannot resolve {path!r}: object {key!r} has not been processed"
                )
            result = self.objects[key]
            if len(parts) == 2:
                return result
            field = parts[1 + 1]
            if field == "id":
                if result.external_id is None:
                    if self.allow_missing_object_ids:
                        current = None
                    else:
                        raise ResolutionError(
                            f"Cannot resolve {path!r}: object {key!r} has no external id"
                        )
                else:
                    current = result.external_id
                return _traverse(current, parts[3:], path)
            fields = {
                "exists": result.external_id is not None,
                "action": result.action.value,
                "payload": result.payload,
                "current": result.current,
            }
            if field not in fields:
                raise ResolutionError(
                    f"Cannot resolve {path!r}: unknown object result field {field!r}"
                )
            current = fields[field]
            return _traverse(current, parts[3:], path)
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
