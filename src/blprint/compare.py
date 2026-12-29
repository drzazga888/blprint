"""Comparison of desired and current object state."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from .errors import LifecycleError, RecipeError
from .model import FieldChange


def merge(current: Any, desired: Any) -> Any:
    """Deep-merge mappings and union lists, preserving foreign content."""
    if isinstance(current, Mapping) and isinstance(desired, Mapping):
        merged = dict(current)
        for key, value in desired.items():
            merged[key] = merge(current[key], value) if key in current else value
        return merged
    if isinstance(current, (list, tuple)) and isinstance(desired, (list, tuple)):
        return [*current, *(item for item in desired if item not in current)]
    return desired


def _contains(current: Any, desired: Any) -> bool:
    """True if merging ``desired`` into ``current`` changes nothing."""
    if isinstance(current, Mapping) and isinstance(desired, Mapping):
        return all(
            key in current and _contains(current[key], value)
            for key, value in desired.items()
        )
    if isinstance(current, (list, tuple)) and isinstance(desired, (list, tuple)):
        return all(item in current for item in desired)
    return same(current, desired)


def same(left: Any, right: Any) -> bool:
    try:
        return bool(left == right)
    except Exception:
        return False


def _same_items(left: Any, right: Any) -> bool:
    collections = (list, tuple, set, frozenset)
    if not isinstance(left, collections) or not isinstance(right, collections):
        return same(left, right)
    remaining = list(right)
    for item in left:
        for index, other in enumerate(remaining):
            if same(item, other):
                del remaining[index]
                break
        else:
            return False
    return not remaining


def _normalized(spec: Any, data: Mapping[str, Any]) -> dict[str, Any]:
    if spec.normalize is None:
        return dict(data)
    try:
        result = spec.normalize(dict(data))
    except Exception as exc:
        raise RecipeError(
            f"Normalization failed for object {spec.key!r}: {exc}"
        ) from exc
    if not isinstance(result, Mapping):
        raise RecipeError(
            f"Normalize for object {spec.key!r} must return a mapping"
        )
    return dict(result)


def _equal(spec: Any, name: str, current: Any, desired: Any) -> bool:
    comparator = spec.comparators.get(name)
    if comparator is not None:
        return bool(comparator(current, desired))
    if name in spec.merge_fields:
        return _contains(current, desired)
    if name in spec.unordered_fields:
        return _same_items(current, desired)
    return same(current, desired)


def create_changes(spec: Any, payload: Mapping[str, Any]) -> dict[str, FieldChange]:
    """Changes reported for an object that does not exist yet."""
    return {
        name: FieldChange(before=None, after=value)
        for name, value in _normalized(spec, payload).items()
    }


def compute_changes(
    spec: Any, payload: Mapping[str, Any], current: Mapping[str, Any]
) -> dict[str, FieldChange]:
    """Field differences that require an update."""
    desired = _normalized(spec, payload)
    existing = _normalized(spec, current)
    create_only = getattr(spec, "create_only_fields", ())
    immutable = getattr(spec, "immutable_fields", ())
    names = list(desired if spec.compare_fields is None else spec.compare_fields)
    names += [name for name in immutable if name not in names]
    changes: dict[str, FieldChange] = {}
    for name in names:
        if name not in desired or name in create_only:
            continue
        before, after = existing.get(name), desired[name]
        if name in existing and _equal(spec, name, before, after):
            continue
        if name in immutable:
            if name not in existing:
                continue  # The target does not expose it; nothing to verify.
            raise LifecycleError(
                f"Immutable field {name!r} of object {spec.key!r} differs "
                "from the existing object"
            )
        changes[name] = FieldChange(before=before, after=after)
    return changes


def update_payload(
    spec: Any,
    payload: Mapping[str, Any],
    changes: Mapping[str, FieldChange],
    current: Mapping[str, Any],
) -> dict[str, Any]:
    """Fields to send with an update."""
    excluded = {
        *getattr(spec, "create_only_fields", ()),
        *getattr(spec, "immutable_fields", ()),
    }
    names = changes if spec.update_payload == "changes" else payload
    return {
        name: merge(current.get(name), payload[name])
        if name in spec.merge_fields
        else payload[name]
        for name in names
        if name in payload and name not in excluded
    }


__all__ = ["merge", "same", "create_changes", "compute_changes", "update_payload"]
