"""Sentinels and "known after apply" placeholders."""

from __future__ import annotations

import dataclasses
from collections.abc import Mapping
from typing import Any, NoReturn

from .errors import UnresolvedObjectError


class _Sentinel:
    __slots__ = ("_name",)

    def __init__(self, name: str) -> None:
        self._name = name

    def __repr__(self) -> str:
        return self._name

    def __bool__(self) -> bool:
        return False

    def __copy__(self) -> "_Sentinel":
        return self

    def __deepcopy__(self, memo: Any) -> "_Sentinel":
        return self

    def __reduce__(self) -> str:
        return self._name


#: Marks a field as *omitted*: it is removed from the payload, neither sent nor
#: compared. ``None`` is an ordinary value and is sent to the target.
UNSET: Any = _Sentinel("UNSET")

#: Internal marker for "no default given".
MISSING: Any = _Sentinel("MISSING")


class Unknown:
    """A value that only exists after another object has been applied.

    It can be stored and passed around freely, but any attempt to *use* it
    (format, compare, iterate, access attributes, ...) raises
    :class:`UnresolvedObjectError`. The engine catches that and defers the
    object, so user code never has to check for unknown values itself.
    """

    __slots__ = ("address", "path")

    def __init__(self, address: str, path: str) -> None:
        self.address = address
        self.path = path

    def error(self) -> UnresolvedObjectError:
        return UnresolvedObjectError(self.address, self.path)

    def __repr__(self) -> str:
        return f"<known after apply: {self.path}>"

    def __copy__(self) -> "Unknown":
        return self

    def __deepcopy__(self, memo: Any) -> "Unknown":
        return self

    def __getattr__(self, name: str) -> Any:
        if name.startswith("__") and name.endswith("__"):
            raise AttributeError(name)
        raise self.error()


def _raise_unknown(self: Unknown, *args: Any, **kwargs: Any) -> NoReturn:
    raise self.error()


for _name in (
    "str format bool len iter next getitem contains call hash eq ne lt le gt ge "
    "int float index bytes add radd sub rsub mul rmul truediv rtruediv floordiv "
    "rfloordiv mod rmod pow rpow and rand or ror xor rxor neg pos abs round "
    "enter exit await fspath"
).split():
    # ``__await__`` would make inspect.isawaitable() true for unknown values.
    if _name != "await":
        setattr(Unknown, f"__{_name}__", _raise_unknown)
del _name


def collect_unknowns(value: Any) -> list[Unknown]:
    """Find unknown values nested in containers and typed objects."""
    found: list[Unknown] = []
    seen: set[int] = set()

    def visit(item: Any) -> None:
        if isinstance(item, Unknown):
            found.append(item)
            return
        if item is None or isinstance(item, (str, bytes, int, float, type)):
            return
        if id(item) in seen:
            return
        seen.add(id(item))
        if isinstance(item, Mapping):
            # dict.values() bypasses item access of tracking subclasses.
            values = dict.values(item) if isinstance(item, dict) else item.values()
            for nested in values:
                visit(nested)
        elif isinstance(item, (list, tuple, set, frozenset)):
            for nested in item:
                visit(nested)
        elif (
            dataclasses.is_dataclass(item)
            or hasattr(type(item), "model_dump")
            or getattr(type(item), "__blprint_inputs__", False)
        ):
            for nested in getattr(item, "__dict__", {}).values():
                visit(nested)

    visit(value)
    return found


def strip_unset(value: Any) -> Any:
    """Remove ``UNSET`` entries from nested mappings and lists."""
    if isinstance(value, Mapping):
        return {
            key: strip_unset(item)
            for key, item in value.items()
            if item is not UNSET
        }
    if type(value) in (list, tuple):
        return type(value)(
            strip_unset(item) for item in value if item is not UNSET
        )
    return value


__all__ = ["UNSET", "Unknown"]
