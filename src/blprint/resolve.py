"""Reference paths, templates, and value traversal."""

from __future__ import annotations

import re
from collections.abc import Mapping
from functools import lru_cache
from typing import Any, Callable

from .errors import DependencyError, MissingAttributeError
from .model import Ref
from .values import Unknown

_NAME = r"[A-Za-z0-9_\-]+"
TEMPLATE_RE = re.compile(
    r"\$\{([A-Za-z_][A-Za-z0-9_\-]*(?:\." + _NAME + r"|\[[^\]{}]+\])*)\}"
)


_PLAIN = re.compile(r"[^.\[]+")


class _Splat:
    def __repr__(self) -> str:
        return "[*]"


#: Path segment for ``[*]``.
SPLAT = _Splat()


@lru_cache(maxsize=4096)
def parse_path(path: str) -> tuple[Any, ...]:
    """Split ``a.b[c][*]`` into segments."""
    segments: list[Any] = []
    pos = 0
    expect_name = True
    while pos < len(path):
        char = path[pos]
        if char == "[":
            end = path.find("]", pos)
            if pos + 1 < len(path) and path[pos + 1] in "\"'":
                closing = path.find(path[pos + 1] + "]", pos + 2)
                end = closing + 1 if closing != -1 else -1
            if end == -1 or expect_name:
                raise DependencyError(f"Invalid reference path: {path!r}")
            content = path[pos + 1 : end]
            if content == "*":
                segments.append(SPLAT)
            else:
                if content[:1] in "\"'" and len(content) >= 2:
                    content = content[1:-1]
                if not content:
                    raise DependencyError(f"Invalid reference path: {path!r}")
                segments.append(content)
            pos = end + 1
            continue
        if char == ".":
            if expect_name:
                raise DependencyError(f"Invalid reference path: {path!r}")
            expect_name = True
            pos += 1
            continue
        if not expect_name:
            raise DependencyError(f"Invalid reference path: {path!r}")
        match = _PLAIN.match(path, pos)
        assert match is not None
        segments.append(match.group())
        pos = match.end()
        expect_name = False
    if expect_name or not segments:
        raise DependencyError(f"Invalid reference path: {path!r}")
    return tuple(segments)


def parse_ref_path(path: str) -> tuple[str, str] | None:
    """Return the DAG dependency referenced by a path, if any.

    Returns ``("computed", name)`` or ``("object", key)``, or ``None`` for
    input and identity references.
    """
    segments = parse_path(path)
    root = segments[0]
    if root in ("inputs", "resource"):
        return None
    if root == "objects":
        if len(segments) < 2 or not isinstance(segments[1], str):
            raise DependencyError(
                "Object references must use the form objects.<key>.<attribute>"
            )
        return ("object", segments[1])
    return ("computed", root)


def extract_paths(value: Any) -> set[str]:
    """Recursively find all Ref/template paths in a value."""
    paths: set[str] = set()

    def visit(item: Any) -> None:
        if isinstance(item, Ref):
            paths.add(item.path)
        elif isinstance(item, str):
            paths.update(m.group(1) for m in TEMPLATE_RE.finditer(item))
        elif isinstance(item, Mapping):
            for nested in item.values():
                visit(nested)
        elif isinstance(item, (list, tuple, set, frozenset)):
            for nested in item:
                visit(nested)

    visit(value)
    return paths


def traverse(
    current: Any,
    segments: tuple[Any, ...],
    path: str,
    on_missing: Callable[[], Any] | None = None,
) -> Any:
    """Walk mappings, sequences, and attributes.

    ``on_missing`` supplies the result when a step does not exist; without it
    a :class:`MissingAttributeError` is raised.
    """

    def missing(reason: str) -> Any:
        if on_missing is not None:
            return on_missing()
        raise MissingAttributeError(f"Cannot resolve {path!r}: {reason}")

    for index, segment in enumerate(segments):
        if isinstance(current, Unknown):
            return current
        if segment is SPLAT:
            if isinstance(current, Mapping):
                items = list(current.values())
            elif isinstance(current, (list, tuple)):
                items = list(current)
            else:
                return missing("[*] needs a collection")
            rest = segments[index + 1 :]
            return [traverse(item, rest, path, on_missing) for item in items]
        if isinstance(current, Mapping):
            if segment not in current:
                return missing(f"missing key {segment!r}")
            current = current[segment]
        elif isinstance(current, (list, tuple)):
            try:
                position = int(segment)
            except ValueError:
                return missing(f"invalid list index {segment!r}")
            try:
                current = current[position]
            except IndexError:
                return missing(f"index {position} out of range")
        elif hasattr(current, segment):
            current = getattr(current, segment)
        else:
            return missing(f"missing attribute {segment!r}")
    return current


def resolve_value(value: Any, ctx: Any, *, templates: bool = True) -> Any:
    """Resolve Refs and ``${...}`` templates recursively.

    Anything interpolated from an unknown value is itself unknown. Without
    ``templates``, strings are data and stay as they are.
    """
    if isinstance(value, Ref):
        return ctx.resolve_path(value.path, value.default)
    if isinstance(value, str):
        if not templates or "${" not in value:
            return value
        full = TEMPLATE_RE.fullmatch(value)
        if full is not None:
            return ctx.resolve_path(full.group(1))
        parts: list[str] = []
        unknown: Unknown | None = None
        position = 0
        for match in TEMPLATE_RE.finditer(value):
            resolved = ctx.resolve_path(match.group(1))
            if isinstance(resolved, Unknown):
                unknown = unknown or resolved
                continue
            parts += [value[position : match.start()], str(resolved)]
            position = match.end()
        if unknown is not None:
            return unknown
        return "".join(parts) + value[position:]
    if isinstance(value, Mapping):
        return {
            key: resolve_value(item, ctx, templates=templates)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [resolve_value(item, ctx, templates=templates) for item in value]
    if type(value) is tuple:
        return tuple(
            resolve_value(item, ctx, templates=templates) for item in value
        )
    if isinstance(value, (set, frozenset)):
        items = [resolve_value(item, ctx, templates=templates) for item in value]
        for item in items:
            if isinstance(item, Unknown):
                return item
        return type(value)(items)
    return value


__all__ = [
    "SPLAT",
    "TEMPLATE_RE",
    "extract_paths",
    "parse_path",
    "parse_ref_path",
    "resolve_value",
    "traverse",
]
