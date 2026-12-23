"""Reference/template dependency extraction and value resolution."""

from __future__ import annotations

import re
from collections.abc import Mapping as MappingABC
from typing import Any, Mapping

from .errors import DependencyError
from .model import Ref

TEMPLATE_RE = re.compile(
    r"\$\{([A-Za-z_][A-Za-z0-9_\-]*(?:\.[A-Za-z0-9_\-]+)*)\}"
)


def parse_ref_path(path: str) -> tuple[str, str] | None:
    """Return the DAG dependency referenced by a path, if any.

    Returns ``("computed", name)`` or ``("object", key)``, or ``None`` for
    input references.
    """
    parts = path.split(".")
    root = parts[0]
    if root == "inputs":
        return None
    if root == "objects":
        if len(parts) != 3 or parts[2] != "id" or not parts[1]:
            raise DependencyError(
                "Object references must use the form objects.<key>.id"
            )
        return ("object", parts[1])
    if not root:
        raise DependencyError(f"Invalid reference path: {path!r}")
    return ("computed", root)


def extract_dependencies(value: Any) -> set[tuple[str, str]]:
    """Recursively find all Ref/template dependencies in a value."""
    deps: set[tuple[str, str]] = set()

    def visit(item: Any) -> None:
        if isinstance(item, Ref):
            dep = parse_ref_path(item.path)
            if dep is not None:
                deps.add(dep)
        elif isinstance(item, str):
            for match in TEMPLATE_RE.finditer(item):
                dep = parse_ref_path(match.group(1))
                if dep is not None:
                    deps.add(dep)
        elif isinstance(item, Mapping):
            for key, nested in item.items():
                visit(key)
                visit(nested)
        elif isinstance(item, (list, tuple, set, frozenset)):
            for nested in item:
                visit(nested)

    visit(value)
    return deps


def resolve_value(value: Any, ctx: Any) -> Any:
    """Resolve Refs and ``${...}`` templates recursively."""
    if isinstance(value, Ref):
        return ctx.resolve_path(value.path)
    if isinstance(value, str):
        if "${" not in value:
            return value
        full = TEMPLATE_RE.fullmatch(value)
        if full is not None:
            return ctx.resolve_path(full.group(1))

        def replace(match: re.Match[str]) -> str:
            return str(ctx.resolve_path(match.group(1)))

        return TEMPLATE_RE.sub(replace, value)
    if isinstance(value, MappingABC):
        return {key: resolve_value(nested, ctx) for key, nested in value.items()}
    if isinstance(value, list):
        return [resolve_value(item, ctx) for item in value]
    if isinstance(value, tuple):
        return tuple(resolve_value(item, ctx) for item in value)
    if isinstance(value, set):
        return {resolve_value(item, ctx) for item in value}
    return value


__all__ = [
    "TEMPLATE_RE",
    "parse_ref_path",
    "extract_dependencies",
    "resolve_value",
]
