"""Recipe dependency graph construction and validation."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .errors import CycleError, DependencyError, RecipeError
from .model import Computed, ObjectSpec, Recipe, Ref
from .resolve import extract_dependencies, parse_ref_path

Node = tuple[str, str]  # ("computed"|"object", name)


@dataclass(frozen=True)
class Graph:
    """Resolved dependency graph.

    ``full`` contains every node and its direct dependencies (used for cycle
    detection). ``computed_deps`` and ``object_deps`` are the subgraphs used
    for staged parallel execution.
    """

    full: dict[Node, set[Node]]
    computed_deps: dict[str, set[str]]
    object_deps: dict[str, set[str]]


def _add_dep(
    deps: set[Node],
    dep: Node,
    *,
    source: str,
    computed_names: set[str],
    object_keys: set[str],
) -> None:
    kind, name = dep
    if kind == "computed":
        if name not in computed_names:
            raise DependencyError(
                f"{source} depends on unknown computed value {name!r}"
            )
    elif kind == "object":
        if name not in object_keys:
            raise DependencyError(f"{source} depends on unknown object {name!r}")
    deps.add(dep)


def _resolve_dep_spec(
    entry: Any,
    *,
    source: str,
    computed_names: set[str],
    object_keys: set[str],
    allow_objects: bool,
) -> Node | None:
    if isinstance(entry, Ref):
        dep = parse_ref_path(entry.path)
    elif isinstance(entry, str):
        if entry == "inputs" or entry.startswith("inputs."):
            return None
        parts = entry.split(".")
        if parts[0] == "objects":
            dep = parse_ref_path(entry)
        elif entry in computed_names:
            dep = ("computed", entry)
        elif entry in object_keys and allow_objects:
            dep = ("object", entry)
        else:
            # Treat dotted/unknown names as computed references for a clear
            # dependency error.
            dep = parse_ref_path(entry)
    else:
        raise RecipeError(
            f"{source} has invalid dependency entry {entry!r}; expected str or Ref"
        )
    if dep is None:
        return None
    if dep[0] == "object" and not allow_objects:
        raise DependencyError(
            f"{source} is a computed node and cannot depend on object {dep[1]!r}"
        )
    _add_dep(
        dep=dep,
        deps=set(),
        source=source,
        computed_names=computed_names,
        object_keys=object_keys,
    )
    return dep


def _detect_cycles(full: dict[Node, set[Node]]) -> None:
    WHITE, GRAY, BLACK = 0, 1, 2
    color: dict[Node, int] = {node: WHITE for node in full}
    stack: list[Node] = []

    def label(node: Node) -> str:
        return f"{node[0]}:{node[1]}"

    def visit(node: Node) -> None:
        color[node] = GRAY
        stack.append(node)
        for dep in sorted(full[node]):
            if color[dep] == GRAY:
                start = stack.index(dep)
                cycle_nodes = stack[start:] + [dep]
                cycle_labels = [label(n) for n in cycle_nodes]
                raise CycleError(cycle_labels)
            if color[dep] == WHITE:
                visit(dep)
        stack.pop()
        color[node] = BLACK

    for node in sorted(full):
        if color[node] == WHITE:
            visit(node)


def build_graph(recipe: Recipe) -> Graph:
    """Build, validate, and cycle-check the recipe dependency graph."""
    computed_by_name: dict[str, Computed] = {}
    for node in recipe.computed:
        if node.name in computed_by_name:
            raise RecipeError(f"Duplicate computed name: {node.name!r}")
        computed_by_name[node.name] = node

    objects_by_key: dict[str, ObjectSpec] = {}
    for spec in recipe.objects:
        if spec.key in objects_by_key:
            raise RecipeError(f"Duplicate object key: {spec.key!r}")
        objects_by_key[spec.key] = spec

    computed_names = set(computed_by_name)
    object_keys = set(objects_by_key)

    full: dict[Node, set[Node]] = {}
    for name in computed_names:
        full[("computed", name)] = set()
    for key in object_keys:
        full[("object", key)] = set()

    computed_deps: dict[str, set[str]] = {name: set() for name in computed_names}
    object_deps: dict[str, set[str]] = {key: set() for key in object_keys}

    for name, computed in computed_by_name.items():
        node: Node = ("computed", name)
        source = f"Computed {name!r}"
        for entry in computed.deps:
            dep = _resolve_dep_spec(
                entry,
                source=source,
                computed_names=computed_names,
                object_keys=object_keys,
                allow_objects=False,
            )
            if dep is not None:
                full[node].add(dep)
                if dep[0] == "computed":
                    computed_deps[name].add(dep[1])

    for key, spec in objects_by_key.items():
        node = ("object", key)
        source = f"Object {key!r}"
        deps: set[Node] = set()
        for entry in spec.deps:
            dep = _resolve_dep_spec(
                entry,
                source=source,
                computed_names=computed_names,
                object_keys=object_keys,
                allow_objects=True,
            )
            if dep is not None:
                deps.add(dep)
        for dep in extract_dependencies(spec.fields):
            _add_dep(
                deps,
                dep,
                source=source,
                computed_names=computed_names,
                object_keys=object_keys,
            )
        if spec.match is not None:
            for dep in extract_dependencies(spec.match):
                _add_dep(
                    deps,
                    dep,
                    source=source,
                    computed_names=computed_names,
                    object_keys=object_keys,
                )
        full[node] = deps
        for kind, dep_name in deps:
            if kind == "object":
                object_deps[key].add(dep_name)

    for validation in recipe.validations:
        source = f"Validation {validation.name!r}"
        for entry in validation.deps:
            dep = _resolve_dep_spec(
                entry,
                source=source,
                computed_names=computed_names,
                object_keys=object_keys,
                allow_objects=False,
            )
            if dep is not None:
                _add_dep(
                    set(),
                    dep,
                    source=source,
                    computed_names=computed_names,
                    object_keys=object_keys,
                )

    _detect_cycles(full)
    return Graph(full=full, computed_deps=computed_deps, object_deps=object_deps)


__all__ = ["Node", "Graph", "build_graph"]
