"""Recipe dependency graph construction, validation, and inspection."""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from typing import Any

from .codecs import CodecRegistry
from .errors import CycleError, DependencyError, RecipeError
from .model import (
    ObjectGroup,
    ObjectSpec,
    PatchSpec,
    Recipe,
    RecipeSpec,
    Ref,
    key_names,
)
from .resolve import SPLAT, extract_paths, parse_path, parse_ref_path

Node = tuple[str, str]  # ("computed"|"object", name)

_RESERVED = ("inputs", "objects", "resource")


@dataclass(frozen=True)
class Graph:
    """Dependency graph of one recipe; nested recipes are in ``children``.

    ``full`` contains every node and its direct dependencies.
    ``computed_deps`` and ``object_deps`` are the subgraphs used for staged
    parallel execution. Dependencies that only show up in the specs produced by
    an ``ObjectGroup`` factory are discovered at run time and not listed here.
    """

    recipe: str
    full: dict[Node, set[Node]]
    computed_deps: dict[str, set[str]]
    object_deps: dict[str, set[str]]
    children: dict[str, "Graph"] = field(default_factory=dict)

    @staticmethod
    def _label(node: Node) -> str:
        return node[1] if node[0] == "object" else f"computed:{node[1]}"

    def _find(self, name: str) -> Node:
        if name.startswith("computed:"):
            node: Node = ("computed", name.removeprefix("computed:"))
        elif ("object", name) in self.full:
            node = ("object", name)
        else:
            node = ("computed", name)
        if node not in self.full:
            raise KeyError(name)
        return node

    def dependencies(self, name: str) -> list[str]:
        """Direct dependencies of an object key or computed name."""
        return sorted(map(self._label, self.full[self._find(name)]))

    def dependents(self, name: str) -> list[str]:
        """Nodes that directly depend on an object key or computed name."""
        node = self._find(name)
        return sorted(
            self._label(other) for other, deps in self.full.items() if node in deps
        )

    def topological_order(self) -> list[str]:
        """All nodes of this recipe, dependencies first."""
        order: list[str] = []
        done: set[Node] = set()
        while len(done) < len(self.full):
            ready = sorted(
                node
                for node, deps in self.full.items()
                if node not in done and deps <= done
            )
            order.extend(map(self._label, ready))
            done.update(ready)
        return order

    def _walk(self, prefix: str = "") -> Iterator[tuple[str, "Graph"]]:
        yield prefix, self
        for key, child in sorted(self.children.items()):
            yield from child._walk(f"{prefix}{key}.")

    def _edges(self) -> Iterator[tuple[str, str]]:
        for prefix, graph in self._walk():
            for node, deps in sorted(graph.full.items()):
                for dep in sorted(deps):
                    yield prefix + self._label(dep), prefix + self._label(node)

    def to_mermaid(self) -> str:
        """Render as a Mermaid flowchart, nested recipes as subgraphs."""
        ids: dict[str, str] = {}
        lines = ["flowchart TD"]

        def emit(graph: Graph, prefix: str, indent: str) -> None:
            for node in sorted(graph.full):
                name = prefix + self._label(node)
                ids[name] = f"n{len(ids)}"
                label = self._label(node).replace('"', "#quot;")
                child = graph.children.get(node[1]) if node[0] == "object" else None
                if child is not None:
                    lines.append(f'{indent}subgraph {ids[name]}["{label}"]')
                    emit(child, f"{name}.", indent + "    ")
                    lines.append(f"{indent}end")
                elif node[0] == "computed":
                    lines.append(f'{indent}{ids[name]}(["{label}"])')
                else:
                    lines.append(f'{indent}{ids[name]}["{label}"]')

        emit(self, "", "    ")
        lines += [f"    {ids[a]} --> {ids[b]}" for a, b in self._edges()]
        return "\n".join(lines) + "\n"

    def to_dot(self) -> str:
        """Render as Graphviz DOT."""

        def quote(text: str) -> str:
            return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'

        lines = [f"digraph {quote(self.recipe)} {{"]
        for prefix, graph in self._walk():
            for node in sorted(graph.full):
                shape = "box" if node[0] == "object" else "ellipse"
                lines.append(
                    f"  {quote(prefix + self._label(node))} [shape={shape}];"
                )
        lines += [f"  {quote(a)} -> {quote(b)};" for a, b in self._edges()]
        lines.append("}")
        return "\n".join(lines) + "\n"


def find_cycle(deps: Mapping[Any, Iterable[Any]]) -> list[Any] | None:
    """Return one dependency cycle (first node repeated at the end)."""
    done: set[Any] = set()
    for start in sorted(deps):
        if start in done:
            continue
        path = [start]
        on_path = {start}
        iterators = [iter(sorted(deps[start]))]
        while iterators:
            for dep in iterators[-1]:
                if dep in on_path:
                    return path[path.index(dep) :] + [dep]
                if dep not in done and dep in deps:
                    path.append(dep)
                    on_path.add(dep)
                    iterators.append(iter(sorted(deps[dep])))
                    break
            else:
                iterators.pop()
                node = path.pop()
                on_path.discard(node)
                done.add(node)
    return None


class RecipeIndex:
    """Names defined by one recipe, used to validate references."""

    def __init__(self, recipe: Recipe, codecs: CodecRegistry) -> None:
        self.recipe = recipe
        self.codecs = codecs
        self.computed = {node.name: node for node in recipe.computed}
        self.objects: dict[str, Any] = {spec.key: spec for spec in recipe.objects}
        names = [node.name for node in recipe.computed]
        keys = [spec.key for spec in recipe.objects]
        for label, values in (("computed name", names), ("object key", keys)):
            for value in values:
                if values.count(value) > 1:
                    raise RecipeError(f"Duplicate {label}: {value!r}")
        for name in names:
            if name in _RESERVED:
                raise RecipeError(f"Computed name {name!r} is reserved")
        for spec in recipe.objects:
            check_key(spec)
            for alias in getattr(spec, "aliases", ()):
                if alias in self.objects:
                    raise RecipeError(
                        f"Alias {alias!r} of {spec.key!r} is still used as a key"
                    )

    def _check_path(self, path: str, source: str) -> Node | None:
        segments = parse_path(path)
        dep = parse_ref_path(path)
        if dep is None:
            return None
        kind, name = dep
        if kind == "computed":
            if name not in self.computed:
                raise DependencyError(
                    f"{source} depends on unknown computed value {name!r}"
                )
            return dep
        spec = self.objects.get(name)
        if spec is None:
            raise DependencyError(f"{source} depends on unknown object {name!r}")
        if isinstance(spec, RecipeSpec) and len(segments) > 2:
            if segments[2] != "outputs":
                raise DependencyError(
                    f"{source}: only declared outputs of recipe {name!r} can be "
                    f"referenced (objects.{name}.outputs.<name>)"
                )
            if (
                len(segments) > 3
                and segments[3] is not SPLAT
                and spec.recipe.outputs_schema is None
                and segments[3] not in spec.recipe.outputs
            ):
                raise DependencyError(
                    f"{source} depends on unknown output {segments[3]!r} of "
                    f"recipe {name!r}"
                )
        return dep

    def explicit(self, entries: Iterable[Any], source: str) -> set[Node]:
        """Resolve ``deps=`` entries."""
        found: set[Node] = set()
        for entry in entries:
            if isinstance(entry, Ref):
                path = entry.path
            elif isinstance(entry, str):
                path = entry
                if entry not in self.computed and entry in self.objects:
                    found.add(("object", entry))
                    continue
            else:
                raise RecipeError(
                    f"{source} has invalid dependency entry {entry!r}; "
                    "expected str or Ref"
                )
            dep = self._check_path(path, source)
            if dep is not None:
                found.add(dep)
        return found

    def _values(self, spec: Any) -> list[Any]:
        """Declarative values of a spec that may contain references."""
        if isinstance(spec, ObjectGroup):
            return [spec.when, spec.for_each]
        if isinstance(spec, RecipeSpec):
            return [spec.when, spec.inputs]
        fields = spec.fields
        codec = None if callable(fields) else self.codecs.for_object(fields)
        if codec is not None:
            fields = codec.dump(fields)
        values = [spec.when, fields, spec.concurrency_key]
        if isinstance(spec, PatchSpec):
            values.append(spec.target)
        else:
            values += [lookup.id for lookup in spec.lookups]
        return values

    def dependencies(self, spec: Any, source: str) -> set[Node]:
        """All computed values and objects a spec refers to."""
        found = self.explicit(spec.deps, source)
        for path in sorted(extract_paths(self._values(spec))):
            dep = self._check_path(path, source)
            if dep is not None:
                found.add(dep)
        if isinstance(spec, PatchSpec):
            self._check_patch_target(spec, source)
        return found

    def _check_patch_target(self, spec: PatchSpec, source: str) -> None:
        assert isinstance(spec.target, Ref)
        segments = parse_path(spec.target.path)
        owner = self.objects[segments[1]]
        expected = 3 if isinstance(owner, ObjectGroup) else 2
        if (
            isinstance(owner, (PatchSpec, RecipeSpec))
            or len(segments) != expected
            or segments[-1] is SPLAT
        ):
            raise DependencyError(
                f"{source} must target an object or a single collection item"
            )


def check_key(spec: Any) -> None:
    if not isinstance(spec, (ObjectSpec, PatchSpec, ObjectGroup, RecipeSpec)):
        raise RecipeError(f"Invalid recipe object: {spec!r}")
    for key in (spec.key, *getattr(spec, "aliases", ())):
        if not isinstance(key, str) or not key or set(key) & set(".[]"):
            raise RecipeError(
                f"Invalid object key {key!r}: "
                "must be a non-empty string without '.', '[' or ']'"
            )


def build_graph(recipe: Recipe, codecs: CodecRegistry | None = None) -> Graph:
    """Build, validate, and cycle-check the recipe dependency graph."""
    index = RecipeIndex(recipe, codecs or CodecRegistry())
    full: dict[Node, set[Node]] = {}

    for name, computed in index.computed.items():
        source = f"Computed {name!r}"
        deps = index.explicit(computed.deps, source)
        objects = sorted(dep[1] for dep in deps if dep[0] == "object")
        if objects:
            raise DependencyError(
                f"{source} is a computed node and cannot depend on object "
                + key_names(objects)
            )
        full[("computed", name)] = deps
    for key, spec in index.objects.items():
        full[("object", key)] = index.dependencies(spec, f"Object {key!r}")
    for name, value in recipe.outputs.items():
        for path in sorted(extract_paths(value)):
            index._check_path(path, f"Output {name!r}")

    cycle = find_cycle(full)
    if cycle is not None:
        raise CycleError([f"{kind}:{name}" for kind, name in cycle])

    def subgraph(kind: str) -> dict[str, set[str]]:
        return {
            node[1]: {dep[1] for dep in deps if dep[0] == kind}
            for node, deps in full.items()
            if node[0] == kind
        }

    return Graph(
        recipe=recipe.name,
        full=full,
        computed_deps=subgraph("computed"),
        object_deps=subgraph("object"),
        children={
            key: build_graph(spec.recipe, index.codecs)
            for key, spec in index.objects.items()
            if isinstance(spec, RecipeSpec)
        },
    )


__all__ = ["Node", "Graph", "RecipeIndex", "build_graph", "check_key", "find_cycle"]
