"""Working state of a run: scopes, nodes, and decisions."""

from __future__ import annotations

import dataclasses
import inspect
from typing import Any

from .context import ScopeState
from .dag import Graph, RecipeIndex
from .model import Recipe
from .report import ObjectResult


class Aborted(Exception):
    """An object was not started because the run is stopping."""


async def maybe_await(value: Any) -> Any:
    return await value if inspect.isawaitable(value) else value


ObjectKey = tuple[str, str, str]  # (target name, object type, external id)


@dataclasses.dataclass
class Scope:
    """One recipe instance within the run."""

    recipe: Recipe
    graph: Graph
    index: RecipeIndex
    state: ScopeState
    #: Address prefix followed by prefixes derived from aliases.
    prefixes: tuple[str, ...] = ("",)
    raw_inputs: Any = None
    opened: bool = False
    before_run_done: bool = False
    validated: set[str] = dataclasses.field(default_factory=set)
    #: Computed values that may change once unknown inputs become known.
    provisional: set[str] = dataclasses.field(default_factory=set)
    #: Incremented when inputs or computed values changed after preflight.
    generation: int = 0
    expansions: dict[str, dict[str, "Node"]] = dataclasses.field(default_factory=dict)
    children: dict[str, "Scope"] = dataclasses.field(default_factory=dict)
    nodes: dict[str, "Node"] = dataclasses.field(default_factory=dict)
    outputs: Any = dataclasses.field(default_factory=dict)

    @property
    def prefix(self) -> str:
        return self.state.prefix


@dataclasses.dataclass
class Node:
    """A spec placed at an address."""

    spec: Any
    scope: Scope
    key: str
    address: str
    #: Addresses this node may have had before a rename.
    former: tuple[str, ...]
    #: Keys of sibling objects this node depends on.
    deps: set[str]
    #: Additional dependencies discovered in the items of a group.
    item_deps: set[str] = dataclasses.field(default_factory=set)
    generation: int = 0
    #: Outcomes of ``deps`` that the last evaluation was based on.
    basis: dict[str, Any] = dataclasses.field(default_factory=dict)
    decision: "Decision | None" = None


@dataclasses.dataclass
class Decision:
    """What to do with one object, based on reads only."""

    result: ObjectResult
    #: Desired fields before hooks; used to detect changed references.
    desired: dict[str, Any] | None = None
    #: Resolved ``Lookup.id`` values, in the order of ``ObjectSpec.lookups``.
    lookup_ids: tuple[Any, ...] = ()
    #: Payload to send, or ``None`` if there is nothing to do.
    mutation: dict[str, Any] | None = None
    state_version: int = 0


@dataclasses.dataclass
class ObjectState:
    """Latest known state of an external object, shared by its specs."""

    data: dict[str, Any]
    #: Incremented by every mutation made in this run.
    version: int = 0


__all__ = [
    "Aborted",
    "Decision",
    "Node",
    "ObjectKey",
    "ObjectState",
    "Scope",
    "maybe_await",
]
