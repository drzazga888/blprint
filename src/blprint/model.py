"""Core recipe model types."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Literal, Mapping


@dataclass(frozen=True)
class Ref:
    """Reference to a value in the execution context.

    Paths support:

    * ``inputs.<field>`` - a validated recipe input.
    * ``objects.<key>.<field>`` - a result field of another object
      (e.g. ``objects.epic.id``).
    * ``<computed>[.<path>]`` - the value of a computed node, optionally
      traversed through nested mappings/attributes.
    """

    path: str

    def __post_init__(self) -> None:
        if not isinstance(self.path, str) or not self.path.strip():
            raise ValueError("Ref.path must be a non-empty string")


@dataclass(frozen=True)
class FieldChange:
    """Difference of a single field between current and desired state."""

    before: Any = None
    after: Any = None


@dataclass(frozen=True)
class TargetRecord:
    """A record read from or written to a target system."""

    id: str
    data: Mapping[str, Any] = field(default_factory=dict)
    raw: Any = None


@dataclass(frozen=True)
class Computed:
    """An asynchronously computed value available to validations/objects."""

    name: str
    fn: Callable[..., Any]
    deps: tuple[str | Ref, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "deps", tuple(self.deps))


@dataclass(frozen=True)
class Validation:
    """A validation rule executed after computed values are available."""

    name: str
    fn: Callable[..., Any]
    deps: tuple[str | Ref, ...] = ()
    message: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "deps", tuple(self.deps))


@dataclass(frozen=True)
class ObjectSpec:
    """Definition of an object to reconcile in the target system."""

    key: str
    object_type: str
    fields: Mapping[str, Any]
    deps: tuple[str | Ref, ...] = ()
    match: Mapping[str, Any] | None = None
    lookup_fields: tuple[str, ...] | None = None
    compare_fields: tuple[str, ...] | None = None
    ignore_fields: tuple[str, ...] = ()
    normalize: Callable[[Mapping[str, Any]], Mapping[str, Any]] | None = None
    update_payload: Literal["full", "changes"] = "full"

    def __post_init__(self) -> None:
        object.__setattr__(self, "deps", tuple(self.deps))
        object.__setattr__(self, "ignore_fields", tuple(self.ignore_fields))
        if self.lookup_fields is not None:
            object.__setattr__(self, "lookup_fields", tuple(self.lookup_fields))
        if self.compare_fields is not None:
            object.__setattr__(self, "compare_fields", tuple(self.compare_fields))
        if self.update_payload not in ("full", "changes"):
            raise ValueError("update_payload must be 'full' or 'changes'")


@dataclass
class Hooks:
    """Optional lifecycle hooks/policies.

    All hooks may be synchronous or asynchronous. ``before_mutation`` may
    return a new mapping to replace the payload sent to the target.
    """

    before_run: Callable[..., Any] | None = None
    after_run: Callable[..., Any] | None = None
    before_mutation: Callable[..., Any] | None = None
    after_mutation: Callable[..., Any] | None = None
    on_error: Callable[..., Any] | None = None


@dataclass(frozen=True)
class Recipe:
    """A complete declarative recipe."""

    name: str
    inputs_schema: Any = None
    computed: tuple[Computed, ...] = ()
    validations: tuple[Validation, ...] = ()
    objects: tuple[ObjectSpec, ...] = ()
    hooks: Hooks = field(default_factory=Hooks)

    def __post_init__(self) -> None:
        object.__setattr__(self, "computed", tuple(self.computed))
        object.__setattr__(self, "validations", tuple(self.validations))
        object.__setattr__(self, "objects", tuple(self.objects))


__all__ = [
    "Ref",
    "FieldChange",
    "TargetRecord",
    "Computed",
    "Validation",
    "ObjectSpec",
    "Hooks",
    "Recipe",
]
