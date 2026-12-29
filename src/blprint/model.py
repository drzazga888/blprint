"""Core recipe model types."""

from __future__ import annotations

from dataclasses import KW_ONLY, dataclass, field
from enum import Enum
from typing import Any, Callable, Iterable, Literal, Mapping, Union

from .values import MISSING


@dataclass(frozen=True)
class Ref:
    """Reference to a value in the execution context.

    Paths support:

    * ``inputs.<field>`` - a validated recipe input.
    * ``objects.<key>.id`` - external id of another object.
    * ``objects.<key>.<path>`` - any attribute the target returned for it.
    * ``objects.<group>[<item>].<path>`` - one item of a collection;
      ``objects.<group>[*].<path>`` lists the value of every item.
    * ``objects.<recipe>.outputs.<name>`` - output of a nested recipe.
    * ``resource.uuid`` / ``resource.path`` / ``resource.key`` - identity of
      the object being reconciled.
    * ``<computed>[.<path>]`` - the value of a computed node.

    ``default`` is used when the attribute does not exist or the object was
    skipped. It is *not* used for an explicit ``None``, nor for a value that is
    only known after apply.
    """

    path: str
    default: Any = field(default=MISSING, hash=False)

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
        object.__setattr__(self, "deps", _names(self.deps, "deps"))


@dataclass(frozen=True)
class Validation:
    """A validation rule executed after computed values are available."""

    name: str
    fn: Callable[..., Any]
    message: str | None = None


class Lifecycle(str, Enum):
    """What may happen to an object, depending on whether it exists.

    ==================  ==============  =================
    Policy              Missing         Existing
    ==================  ==============  =================
    ``UPSERT``          create          update if changed
    ``CREATE_ONLY``     create          fail
    ``UPDATE_ONLY``     fail            update if changed
    ``ENSURE_EXISTS``   create          leave unchanged
    ``READ_ONLY``       fail            read
    ==================  ==============  =================
    """

    UPSERT = "upsert"
    CREATE_ONLY = "create_only"
    UPDATE_ONLY = "update_only"
    ENSURE_EXISTS = "ensure_exists"
    READ_ONLY = "read_only"


class MultipleMatches(str, Enum):
    """What to do when a lookup matches more than one object."""

    ERROR = "error"
    FIRST = "first"


@dataclass(frozen=True)
class Lookup:
    """One discovery strategy; exactly one of ``fields``, ``id``, ``fn``.

    * ``fields`` - match on these payload fields via ``TargetPort.lookup``.
    * ``id`` - read this external id (usually a ``Ref``).
    * ``fn(ctx, payload)`` - custom sync/async function returning a
      ``TargetRecord``, an external id, a sequence of records, or ``None``.
    """

    fields: tuple[str, ...] = ()
    id: Any = None
    fn: Callable[..., Any] | None = None
    on_multiple: MultipleMatches = MultipleMatches.ERROR

    def __post_init__(self) -> None:
        object.__setattr__(self, "fields", _names(self.fields, "fields"))
        object.__setattr__(
            self, "on_multiple", MultipleMatches(self.on_multiple)
        )
        given = (bool(self.fields), self.id is not None, self.fn is not None)
        if sum(given) != 1:
            raise ValueError("Lookup needs exactly one of fields, id, or fn")


def _names(value: Any, label: str) -> tuple[Any, ...]:
    if isinstance(value, str):
        raise ValueError(f"{label} must be a collection, not a string")
    return tuple(value)


@dataclass(frozen=True)
class _Reconciled:
    """Options shared by object and patch specs."""

    _: KW_ONLY
    #: ``bool``, ``Ref``, or ``fn(ctx)``. Falsy skips the object.
    when: Any = True
    #: What to do if a referenced object was skipped and no default is given.
    on_skipped_dependency: Literal["fail", "skip"] = "fail"
    #: Mapping fields are deep-merged and list fields are unioned with the
    #: current value, so content managed by others is preserved.
    merge_fields: tuple[str, ...] = ()
    #: List fields compared without regard to order.
    unordered_fields: tuple[str, ...] = ()
    #: ``{field: fn(current, desired) -> bool}``; true means equal.
    comparators: Mapping[str, Callable[[Any, Any], bool]] = field(
        default_factory=dict
    )
    #: Dotted paths masked in serialized reports, plans, and error messages.
    sensitive_fields: tuple[str, ...] = ()
    refresh_after_update: bool = False
    #: Seconds to keep polling until a refreshed object becomes readable.
    refresh_timeout: float = 0.0
    #: Objects whose keys resolve to the same value are applied one at a time
    #: within an engine, and planned writes are decided again under the lock.
    concurrency_key: Any = None

    def _check_options(self) -> None:
        for name in ("merge_fields", "unordered_fields", "sensitive_fields"):
            object.__setattr__(self, name, _names(getattr(self, name), name))
        if self.on_skipped_dependency not in ("fail", "skip"):
            raise ValueError("on_skipped_dependency must be 'fail' or 'skip'")


@dataclass(frozen=True)
class ObjectSpec(_Reconciled):
    """Definition of an object to reconcile in the target system.

    ``fields`` is a mapping, a typed object (dataclass, pydantic model, or any
    type with a registered codec), or a sync/async ``fn(ctx)`` returning
    either. A function may return ``None`` to skip the object.
    """

    key: str = ""
    object_type: str = ""
    fields: Any = field(default_factory=dict)
    deps: tuple[str | Ref, ...] = ()
    lookup_fields: tuple[str, ...] | None = None
    compare_fields: tuple[str, ...] | None = None
    normalize: Callable[[Mapping[str, Any]], Mapping[str, Any]] | None = None
    update_payload: Literal["full", "changes"] = "full"
    _: KW_ONLY
    #: One ``Lookup`` or an ordered sequence of fallbacks.
    lookup: Any = None
    lifecycle: Lifecycle = Lifecycle.UPSERT
    #: For READ_ONLY/UPDATE_ONLY: skip instead of failing if nothing is found.
    missing_ok: bool = False
    #: Sent on create, then neither compared nor sent again.
    create_only_fields: tuple[str, ...] = ()
    #: Sent on create; a later difference is an error instead of an update.
    immutable_fields: tuple[str, ...] = ()
    refresh_after_create: bool = False
    #: What to do if an earlier create may have succeeded, but the object cannot
    #: be found. ``create`` is only safe if lookups are strongly consistent.
    on_uncertain_create: Literal["fail", "create"] = "fail"
    #: Seconds to keep looking for an object that should exist: after a create
    #: with an unknown outcome, or if a previous run recorded its id.
    rediscovery_timeout: float = 0.0
    #: Name of the adapter in ``Engine(targets=...)``.
    target: str | None = None
    #: Former keys of this object, used to find it after a rename.
    aliases: tuple[str, ...] = ()
    #: Type that records are loaded into; inferred from typed ``fields``.
    model: type | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.object_type, str) or not self.object_type:
            raise ValueError("ObjectSpec.object_type must be a non-empty string")
        for name in (
            "deps", "create_only_fields", "immutable_fields", "aliases"
        ):
            object.__setattr__(self, name, _names(getattr(self, name), name))
        for name in ("lookup_fields", "compare_fields"):
            value = getattr(self, name)
            if value is not None:
                object.__setattr__(self, name, _names(value, name))
        if self.update_payload not in ("full", "changes"):
            raise ValueError("update_payload must be 'full' or 'changes'")
        if self.on_uncertain_create not in ("fail", "create"):
            raise ValueError("on_uncertain_create must be 'fail' or 'create'")
        object.__setattr__(self, "lifecycle", Lifecycle(self.lifecycle))
        if self.lookup is not None:
            if self.lookup_fields is not None:
                raise ValueError("Use either lookup or lookup_fields, not both")
            lookups = (
                (self.lookup,)
                if isinstance(self.lookup, Lookup)
                else tuple(self.lookup)
            )
            if not all(isinstance(item, Lookup) for item in lookups):
                raise ValueError("lookup must contain Lookup instances")
            object.__setattr__(self, "lookup", lookups)
        self._check_options()

    @property
    def lookups(self) -> tuple[Lookup, ...]:
        """Ordered discovery strategies."""
        if self.lookup is not None:
            return self.lookup
        return (Lookup(fields=self.lookup_fields),) if self.lookup_fields else ()

    @property
    def rediscoverable(self) -> bool:
        """True if an object with an unknown id can be found again."""
        return any(lookup.id is None for lookup in self.lookups)


@dataclass(frozen=True)
class PatchSpec(_Reconciled):
    """A later update of an object managed elsewhere in the same recipe.

    ``target`` names that object (``"project"``, ``Ref("objects.project")``, or
    ``"group[item]"``). A patch never creates anything, is diffed against the
    latest known state, and must not touch fields owned by another spec.
    """

    key: str = ""
    target: str | Ref = ""
    fields: Any = field(default_factory=dict)
    deps: tuple[str | Ref, ...] = ()
    _: KW_ONLY
    compare_fields: tuple[str, ...] | None = None
    normalize: Callable[[Mapping[str, Any]], Mapping[str, Any]] | None = None
    update_payload: Literal["full", "changes"] = "changes"

    def __post_init__(self) -> None:
        path = self.target.path if isinstance(self.target, Ref) else self.target
        if not isinstance(path, str) or not path:
            raise ValueError("PatchSpec.target must name an object")
        if not path.startswith("objects."):
            path = f"objects.{path}"
        object.__setattr__(self, "target", Ref(path))
        object.__setattr__(self, "deps", _names(self.deps, "deps"))
        if self.compare_fields is not None:
            object.__setattr__(
                self,
                "compare_fields",
                _names(self.compare_fields, "compare_fields"),
            )
        if self.update_payload not in ("full", "changes"):
            raise ValueError("update_payload must be 'full' or 'changes'")
        self._check_options()


@dataclass(frozen=True)
class ObjectGroup:
    """A dynamic collection: one spec per item of ``for_each``.

    ``for_each`` is an iterable or mapping, a ``Ref`` to one, or ``fn(ctx)``.
    ``factory(item)`` returns the ``ObjectSpec`` (or ``RecipeSpec`` /
    ``PatchSpec``) of an item; its ``key`` is replaced by the item key.
    ``item_key(item)`` must be stable and unique. It defaults to the mapping
    key, or to the item itself for strings and integers.
    """

    key: str
    for_each: Any
    factory: Callable[[Any], Any]
    item_key: Callable[[Any], Any] | None = None
    deps: tuple[str | Ref, ...] = ()
    when: Any = True
    on_skipped_dependency: Literal["fail", "skip"] = "fail"
    max_concurrency: int | None = None
    aliases: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "deps", _names(self.deps, "deps"))
        object.__setattr__(self, "aliases", _names(self.aliases, "aliases"))
        if self.max_concurrency is not None and self.max_concurrency < 1:
            raise ValueError("max_concurrency must be at least 1")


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
    objects: tuple["Node", ...] = ()
    hooks: Hooks = field(default_factory=Hooks)
    _: KW_ONLY
    #: ``{name: Ref | template | nested value | fn(ctx)}``.
    outputs: Mapping[str, Any] = field(default_factory=dict)
    #: Same forms as ``inputs_schema``.
    outputs_schema: Any = None
    #: Recorded in reports; a change between resumed runs is a warning.
    version: str | None = None
    #: Input fields whose values are masked wherever they show up.
    sensitive_inputs: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "computed", tuple(self.computed))
        object.__setattr__(self, "validations", tuple(self.validations))
        object.__setattr__(self, "objects", tuple(self.objects))
        object.__setattr__(self, "outputs", dict(self.outputs))
        object.__setattr__(
            self,
            "sensitive_inputs",
            _names(self.sensitive_inputs, "sensitive_inputs"),
        )


@dataclass(frozen=True)
class RecipeSpec:
    """A nested recipe, reconciled as one unit of the parent recipe.

    The child only sees ``inputs``; the parent only sees the child's declared
    outputs (``objects.<key>.outputs.<name>``).
    """

    key: str = ""
    recipe: Any = None
    inputs: Any = field(default_factory=dict)
    deps: tuple[str | Ref, ...] = ()
    when: Any = True
    on_skipped_dependency: Literal["fail", "skip"] = "fail"
    aliases: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "recipe", as_recipe(self.recipe))
        object.__setattr__(self, "deps", _names(self.deps, "deps"))
        object.__setattr__(self, "aliases", _names(self.aliases, "aliases"))


Node = Union[ObjectSpec, PatchSpec, ObjectGroup, RecipeSpec]


def as_recipe(value: Any) -> Recipe:
    """Accept a ``Recipe`` or a class-based recipe definition."""
    if isinstance(value, Recipe):
        return value
    compile_ = getattr(value, "compile", None)
    if isinstance(value, type) and callable(compile_):
        compiled = compile_()
        if isinstance(compiled, Recipe):
            return compiled
    raise TypeError(f"Expected a Recipe, got {value!r}")


def key_names(items: Iterable[Any]) -> str:
    return ", ".join(repr(item) for item in items)


__all__ = [
    "Ref",
    "FieldChange",
    "TargetRecord",
    "Computed",
    "Validation",
    "Lifecycle",
    "MultipleMatches",
    "Lookup",
    "ObjectSpec",
    "PatchSpec",
    "ObjectGroup",
    "RecipeSpec",
    "Hooks",
    "Recipe",
]
