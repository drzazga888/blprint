"""Execution context exposed to recipes and hooks."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from typing import Any, Generic, TypeVar

from .errors import (
    DependencyError,
    MissingAttributeError,
    ResolutionError,
    SkippedDependencyError,
)
from .report import (
    Action,
    CollectionResult,
    ObjectResult,
    RecipeResult,
)
from .resolve import SPLAT, parse_path, resolve_value, traverse
from .values import MISSING, Unknown, collect_unknowns

S = TypeVar("S")


@dataclass
class ScopeState:
    """Values of one recipe instance, shared by all of its contexts."""

    inputs: Any = None
    computed: dict[str, Any] = field(default_factory=dict)
    objects: dict[str, Any] = field(default_factory=dict)
    #: Attributes set by user code (``ctx.foo = ...``), visible to later calls.
    extras: dict[str, Any] = field(default_factory=dict)
    report: Any = None
    services: Any = None
    request_id: str | None = None
    #: Address of the nested recipe, or an empty string for the root.
    prefix: str = ""
    #: VALIDATE mode: objects are never processed, so all are unknown.
    objects_unknown: bool = False
    #: Reads the final state of an object that later patches have changed.
    #: Also tells whether attributes may still be added.
    latest: Callable[[ObjectResult], tuple[Mapping[str, Any], bool]] | None = None

    def address(self, key: str) -> str:
        return f"{self.prefix}.{key}" if self.prefix else key


@dataclass(frozen=True)
class ResourceIdentity:
    """Identity of the object a context was created for."""

    key: str
    path: str
    uuid: Callable[[], str]


class _TrackedInputs(dict):  # type: ignore[type-arg]
    """Input mapping that records which unknown values were handed out."""

    def __init__(self, data: Mapping[str, Any], touch: Callable[[Any], Any]) -> None:
        super().__init__(data)
        self._touch = touch

    def __getitem__(self, key: str) -> Any:
        return self._touch(super().__getitem__(key))

    def get(self, key: str, default: Any = None) -> Any:
        return self._touch(super().get(key, default))

    def values(self) -> Any:
        return [self._touch(value) for value in super().values()]

    def items(self) -> Any:
        return [(key, self._touch(value)) for key, value in super().items()]


class ResourceView(Mapping[str, Any]):
    """Attributes of a reconciled object: ``view.id``, ``view["number"]``.

    Attributes that are only known after apply are returned as unknown values;
    using one defers the calling object.
    """

    def __init__(self, names: Mapping[str, Any], read: Callable[[str], Any]) -> None:
        self._names = names
        self._read = read

    def __getitem__(self, name: str) -> Any:
        try:
            return self._read(name)
        except MissingAttributeError as exc:
            raise KeyError(name) from exc

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_"):
            raise AttributeError(name)
        try:
            return self._read(name)
        except MissingAttributeError as exc:
            raise AttributeError(name) from exc

    def __iter__(self) -> Iterator[str]:
        return iter(self._names)

    def __len__(self) -> int:
        return len(self._names)

    def __repr__(self) -> str:
        return f"ResourceView({', '.join(map(str, self._names))})"


_OWN = ("inputs", "report")


class Context(Generic[S]):
    """Runtime context: inputs, computed values, and object results."""

    def __init__(
        self,
        inputs: Any = None,
        *,
        services: S | None = None,
        computed: Mapping[str, Any] | None = None,
        _state: ScopeState | None = None,
        _identity: ResourceIdentity | None = None,
        _allowed: frozenset[str] | None = None,
        _source: str = "",
    ) -> None:
        state = _state or ScopeState(
            inputs=inputs, services=services, computed=dict(computed or {})
        )
        set_ = object.__setattr__
        set_(self, "_state", state)
        set_(self, "_identity", _identity)
        set_(self, "_allowed", _allowed)
        set_(self, "_source", _source)
        # Unknown values handed to user code; see engine._call.
        set_(self, "_touched", [])

    # --- Values ----------------------------------------------------------

    @property
    def inputs(self) -> Any:
        inputs = self._state.inputs
        unknown = collect_unknowns(inputs)
        if not unknown:
            return inputs
        if isinstance(inputs, dict):
            return _TrackedInputs(inputs, self._touch)
        if not getattr(type(inputs), "__blprint_inputs__", False):
            self._touched.extend(unknown)
        return inputs

    @property
    def computed(self) -> dict[str, Any]:
        """Computed values by name."""
        return self._state.computed

    @property
    def objects(self) -> dict[str, Any]:
        """Raw results by key; prefer :meth:`resource` to read attributes."""
        return self._state.objects

    @property
    def services(self) -> S:
        """Application object passed as ``Engine(context=...)``."""
        return self._state.services

    @property
    def report(self) -> Any:
        return self._state.report

    @property
    def request_id(self) -> str | None:
        return self._state.request_id

    @property
    def resource_path(self) -> str:
        """Address of the current object, including the recipe name."""
        return self._require_identity().path

    @property
    def resource_id(self) -> str:
        """Deterministic correlation id of the current object."""
        return self._require_identity().uuid()

    def _require_identity(self) -> ResourceIdentity:
        if self._identity is None:
            raise ResolutionError(
                "The identity of an object is only available while that "
                "object is being resolved"
            )
        return self._identity

    def _touch(self, value: Any) -> Any:
        self._touched.extend(collect_unknowns(value))
        return value

    # --- References ------------------------------------------------------

    def resolve_path(self, path: str, default: Any = MISSING) -> Any:
        """Resolve a reference path; see :class:`blprint.Ref`."""
        segments = parse_path(path)
        try:
            return self._touch(self._resolve(segments, path))
        except (MissingAttributeError, SkippedDependencyError):
            if default is MISSING:
                raise
            return default

    def resolve(self, value: Any, *, templates: bool = True) -> Any:
        """Resolve all Refs and templates inside ``value``."""
        return resolve_value(value, self, templates=templates)

    def resource(self, key: str, default: Any = MISSING) -> Any:
        """Read an object declared in ``deps``.

        Returns its typed form if it has one, otherwise a
        :class:`ResourceView`; a mapping by item key for collections; and the
        outputs of nested recipes. ``default`` is returned if it was skipped.
        """
        try:
            return self._as_resource(self._outcome(key), key)
        except SkippedDependencyError:
            if default is MISSING:
                raise
            return default

    def _outcome(self, key: str) -> Any:
        if self._allowed is not None and key not in self._allowed:
            raise DependencyError(
                f"{self._source} reads object {key!r} without declaring it; "
                "add it to deps"
            )
        if key in self._state.objects:
            return self._state.objects[key]
        if self._state.objects_unknown:
            return self._unknown(key)
        raise ResolutionError(f"Object {key!r} has not been processed")

    def _unknown(self, key: str, attribute: str = "") -> Unknown:
        suffix = f".{attribute}" if attribute else ""
        return Unknown(self._state.address(key), f"objects.{key}{suffix}")

    def _as_resource(self, outcome: Any, label: str) -> Any:
        if isinstance(outcome, Unknown):
            return self._touch(outcome)
        if isinstance(outcome, CollectionResult):
            return {
                item: self._as_resource(result, f"{label}[{item}]")
                for item, result in outcome.items.items()
                if not _skipped(result)
            }
        if isinstance(outcome, RecipeResult):
            outputs = outcome.outputs
            if not isinstance(outputs, Mapping):
                return self._touch(outputs)
            return ResourceView(
                outputs,
                lambda name: self._touch(
                    traverse(outputs, (name,), f"objects.{label}.outputs.{name}")
                ),
            )
        if _skipped(outcome):
            raise SkippedDependencyError(label)
        if outcome.action is Action.BLOCKED and outcome._data is None:
            return self._touch(self._unknown(label))
        if outcome._codec is not None:
            return self._touch(self._typed(outcome, label))
        return ResourceView(
            {"id": outcome.external_id, **self._data(outcome)[0]},
            lambda name: self._touch(
                self._attribute(outcome, (name,), f"objects.{label}.{name}", label)
            ),
        )

    def _typed(self, result: ObjectResult, label: str) -> Any:
        known, incomplete = self._data(result)
        if not incomplete and known is result.data:
            return result.value
        data = dict(known)
        if result.external_id is not None:
            data.setdefault("id", result.external_id)
        if not incomplete:
            return result._codec.load({**(result.payload or {}), **data})
        load_planned = getattr(result._codec, "load_planned", None)
        if load_planned is None:
            return self._unknown(label)
        return load_planned(data, lambda name: self._unknown(label, name))

    def _data(self, result: ObjectResult) -> tuple[Mapping[str, Any], bool]:
        """Attributes of an object, and whether more may still be added.

        Outputs see its final state. An object sees what the patches it depends
        on have changed; other patches may run at any time and are ignored.
        """
        if self._state.latest is not None:
            return self._state.latest(result)
        data, incomplete = result.data, result.planned
        patches: list[ObjectResult] = []
        for key in sorted(self._allowed or ()):
            outcome = self._state.objects.get(key)
            group = isinstance(outcome, CollectionResult)
            patches += [
                item
                for item in (outcome.items.values() if group else (outcome,))
                if isinstance(item, ObjectResult) and item._patched == result.key
            ]
        for patch in sorted(patches, key=lambda item: item._version):
            if patch.planned:
                names = patch._data if patch.payload is None else patch.payload
                data = {**data, **{n: patch.data.get(n) for n in names or ()}}
                incomplete = True
            else:
                data = patch.data
        return data, incomplete

    def _attribute(
        self, result: ObjectResult, segments: tuple[Any, ...], path: str, label: str
    ) -> Any:
        """Read an attribute of one object."""
        if _skipped(result):
            raise SkippedDependencyError(label)
        unknown = Unknown(self._state.address(label), path)
        if result.action is Action.BLOCKED and result._data is None:
            return unknown
        data, incomplete = self._data(result)
        if not segments:
            if result.planned:
                return unknown
            return {**data, "id": result.external_id}
        if segments[0] == "id":
            if result.external_id is None:
                return unknown
            return traverse(result.external_id, segments[1:], path)
        # An attribute missing from a planned object may still be generated.
        on_missing = (lambda: unknown) if incomplete else None
        return traverse(data, segments, path, on_missing)

    def _walk(self, outcome: Any, rest: tuple[Any, ...], path: str, label: str) -> Any:
        if isinstance(outcome, Unknown):
            return Unknown(outcome.address, path)
        if isinstance(outcome, CollectionResult):
            if not rest or rest[0] is SPLAT:
                values = {
                    item: self._walk(result, rest[1:], path, f"{label}[{item}]")
                    for item, result in outcome.items.items()
                    if not _skipped(result)
                }
                return list(values.values()) if rest else values
            if rest[0] not in outcome.items:
                raise MissingAttributeError(
                    f"Cannot resolve {path!r}: {label!r} has no item {rest[0]!r}"
                )
            return self._walk(
                outcome.items[rest[0]], rest[1:], path, f"{label}[{rest[0]}]"
            )
        if isinstance(outcome, RecipeResult):
            if not rest or rest[0] != "outputs":
                raise ResolutionError(
                    f"Cannot resolve {path!r}: use objects.{label}.outputs.<name>"
                )
            return traverse(outcome.outputs, rest[1:], path)
        return self._attribute(outcome, rest, path, label)

    def _resolve(self, segments: tuple[Any, ...], path: str) -> Any:
        root, rest = segments[0], segments[1:]
        if root == "inputs":
            return traverse(self._state.inputs, rest, path)
        if root == "resource":
            identity = self._require_identity()
            if rest in (("uuid",), ("id",)):
                return identity.uuid()
            if rest in (("path",), ("key",)):
                return getattr(identity, rest[0])
            raise ResolutionError(
                f"Cannot resolve {path!r}: use resource.uuid, .path or .key"
            )
        if root == "objects":
            if not rest:
                raise ResolutionError(f"Cannot resolve {path!r}: missing key")
            return self._walk(self._outcome(rest[0]), rest[1:], path, rest[0])
        if root not in self._state.computed:
            raise ResolutionError(
                f"Cannot resolve {path!r}: computed value {root!r} is not available"
            )
        return traverse(self._state.computed[root], rest, path)

    # --- Shortcuts for computed values -----------------------------------

    def __getitem__(self, name: str) -> Any:
        return self._touch(self._state.computed[name])

    def get(self, name: str, default: Any = None) -> Any:
        return self._touch(self._state.computed.get(name, default))

    def __getattr__(self, name: str) -> Any:
        if not name.startswith("_"):
            for source in (self._state.extras, self._state.computed):
                if name in source:
                    return self._touch(source[name])
        raise AttributeError(name)

    def __setattr__(self, name: str, value: Any) -> None:
        if name in _OWN:
            setattr(self._state, name, value)
        elif hasattr(type(self), name):
            raise AttributeError(f"Context.{name} is read-only")
        else:
            self._state.extras[name] = value

    def __contains__(self, name: str) -> bool:
        return name in self._state.computed


def _skipped(outcome: Any) -> bool:
    return isinstance(outcome, ObjectResult) and outcome.action is Action.SKIPPED


__all__ = ["Context", "ResourceView", "ScopeState", "ResourceIdentity"]
