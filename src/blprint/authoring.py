"""Class-based recipes: plain typed methods compiled into a ``Recipe``.

Dependencies follow from parameter names: a parameter called ``project``
receives the resource, computed value, or input of that name, and ``ctx``
receives the :class:`~blprint.Context`. Methods are only inspected by
signature, never executed to discover dependencies.
"""

from __future__ import annotations

import copy
import functools
import inspect
import operator
import types
import typing
from collections.abc import Callable
from typing import Any, ClassVar

from .errors import InputError, RecipeError
from .model import (
    Computed,
    Hooks,
    ObjectGroup,
    ObjectSpec,
    PatchSpec,
    Recipe,
    RecipeSpec,
    Ref,
    Validation,
    key_names,
)
from .values import MISSING, collect_unknowns


class _Param:
    def __init__(
        self, default: Any, sensitive: bool, parse: Callable[[Any], Any] | None
    ) -> None:
        self.default = default
        self.sensitive = sensitive
        self.parse = parse

    def parsed(self, value: Any) -> Any:
        if self.parse is None:
            return value
        try:
            return self.parse(value)
        except Exception as exc:
            # Validation messages usually quote (parts of) the value.
            reason = "invalid value" if self.sensitive else exc
            raise InputError(f"{self.name}: {reason}") from (
                None if self.sensitive else exc
            )

    def __set_name__(self, owner: type, name: str) -> None:
        self.name = name

    def __get__(self, instance: Any, owner: Any) -> Any:
        # Only reached for values that are not known yet; all others are
        # ordinary instance attributes.
        if instance is None:
            return self
        try:
            value = instance.__dict__["_unknown"][self.name]
        except KeyError:
            raise AttributeError(self.name) from None
        return instance._touch(value)


def input_param(
    *,
    default: Any = MISSING,
    sensitive: bool = False,
    parse: Callable[[Any], Any] | None = None,
) -> Any:
    """Declare an input; required unless ``default`` is given.

    The annotation is for type checkers only. ``parse(value)`` validates and
    converts a given value, and raises to reject it; defaults are not parsed.
    """
    return _Param(default, sensitive, parse)


class _Step:
    """A decorated method."""

    def __init__(self, kind: str, fn: Callable[..., Any], options: dict[str, Any]):
        self.kind = kind
        self.fn = fn
        self.options = options

    def __get__(self, instance: Any, owner: Any) -> Any:
        # Methods stay callable, so steps can be unit-tested directly.
        return self if instance is None else types.MethodType(self.fn, instance)


def _decorator(kind: str, fn: Any, options: dict[str, Any]) -> Any:
    if fn is not None:
        return _Step(kind, fn, options)
    return lambda function: _Step(kind, function, options)


def computed(fn: Any = None) -> Any:
    """Compute a value from inputs and other computed values."""
    return _decorator("computed", fn, {})


def validation(fn: Any = None, *, message: str | None = None) -> Any:
    """Check inputs and computed values before anything is mutated."""
    return _decorator("validation", fn, {"message": message})


def resource(fn: Any = None, *, object_type: str | None = None, **options: Any) -> Any:
    """Define an object; return its fields, or ``None`` to skip it.

    ``options`` are those of :class:`~blprint.ObjectSpec`. ``object_type``
    defaults to the method name. With ``for_each`` (and ``item_key``,
    ``max_concurrency``) the method defines a collection and receives the item
    as its first argument.
    """
    return _decorator("resource", fn, {"object_type": object_type, **options})


def patch(target: str, **options: Any) -> Any:
    """Define a later update of the resource ``target``."""
    return _decorator("patch", None, {"target": target, **options})


def nested(recipe: Any, **options: Any) -> Any:
    """Embed another recipe; the method returns its inputs."""
    return _decorator("nested", None, {"recipe": recipe, **options})


def output(fn: Any = None) -> Any:
    """Expose a value in ``report.outputs``."""
    return _decorator("output", fn, {})


_RESERVED = ("compile", "context", "hooks", "recipe_name", "recipe_version")
_GROUP_OPTIONS = ("for_each", "item_key", "max_concurrency", "aliases")


class RecipeClass:
    """Base class of class-based recipes.

    Instances hold the inputs of one run as attributes; ``self.context`` is
    the application object given to ``Engine(context=...)``. Subclasses
    inherit and may override inputs and steps.
    """

    #: Name of the recipe; defaults to the class name.
    recipe_name: ClassVar[str | None] = None
    recipe_version: ClassVar[str | None] = None
    hooks: ClassVar[Hooks | None] = None
    __blprint_inputs__ = True

    context: Any

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        for name in _RESERVED:
            if isinstance(vars(cls).get(name), (_Param, _Step)):
                raise RecipeError(f"{cls.__name__}.{name} is a reserved name")
        params = {
            name: value
            for name, value in _members(cls).items()
            if isinstance(value, _Param)
        }
        cls.__signature__ = inspect.Signature(  # type: ignore[attr-defined]
            [
                inspect.Parameter(
                    name,
                    inspect.Parameter.KEYWORD_ONLY,
                    default=inspect.Parameter.empty
                    if param.default is MISSING
                    else param.default,
                )
                for name, param in params.items()
            ]
        )

    def __init__(self, **inputs: Any) -> None:
        try:
            bound = inspect.signature(type(self)).bind(**inputs)
        except TypeError as exc:
            raise ValueError(str(exc)) from exc
        self._unknown: dict[str, Any] = {}
        self._touch: Callable[[Any], Any] = lambda value: value
        for name, param in _members(type(self)).items():
            if not isinstance(param, _Param):
                continue
            if name not in bound.arguments:
                setattr(self, name, copy.deepcopy(param.default))
            elif collect_unknowns(bound.arguments[name]):
                self._unknown[name] = bound.arguments[name]
            else:
                setattr(self, name, param.parsed(bound.arguments[name]))

    @classmethod
    def compile(cls) -> Recipe:
        """Return the equivalent :class:`~blprint.Recipe`."""
        if "_blprint_recipe" not in cls.__dict__:
            cls._blprint_recipe = _compile(cls)  # type: ignore[attr-defined]
        return cls._blprint_recipe  # type: ignore[attr-defined, no-any-return]


def _members(cls: type) -> dict[str, Any]:
    """Class attributes in definition order, base classes first."""
    members: dict[str, Any] = {}
    for base in reversed(cls.__mro__):
        members.update(vars(base))
    return members


def _optional_params(fn: Callable[..., Any]) -> set[str]:
    """Parameters that accept ``None``, going by annotation."""
    try:
        hints = typing.get_type_hints(fn)
    except Exception:
        # Annotations naming local classes cannot be evaluated.
        hints = dict(getattr(fn, "__annotations__", {}))
    found = set()
    for name, hint in hints.items():
        if isinstance(hint, str):
            parts = [part.strip() for part in hint.split("|")]
            if "None" in parts or "Optional[" in hint:
                found.add(name)
        elif type(None) in typing.get_args(hint):
            found.add(name)
    return found


def _read_resource(key: str, default: Any, ctx: Any) -> Any:
    return ctx.resource(key, default)


def _compile(cls: type[RecipeClass]) -> Recipe:
    members = _members(cls)
    steps = {n: v for n, v in members.items() if isinstance(v, _Step)}
    params = {n: v for n, v in members.items() if isinstance(v, _Param)}
    computed_names = {n for n, s in steps.items() if s.kind == "computed"}
    objects = {
        n for n, s in steps.items() if s.kind in ("resource", "patch", "nested")
    }

    def bind(name: str, step: _Step, *, item: bool = False) -> tuple[Any, tuple[Any, ...]]:
        """Return ``fn(ctx[, item])`` and the dependencies of a method."""
        source = f"{cls.__name__}.{name}"
        parameters = list(inspect.signature(step.fn).parameters.values())[1:]
        if item:
            if not parameters:
                raise RecipeError(f"{source} must accept the collection item")
            parameters = parameters[1:]
        optional = _optional_params(step.fn)
        allowed = computed_names | set(params) | {"ctx"}
        if step.kind not in ("computed", "validation"):
            allowed |= objects
        readers: dict[str, Callable[[Any], Any]] = {}
        deps: list[Any] = []
        unknown = []
        for parameter in parameters:
            key = parameter.name
            has_default = parameter.default is not inspect.Parameter.empty
            if key not in allowed:
                if not has_default:
                    unknown.append(key)
            elif key == "ctx":
                readers[key] = lambda ctx: ctx
            elif key in objects:
                default = (
                    parameter.default
                    if has_default
                    else None if key in optional
                    else MISSING
                )
                readers[key] = functools.partial(_read_resource, key, default)
                deps.append(Ref(f"objects.{key}"))
            elif key in computed_names:
                readers[key] = operator.itemgetter(key)
                deps.append(key)
            else:
                readers[key] = operator.attrgetter(f"inputs.{key}")
        if unknown:
            raise RecipeError(
                f"{source} has parameters that are not an available input or "
                f"step: {key_names(unknown)}"
            )

        def call(ctx: Any, *args: Any) -> Any:
            instance = copy.copy(ctx.inputs)
            instance.context = ctx.services
            instance._touch = ctx._touch
            values = {key: read(ctx) for key, read in readers.items()}
            return step.fn(instance, *args, **values)

        return call, tuple(deps)

    computed_specs: list[Computed] = []
    validations: list[Validation] = []
    specs: list[Any] = []
    outputs: dict[str, Any] = {}
    for name, step in steps.items():
        options = dict(step.options)
        extra = tuple(options.pop("deps", ()))
        if step.kind == "resource":
            options["object_type"] = options["object_type"] or name
        if "for_each" in options:
            group = {k: options.pop(k) for k in _GROUP_OPTIONS if k in options}
            fn, deps = bind(name, step, item=True)

            def factory(item: Any, fn: Any = fn, options: Any = options) -> ObjectSpec:
                return ObjectSpec(fields=lambda ctx: fn(ctx, item), **options)

            specs.append(
                ObjectGroup(
                    key=name,
                    factory=factory,
                    deps=deps + extra,
                    when=options.pop("when", True),
                    **group,
                )
            )
            continue
        fn, deps = bind(name, step)
        if step.kind == "computed":
            computed_specs.append(Computed(name, fn, deps))
        elif step.kind == "validation":
            validations.append(Validation(name, fn, options["message"]))
        elif step.kind == "output":
            outputs[name] = fn
        elif step.kind == "nested":
            specs.append(
                RecipeSpec(key=name, inputs=fn, deps=deps + extra, **options)
            )
        else:
            spec_type = ObjectSpec if step.kind == "resource" else PatchSpec
            specs.append(
                spec_type(key=name, fields=fn, deps=deps + extra, **options)
            )
    return Recipe(
        name=cls.recipe_name or cls.__name__,
        inputs_schema=cls,
        computed=tuple(computed_specs),
        validations=tuple(validations),
        objects=tuple(specs),
        hooks=cls.hooks or Hooks(),
        outputs=outputs,
        version=cls.recipe_version,
        sensitive_inputs=tuple(n for n, p in params.items() if p.sensitive),
    )


__all__ = [
    "RecipeClass",
    "computed",
    "input_param",
    "nested",
    "output",
    "patch",
    "resource",
    "validation",
]
