"""Conversion between typed Python objects and field mappings."""

from __future__ import annotations

import dataclasses
import functools
import types
import typing
from collections.abc import Mapping
from typing import Any, Callable, Generic, Protocol, TypeVar

from .model import Ref
from .values import UNSET, Unknown

T = TypeVar("T")

_SERVER_KEY = "blprint_server_field"


class ObjectCodec(Protocol[T]):
    """Converts one Python type to and from a field mapping."""

    def dump(self, obj: T) -> Mapping[str, Any]: ...

    def load(self, data: Mapping[str, Any]) -> T: ...


def server_field() -> Any:
    """Declare a dataclass field that is only ever set by the target.

    It is never part of a payload and is ``UNSET`` until the object was read
    from the target.
    """
    return dataclasses.field(default=UNSET, metadata={_SERVER_KEY: True})


def _dump(value: Any) -> Any:
    if isinstance(value, (Ref, Unknown)):
        return value
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {
            item.name: _dump(getattr(value, item.name))
            for item in dataclasses.fields(value)
            if not item.metadata.get(_SERVER_KEY)
            and getattr(value, item.name) is not UNSET
        }
    if isinstance(value, Mapping):
        return {key: _dump(item) for key, item in value.items()}
    if type(value) in (list, tuple):
        return type(value)(_dump(item) for item in value)
    return value


@functools.lru_cache(maxsize=512)
def _hints(cls: Any) -> Mapping[str, Any]:
    try:
        return typing.get_type_hints(cls)
    except Exception:
        # Forward references to local names cannot be evaluated; nested
        # values then stay plain mappings.
        return {}


_MakeUnknown = Callable[[str], Unknown]


def _nested(unknown: _MakeUnknown, parent: str) -> _MakeUnknown:
    return lambda name: unknown(f"{parent}.{name}")


def _is_model(cls: Any) -> bool:
    return hasattr(cls, "model_dump") and hasattr(cls, "model_validate")


def _load(annotation: Any, value: Any, unknown: _MakeUnknown | None = None) -> Any:
    """Rebuild nested typed objects below ``Optional``/``list``/``dict``.

    ``unknown`` is given for planned objects, which may lack attributes.
    """
    if value is None or isinstance(value, Unknown):
        return value
    origin = typing.get_origin(annotation)
    # On Python 3.10, list[X] is an instance of type as well.
    if origin is None and isinstance(annotation, type):
        codec: Any = None
        if dataclasses.is_dataclass(annotation):
            codec = DataclassCodec(annotation)
        elif _is_model(annotation):
            codec = PydanticCodec(annotation)
        if codec is not None and isinstance(value, Mapping):
            if unknown is not None:
                return codec.load_planned(value, unknown)
            return codec.load(value)
        return value
    args = typing.get_args(annotation)
    if origin in (typing.Union, types.UnionType):
        candidates = [arg for arg in args if arg is not type(None)]
        if len(candidates) == 1:
            return _load(candidates[0], value, unknown)
        return value
    if origin is list and isinstance(value, (list, tuple)):
        return [_load(args[0], item, unknown) for item in value]
    if origin is tuple and len(args) == 2 and args[1] is Ellipsis:
        if isinstance(value, (list, tuple)):
            return tuple(_load(args[0], item, unknown) for item in value)
    if origin is dict and isinstance(value, Mapping):
        return {k: _load(args[1], item, unknown) for k, item in value.items()}
    return value


class DataclassCodec(Generic[T]):
    """Codec for dataclasses; unknown record keys are ignored on load."""

    def __init__(self, cls: type[T]) -> None:
        self.cls = cls

    def dump(self, obj: T) -> Mapping[str, Any]:
        return _dump(obj)

    def load(self, data: Mapping[str, Any]) -> T:
        hints = _hints(self.cls)  # type: ignore[arg-type]
        init: dict[str, Any] = {}
        for item in dataclasses.fields(self.cls):  # type: ignore[arg-type]
            if item.init and item.name in data:
                init[item.name] = _load(hints.get(item.name), data[item.name])
        return self.cls(**init)

    def load_planned(
        self, data: Mapping[str, Any], unknown: Callable[[str], Unknown]
    ) -> T:
        # __init__/__post_init__ may inspect values that do not exist yet.
        hints = _hints(self.cls)  # type: ignore[arg-type]
        obj = object.__new__(self.cls)
        for item in dataclasses.fields(self.cls):  # type: ignore[arg-type]
            value = (
                _load(
                    hints.get(item.name),
                    data[item.name],
                    _nested(unknown, item.name),
                )
                if item.name in data
                else unknown(item.name)
            )
            object.__setattr__(obj, item.name, value)
        return obj


class PydanticCodec(Generic[T]):
    """Codec for pydantic v2 models (duck-typed; pydantic is not imported).

    Fields that were never set are omitted from the payload. Payloads and
    records use field aliases; record keys without a field are ignored unless
    the model allows extra fields.
    """

    def __init__(self, cls: type[T]) -> None:
        self.cls = cls

    def _fields(self) -> list[tuple[str, Any, str, str]]:
        """``(name, annotation, key in records, key for validation)``."""
        found = []
        for name, info in self.cls.model_fields.items():  # type: ignore[attr-defined]
            key = info.serialization_alias or info.alias or name
            accepts = info.validation_alias or info.alias or name
            found.append(
                (
                    name,
                    info.annotation,
                    key,
                    accepts if isinstance(accepts, str) else key,
                )
            )
        return found

    def dump(self, obj: Any) -> Mapping[str, Any]:
        return obj.model_dump(exclude_unset=True, by_alias=True)

    def load(self, data: Mapping[str, Any]) -> T:
        values = {
            accepts: data[key] for _, _, key, accepts in self._fields() if key in data
        }
        if self.cls.model_config.get("extra") == "allow":  # type: ignore[attr-defined]
            values = {**data, **values}
        return self.cls.model_validate(values)  # type: ignore[attr-defined]

    def load_planned(
        self, data: Mapping[str, Any], unknown: Callable[[str], Unknown]
    ) -> T:
        obj = self.cls.model_construct()  # type: ignore[attr-defined]
        for name, annotation, key, _ in self._fields():
            obj.__dict__[name] = (
                _load(
                    annotation,
                    data[key],
                    _nested(unknown, key),
                )
                if key in data
                else unknown(key)
            )
        return obj


class CodecRegistry:
    """Finds the codec of a type; dataclasses and pydantic work out of the box."""

    def __init__(self, codecs: Mapping[type, ObjectCodec[Any]] | None = None) -> None:
        self._codecs: dict[type, ObjectCodec[Any]] = dict(codecs or {})

    def register(self, cls: type, codec: ObjectCodec[Any]) -> None:
        self._codecs[cls] = codec

    def for_type(self, cls: type) -> ObjectCodec[Any] | None:
        for base in cls.__mro__:
            if base in self._codecs:
                return self._codecs[base]
        if issubclass(cls, (Ref, Unknown)):
            return None
        if dataclasses.is_dataclass(cls):
            return DataclassCodec(cls)
        if _is_model(cls):
            return PydanticCodec(cls)
        return None

    def for_object(self, value: Any) -> ObjectCodec[Any] | None:
        if isinstance(value, (Mapping, type)):
            return None
        return self.for_type(type(value))


__all__ = [
    "ObjectCodec",
    "DataclassCodec",
    "PydanticCodec",
    "CodecRegistry",
    "server_field",
]
