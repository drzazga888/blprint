"""Run report, serialization, and run status enums."""

from __future__ import annotations

import math
from collections.abc import Mapping as MappingABC
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from .errors import ExecutionError
from .model import FieldChange


class ExecutionMode(str, Enum):
    """How far a run should go."""

    VALIDATE = "validate"
    PREVALIDATE = "prevalidate"
    APPLY = "apply"


class RunStatus(str, Enum):
    OK = "ok"
    FAILED = "failed"


class Stage(str, Enum):
    INPUTS = "inputs"
    COMPUTED = "computed"
    VALIDATIONS = "validations"
    OBJECTS = "objects"
    HOOKS = "hooks"
    DONE = "done"


class Action(str, Enum):
    CREATED = "created"
    UPDATED = "updated"
    UNCHANGED = "unchanged"
    PLANNED_CREATE = "planned_create"
    PLANNED_UPDATE = "planned_update"
    BLOCKED = "blocked"


def _json_safe(value: Any) -> Any:
    """Convert arbitrary values into JSON-compatible primitives."""
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, Enum):
        return _json_safe(value.value)
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else str(value)
    if isinstance(value, str):
        return value
    if isinstance(value, MappingABC):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set, frozenset)):
        return [_json_safe(item) for item in value]
    return str(value)


@dataclass
class ObjectResult:
    key: str
    object_type: str
    action: Action
    external_id: str | None = None
    changes: dict[str, FieldChange] = field(default_factory=dict)
    payload: Any = None
    current: Any = None
    blocked_by: tuple[str, ...] = ()

    def to_dict(
        self,
        *,
        include_payload: bool = False,
        include_current: bool = False,
    ) -> dict[str, Any]:
        data: dict[str, Any] = {
            "key": self.key,
            "object_type": self.object_type,
            "action": self.action.value,
            "external_id": self.external_id,
            "changes": {
                name: {
                    "before": _json_safe(change.before),
                    "after": _json_safe(change.after),
                }
                for name, change in self.changes.items()
            },
            "blocked_by": list(self.blocked_by),
        }
        if include_payload:
            data["payload"] = _json_safe(self.payload)
        if include_current:
            data["current"] = _json_safe(self.current)
        return data

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ObjectResult":
        changes = {
            name: FieldChange(
                before=change.get("before"), after=change.get("after")
            )
            for name, change in (data.get("changes") or {}).items()
        }
        return cls(
            key=data["key"],
            object_type=data["object_type"],
            action=Action(data["action"]),
            external_id=data.get("external_id"),
            changes=changes,
            payload=data.get("payload"),
            current=data.get("current"),
            blocked_by=tuple(data.get("blocked_by") or ()),
        )


@dataclass
class RunError:
    code: str
    message: str
    stage: Stage | None = None
    node: str | None = None
    object_type: str | None = None
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "message": self.message,
            "stage": self.stage.value if self.stage is not None else None,
            "node": self.node,
            "object_type": self.object_type,
            "details": _json_safe(self.details),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "RunError":
        stage = data.get("stage")
        return cls(
            code=data["code"],
            message=data["message"],
            stage=Stage(stage) if stage is not None else None,
            node=data.get("node"),
            object_type=data.get("object_type"),
            details=dict(data.get("details") or {}),
        )


@dataclass
class RunReport:
    """Result of a recipe run, including partial objects on failure."""

    recipe: str
    mode: ExecutionMode = ExecutionMode.APPLY
    status: RunStatus = RunStatus.OK
    stage: Stage = Stage.INPUTS
    objects: dict[str, ObjectResult] = field(default_factory=dict)
    errors: list[RunError] = field(default_factory=list)
    warnings: list[RunError] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return self.status is RunStatus.OK and not self.errors

    @property
    def object_ids(self) -> dict[str, str]:
        """External ids of objects known after this run (for resume/upsert)."""
        return {
            key: result.external_id
            for key, result in self.objects.items()
            if result.external_id is not None
        }

    def raise_for_error(self) -> None:
        if not self.ok:
            raise ExecutionError(self)

    def to_dict(
        self,
        *,
        include_payload: bool = False,
        include_current: bool = False,
    ) -> dict[str, Any]:
        return {
            "version": 1,
            "recipe": self.recipe,
            "mode": self.mode.value,
            "status": self.status.value,
            "stage": self.stage.value,
            "objects": {
                key: result.to_dict(
                    include_payload=include_payload,
                    include_current=include_current,
                )
                for key, result in self.objects.items()
            },
            "errors": [error.to_dict() for error in self.errors],
            "warnings": [warning.to_dict() for warning in self.warnings],
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "RunReport":
        return cls(
            recipe=data["recipe"],
            mode=ExecutionMode(data.get("mode", ExecutionMode.APPLY.value)),
            status=RunStatus(data.get("status", RunStatus.OK.value)),
            stage=Stage(data.get("stage", Stage.INPUTS.value)),
            objects={
                key: ObjectResult.from_dict(value)
                for key, value in (data.get("objects") or {}).items()
            },
            errors=[
                RunError.from_dict(error)
                for error in (data.get("errors") or [])
            ],
            warnings=[
                RunError.from_dict(warning)
                for warning in (data.get("warnings") or [])
            ],
        )


__all__ = [
    "ExecutionMode",
    "RunStatus",
    "Stage",
    "Action",
    "ObjectResult",
    "RunError",
    "RunReport",
]
