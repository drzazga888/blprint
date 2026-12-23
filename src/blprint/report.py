"""Run report, serialization, and run status enums."""

from __future__ import annotations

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


class Phase(str, Enum):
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


@dataclass
class ObjectResult:
    key: str
    object_type: str
    action: Action
    external_id: str | None = None
    changes: dict[str, FieldChange] = field(default_factory=dict)
    payload: Any = None
    current: Any = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "key": self.key,
            "object_type": self.object_type,
            "action": self.action.value,
            "external_id": self.external_id,
            "changes": {
                name: {"before": change.before, "after": change.after}
                for name, change in self.changes.items()
            },
            "payload": self.payload,
            "current": self.current,
        }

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
        )


@dataclass
class RunError:
    code: str
    message: str
    phase: Phase | None = None
    node: str | None = None
    object_type: str | None = None
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "message": self.message,
            "phase": self.phase.value if self.phase is not None else None,
            "node": self.node,
            "object_type": self.object_type,
            "details": self.details,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "RunError":
        phase = data.get("phase")
        return cls(
            code=data["code"],
            message=data["message"],
            phase=Phase(phase) if phase is not None else None,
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
    phase: Phase = Phase.INPUTS
    objects: dict[str, ObjectResult] = field(default_factory=dict)
    errors: list[RunError] = field(default_factory=list)
    metadata: dict[str, Any] = field(default_factory=dict)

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

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": 1,
            "recipe": self.recipe,
            "mode": self.mode.value,
            "status": self.status.value,
            "phase": self.phase.value,
            "objects": {
                key: result.to_dict() for key, result in self.objects.items()
            },
            "errors": [error.to_dict() for error in self.errors],
            "metadata": dict(self.metadata),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "RunReport":
        return cls(
            recipe=data["recipe"],
            mode=ExecutionMode(data.get("mode", ExecutionMode.APPLY.value)),
            status=RunStatus(data.get("status", RunStatus.OK.value)),
            phase=Phase(data.get("phase", Phase.INPUTS.value)),
            objects={
                key: ObjectResult.from_dict(value)
                for key, value in (data.get("objects") or {}).items()
            },
            errors=[
                RunError.from_dict(error)
                for error in (data.get("errors") or [])
            ],
            metadata=dict(data.get("metadata") or {}),
        )


__all__ = [
    "ExecutionMode",
    "RunStatus",
    "Phase",
    "Action",
    "ObjectResult",
    "RunError",
    "RunReport",
]
