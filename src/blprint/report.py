"""Run report, serialization, and run status enums."""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from enum import Enum
from typing import Any

from .errors import ExecutionError
from .model import FieldChange
from .redact import Redactor


class ExecutionMode(str, Enum):
    """How far a run should go."""

    VALIDATE = "validate"
    PLAN = "plan"
    APPLY = "apply"


class RunStatus(str, Enum):
    OK = "ok"
    FAILED = "failed"


class Stage(str, Enum):
    INPUTS = "inputs"
    COMPUTED = "computed"
    VALIDATIONS = "validations"
    OBJECTS = "objects"
    OUTPUTS = "outputs"
    HOOKS = "hooks"
    DONE = "done"


class Action(str, Enum):
    CREATED = "created"
    UPDATED = "updated"
    UNCHANGED = "unchanged"
    #: Existing object read by a READ_ONLY spec.
    READ = "read"
    #: Not reconciled; see ``ObjectResult.reason``.
    SKIPPED = "skipped"
    PLANNED_CREATE = "planned_create"
    PLANNED_UPDATE = "planned_update"
    #: Cannot be decided before other objects are applied.
    BLOCKED = "blocked"
    #: A create was sent but its outcome is not known.
    UNCERTAIN = "uncertain"


_PLANNED = (Action.PLANNED_CREATE, Action.PLANNED_UPDATE, Action.BLOCKED)


@dataclass
class ObjectResult:
    """Result of one object, identified by its address (``key``).

    ``payload``, ``current``, and ``changes`` hold raw values; they are masked
    by ``to_dict()`` and left out of ``repr()``.
    """

    key: str
    object_type: str
    action: Action
    external_id: str | None = None
    changes: dict[str, FieldChange] = field(default_factory=dict, repr=False)
    payload: Any = field(default=None, repr=False)
    current: Any = field(default=None, repr=False)
    #: Addresses of the objects that must be applied first (BLOCKED).
    blocked_by: tuple[str, ...] = ()
    #: ``object``, ``patch``, ``group``, or ``recipe``. The last two only show
    #: up when a collection or nested recipe is skipped or blocked as a whole.
    kind: str = "object"
    target: str | None = None
    #: Reference paths that are only known after apply (BLOCKED).
    unresolved: tuple[str, ...] = ()
    #: Addresses this object depends on.
    depends_on: tuple[str, ...] = ()
    reason: str | None = None
    #: The reconciled object as its Python type, if the spec has one.
    value: Any = field(default=None, repr=False, compare=False)
    _data: Any = field(default=None, repr=False, compare=False)
    #: For patches: address of the patched object, and how many mutations of it
    #: preceded this result.
    _patched: str | None = field(default=None, repr=False, compare=False)
    _version: int = field(default=0, repr=False, compare=False)
    _codec: Any = field(default=None, repr=False, compare=False)
    _sensitive: tuple[str, ...] = field(default=(), repr=False, compare=False)
    _redactor: Redactor = field(
        default_factory=Redactor, repr=False, compare=False
    )

    @property
    def planned(self) -> bool:
        """True while the final state is not known yet."""
        return self.action in _PLANNED

    @property
    def data(self) -> Mapping[str, Any]:
        """Latest known attributes, as seen by references."""
        for candidate in (self._data, self.current, self.payload):
            if candidate is not None:
                return candidate
        return {}

    def redacted_changes(self) -> dict[str, dict[str, Any]]:
        changes: dict[str, dict[str, Any]] = {}
        for name, change in self.changes.items():
            before, after = (
                self._redactor.data({name: item}, self._sensitive)[name]
                for item in (change.before, change.after)
            )
            changes[name] = {"before": before, "after": after}
        return changes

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
            "changes": self.redacted_changes(),
            "blocked_by": list(self.blocked_by),
            "kind": self.kind,
            "target": self.target,
            "unresolved": list(self.unresolved),
            "depends_on": list(self.depends_on),
            "reason": self.reason,
        }
        if include_payload:
            data["payload"] = self._redactor.data(self.payload, self._sensitive)
        if include_current:
            data["current"] = self._redactor.data(self.current, self._sensitive)
        return data

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "ObjectResult":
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
            kind=data.get("kind", "object"),
            target=data.get("target"),
            unresolved=tuple(data.get("unresolved") or ()),
            depends_on=tuple(data.get("depends_on") or ()),
            reason=data.get("reason"),
        )


@dataclass
class CollectionResult:
    """Results of an ``ObjectGroup`` by item key, as seen in ``ctx.objects``."""

    items: dict[str, Any] = field(default_factory=dict)

    @property
    def planned(self) -> bool:
        """True while items are only planned."""
        return any(item.planned for item in self.items.values())


@dataclass
class RecipeResult:
    """Outputs of a nested recipe, as seen in ``ctx.objects``."""

    outputs: Any = field(default_factory=dict)
    #: True while objects of the recipe are only planned.
    planned: bool = False


@dataclass(frozen=True)
class KnownObject:
    """What a previous run knew about an object."""

    external_id: str | None
    object_type: str | None = None
    target: str | None = None
    uncertain: bool = False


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
            "details": Redactor().data(self.details),
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "RunError":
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
    #: Results by address: ``key``, ``recipe.key``, ``group[item]``.
    objects: dict[str, ObjectResult] = field(default_factory=dict)
    errors: list[RunError] = field(default_factory=list)
    warnings: list[RunError] = field(default_factory=list)
    #: Declared outputs. In PLAN mode, outputs that are only known after apply
    #: are missing and listed in ``unresolved_outputs``.
    outputs: Any = field(default_factory=dict, repr=False)
    unresolved_outputs: tuple[str, ...] = ()
    request_id: str | None = None
    recipe_version: str | None = None
    inputs_fingerprint: str | None = None
    #: Objects known from a previous run that this run did not reconcile:
    #: not reached because of an error, skipped, or no longer in the recipe.
    carried: dict[str, KnownObject] = field(default_factory=dict)
    _redactor: Redactor = field(
        default_factory=Redactor, repr=False, compare=False
    )

    @property
    def ok(self) -> bool:
        return self.status is RunStatus.OK and not self.errors

    @property
    def failed(self) -> bool:
        return not self.ok

    @property
    def known_objects(self) -> dict[str, KnownObject]:
        """Everything a later run needs to find the same objects again."""
        known = dict(self.carried)
        for key, result in self.objects.items():
            uncertain = result.action is Action.UNCERTAIN
            if (
                result.kind == "object"
                and result.action is not Action.READ
                and (result.external_id is not None or uncertain)
            ):
                known[key] = KnownObject(
                    external_id=result.external_id,
                    object_type=result.object_type,
                    target=result.target,
                    uncertain=uncertain,
                )
        return known

    @property
    def object_ids(self) -> dict[str, str]:
        """External ids of objects known after this run (for resume/upsert)."""
        return {
            key: known.external_id
            for key, known in self.known_objects.items()
            if known.external_id is not None
        }

    @property
    def uncertain(self) -> list[str]:
        """Addresses of objects that may exist without a known id."""
        return sorted(k for k, known in self.known_objects.items() if known.uncertain)

    @property
    def summary(self) -> dict[str, int]:
        """Number of objects per action."""
        return dict(Counter(r.action.value for r in self.objects.values()))

    def scoped(self, address: str) -> "RunReport":
        """The part of this report that belongs to a nested recipe or group."""
        prefixes = (f"{address}.", f"{address}[")
        return replace(
            self,
            objects={
                key[len(address) :].removeprefix("."): result
                for key, result in self.objects.items()
                if key.startswith(prefixes)
            },
            errors=[
                error
                for error in self.errors
                if (error.node or "").startswith(prefixes)
            ],
            outputs={},
            unresolved_outputs=(),
            carried={},
        )

    def raise_for_error(self) -> None:
        if not self.ok:
            raise ExecutionError(self)

    def render(self) -> str:
        """Human-readable summary with field-level differences."""
        from .render import render_report

        return render_report(self)

    def to_dict(
        self,
        *,
        include_payload: bool = False,
        include_current: bool = False,
    ) -> dict[str, Any]:
        return {
            "version": 2,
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
            "outputs": self._redactor.data(self.outputs),
            "unresolved_outputs": list(self.unresolved_outputs),
            "request_id": self.request_id,
            "recipe_version": self.recipe_version,
            "inputs_fingerprint": self.inputs_fingerprint,
            "carried": {
                key: {
                    "external_id": known.external_id,
                    "object_type": known.object_type,
                    "target": known.target,
                    "uncertain": known.uncertain,
                }
                for key, known in self.carried.items()
            },
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "RunReport":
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
            outputs=data.get("outputs") or {},
            unresolved_outputs=tuple(data.get("unresolved_outputs") or ()),
            request_id=data.get("request_id"),
            recipe_version=data.get("recipe_version"),
            inputs_fingerprint=data.get("inputs_fingerprint"),
            carried={
                key: KnownObject(**value)
                for key, value in (data.get("carried") or {}).items()
            },
        )


__all__ = [
    "ExecutionMode",
    "RunStatus",
    "Stage",
    "Action",
    "ObjectResult",
    "CollectionResult",
    "RecipeResult",
    "KnownObject",
    "RunError",
    "RunReport",
]
