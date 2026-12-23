"""Exception hierarchy for blprint."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # pragma: no cover
    from .report import RunReport


class BlprintError(Exception):
    """Base class for all library errors."""


class InputError(BlprintError):
    """Raised when recipe inputs are invalid."""


class ValidationError(BlprintError):
    """Raised by validation functions to report a failed validation."""


class RecipeError(BlprintError):
    """Raised when a recipe definition is invalid."""


class DependencyError(RecipeError):
    """Raised when a recipe references an unknown dependency."""


class CycleError(RecipeError):
    """Raised when a recipe dependency graph contains a cycle."""

    def __init__(self, cycle: list[str]) -> None:
        self.cycle = cycle
        super().__init__("Dependency cycle detected: " + " -> ".join(cycle))


class TargetError(BlprintError):
    """Raised when a target adapter operation fails."""

    def __init__(
        self,
        message: str,
        *,
        operation: str | None = None,
        object_type: str | None = None,
        external_id: str | None = None,
        cause: BaseException | None = None,
    ) -> None:
        super().__init__(message)
        self.operation = operation
        self.object_type = object_type
        self.external_id = external_id
        self.cause = cause


class HookError(BlprintError):
    """Raised when a recipe hook fails."""

    def __init__(self, hook: str, cause: BaseException | None = None) -> None:
        message = f"Hook '{hook}' failed"
        if cause is not None:
            message += f": {cause}"
        super().__init__(message)
        self.hook = hook
        self.cause = cause


class ResolutionError(BlprintError):
    """Raised when a Ref or template cannot be resolved."""


class UnresolvedObjectError(ResolutionError):
    """Raised when an object reference has no external id yet."""

    def __init__(self, object_key: str) -> None:
        self.object_key = object_key
        super().__init__(
            f"Cannot resolve objects.{object_key}.id: "
            f"object {object_key!r} has no external id yet"
        )


class ExecutionError(BlprintError):
    """Raised by RunReport.raise_for_error() for a failed run."""

    def __init__(self, report: "RunReport") -> None:
        self.report = report
        details = "; ".join(
            f"{err.code}: {err.message}" for err in report.errors
        ) or "unknown error"
        super().__init__(f"Recipe '{report.recipe}' failed: {details}")


__all__ = [
    "BlprintError",
    "InputError",
    "ValidationError",
    "RecipeError",
    "DependencyError",
    "CycleError",
    "TargetError",
    "HookError",
    "ResolutionError",
    "UnresolvedObjectError",
    "ExecutionError",
]
