"""Exception hierarchy for blprint."""

from __future__ import annotations

from typing import TYPE_CHECKING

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


class LifecycleError(BlprintError):
    """Raised when the target state violates an object's lifecycle policy."""


class UncertainCreateError(LifecycleError):
    """Raised instead of creating an object that may already exist."""


class ResumeError(BlprintError):
    """Raised when a previous report must not be reused for this run."""


class CheckpointError(BlprintError):
    """Raised when a checkpoint store fails to load or save."""


class TargetError(BlprintError):
    """Raised when a target adapter operation fails."""

    def __init__(
        self,
        message: str = "Target operation failed",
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


class TargetNotFoundError(TargetError):
    """The addressed object does not exist."""


class TargetAlreadyExistsError(TargetError):
    """The object cannot be created because it already exists."""


class TargetValidationError(TargetError):
    """The target rejected the payload."""


class TargetConflictError(TargetError):
    """The object was modified concurrently."""


class TargetAmbiguousMatchError(TargetError):
    """More than one object matches a lookup."""


class TargetTransientError(TargetError):
    """Temporary failure; the operation was definitely **not** applied."""


class TargetRateLimitError(TargetError):
    """The request was rejected by a rate limit and was not applied."""

    def __init__(
        self,
        message: str = "Rate limit exceeded",
        *,
        retry_after: float | None = None,
        operation: str | None = None,
        object_type: str | None = None,
        external_id: str | None = None,
        cause: BaseException | None = None,
    ) -> None:
        super().__init__(
            message,
            operation=operation,
            object_type=object_type,
            external_id=external_id,
            cause=cause,
        )
        self.retry_after = retry_after


class TargetUnknownOutcomeError(TargetError):
    """The operation may or may not have been applied."""


class TargetTimeoutError(TargetUnknownOutcomeError):
    """No response in time; a mutation may still have been applied."""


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


class MissingAttributeError(ResolutionError):
    """Raised when a referenced attribute, key, or index does not exist."""


class SkippedDependencyError(ResolutionError):
    """Raised when a referenced object was skipped and has no value."""

    def __init__(self, object_key: str) -> None:
        self.object_key = object_key
        super().__init__(f"Object {object_key!r} was skipped and has no value")


class UnresolvedObjectError(ResolutionError):
    """Raised when a value is only known after another object is applied."""

    def __init__(self, object_key: str, path: str | None = None) -> None:
        self.object_key = object_key
        self.path = path or f"objects.{object_key}.id"
        super().__init__(
            f"Cannot resolve {self.path}: "
            f"it is only known after {object_key!r} has been applied"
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
    "LifecycleError",
    "UncertainCreateError",
    "ResumeError",
    "CheckpointError",
    "TargetError",
    "TargetNotFoundError",
    "TargetAlreadyExistsError",
    "TargetValidationError",
    "TargetConflictError",
    "TargetAmbiguousMatchError",
    "TargetTransientError",
    "TargetRateLimitError",
    "TargetUnknownOutcomeError",
    "TargetTimeoutError",
    "HookError",
    "ResolutionError",
    "MissingAttributeError",
    "SkippedDependencyError",
    "UnresolvedObjectError",
    "ExecutionError",
]
