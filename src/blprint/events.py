"""Structured execution events."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import Enum

from .report import Action, RunError


class EventType(str, Enum):
    RUN_STARTED = "run_started"
    INPUTS_VALIDATED = "inputs_validated"
    COMPUTED = "computed"
    OBJECT_PLANNED = "object_planned"
    OBJECT_CREATING = "object_creating"
    OBJECT_UPDATING = "object_updating"
    OBJECT_COMPLETED = "object_completed"
    OBJECT_FAILED = "object_failed"
    RUN_COMPLETED = "run_completed"


@dataclass(frozen=True)
class RunEvent:
    """Something that happened during a run.

    Events never carry payloads, so they are safe to log.
    """

    type: EventType
    recipe: str
    request_id: str | None = None
    #: Address of the object, computed value, or nested recipe.
    address: str | None = None
    object_type: str | None = None
    action: Action | None = None
    external_id: str | None = None
    error: RunError | None = None
    timestamp: float = field(default_factory=time.time)


__all__ = ["EventType", "RunEvent"]
