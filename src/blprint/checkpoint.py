"""Optional persistence of run state between processes."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Protocol, runtime_checkable


@runtime_checkable
class CheckpointStore(Protocol):
    """Stores the latest report of a request.

    ``report`` is the JSON-safe, redacted ``RunReport.to_dict()``. The engine
    never saves concurrently for one run, and ``save`` replaces the previous
    checkpoint of the request.
    """

    async def load(self, request_id: str) -> Mapping[str, Any] | None: ...

    async def save(self, request_id: str, report: Mapping[str, Any]) -> None: ...


__all__ = ["CheckpointStore"]
