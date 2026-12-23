"""Ports (Protocols) for external systems."""

from __future__ import annotations

from typing import Any, Mapping, Protocol, runtime_checkable

from .model import TargetRecord


@runtime_checkable
class TargetPort(Protocol):
    """Port to an external target system (REST API, Jira, database, ...)."""

    async def lookup(
        self, object_type: str, match: Mapping[str, Any]
    ) -> TargetRecord | None:
        """Find an existing object by matching fields, or return ``None``."""
        ...

    async def get_current(
        self, object_type: str, external_id: str
    ) -> TargetRecord | None:
        """Read the current state of an object by external id."""
        ...

    async def create(
        self, object_type: str, payload: Mapping[str, Any]
    ) -> TargetRecord:
        """Create a new object and return its record."""
        ...

    async def update(
        self,
        object_type: str,
        external_id: str,
        payload: Mapping[str, Any],
    ) -> TargetRecord:
        """Update an existing object and return its record."""
        ...


__all__ = ["TargetPort"]
