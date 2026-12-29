"""Ports (Protocols) for external systems."""

from __future__ import annotations

from typing import Any, Mapping, Protocol, Sequence, runtime_checkable

from .model import TargetRecord


@runtime_checkable
class TargetPort(Protocol):
    """Port to an external target system (REST API, Jira, database, ...).

    Raise :class:`blprint.TargetError` subclasses to tell the engine what a
    failure means. The important distinction for ``create`` is between "was not
    applied" (``TargetTransientError``, ``TargetRateLimitError``, ...) and "may
    have been applied" (``TargetTimeoutError``, ``TargetUnknownOutcomeError``).

    An adapter may set ``idempotent_create = True`` if repeating a create with
    the same payload returns the existing object instead of a duplicate, for
    example because it sends a correlation id as idempotency key. Uncertain
    creates are then repeated.
    """

    async def lookup(
        self, object_type: str, match: Mapping[str, Any]
    ) -> TargetRecord | Sequence[TargetRecord] | None:
        """Find an existing object by matching fields, or return ``None``.

        Return a sequence if the system can find several matches, so that the
        engine can detect ambiguous lookups.
        """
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
