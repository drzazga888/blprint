"""In-memory fake target adapter for unit tests and experiments."""

from __future__ import annotations

import copy
from typing import Any, Mapping

from .model import TargetRecord

class InMemoryTarget:
    """A simple fake implementing :class:`blprint.ports.TargetPort`."""

    def __init__(self) -> None:
        self._records: dict[tuple[str, str], dict[str, Any]] = {}
        self._counter = 0
        self.calls: list[tuple[str, str, Any]] = []

    def seed(
        self,
        object_type: str,
        data: Mapping[str, Any],
        *,
        id: str | None = None,
    ) -> str:
        """Pre-populate an existing record and return its id."""
        if id is None:
            self._counter += 1
            id = f"{object_type}-{self._counter}"
        self._records[(object_type, id)] = copy.deepcopy(dict(data))
        return id

    def records(self, object_type: str | None = None) -> dict[str, dict[str, Any]]:
        """Return a copy of stored records, optionally filtered by type."""
        result: dict[str, dict[str, Any]] = {}
        for (typ, ext_id), data in self._records.items():
            if object_type is None or typ == object_type:
                result[ext_id] = copy.deepcopy(data)
        return result

    def clear(self) -> None:
        """Remove all records and recorded calls."""
        self._records.clear()
        self.calls.clear()
        self._counter = 0

    def call_count(self, operation: str) -> int:
        return sum(1 for call in self.calls if call[0] == operation)

    async def lookup(
        self, object_type: str, match: Mapping[str, Any]
    ) -> TargetRecord | None:
        self.calls.append(("lookup", object_type, copy.deepcopy(dict(match))))
        for (typ, ext_id), data in self._records.items():
            if typ != object_type:
                continue
            if all(data.get(key) == value for key, value in match.items()):
                return TargetRecord(
                    id=ext_id,
                    data=copy.deepcopy(data),
                    raw=copy.deepcopy(data),
                )
        return None

    async def get_current(
        self, object_type: str, external_id: str
    ) -> TargetRecord | None:
        self.calls.append(("get_current", object_type, external_id))
        data = self._records.get((object_type, external_id))
        if data is None:
            return None
        return TargetRecord(
            id=external_id,
            data=copy.deepcopy(data),
            raw=copy.deepcopy(data),
        )

    async def create(
        self, object_type: str, payload: Mapping[str, Any]
    ) -> TargetRecord:
        data = copy.deepcopy(dict(payload))
        self.calls.append(("create", object_type, copy.deepcopy(data)))
        self._counter += 1
        external_id = f"{object_type}-{self._counter}"
        self._records[(object_type, external_id)] = data
        return TargetRecord(
            id=external_id,
            data=copy.deepcopy(data),
            raw=copy.deepcopy(data),
        )

    async def update(
        self,
        object_type: str,
        external_id: str,
        payload: Mapping[str, Any],
    ) -> TargetRecord:
        self.calls.append(
            ("update", object_type, copy.deepcopy(dict(payload)))
        )
        key = (object_type, external_id)
        if key not in self._records:
            raise KeyError(f"Unknown {object_type} record {external_id!r}")
        merged = self._records[key]
        merged.update(copy.deepcopy(dict(payload)))
        return TargetRecord(
            id=external_id,
            data=copy.deepcopy(merged),
            raw=copy.deepcopy(merged),
        )


__all__ = ["InMemoryTarget"]
