"""In-memory target with failure injection, and test helpers."""

from __future__ import annotations

import asyncio
import copy
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from .errors import TargetNotFoundError
from .model import TargetRecord
from .report import Action, RunReport


@dataclass
class _Failure:
    operation: str
    object_type: str | None
    error: BaseException
    after_commit: bool
    times: int


class InMemoryTarget:
    """A fake implementing :class:`blprint.ports.TargetPort`.

    * ``generate`` maps an object type to ``fn(external_id, data)`` returning
      server-generated attributes that are added on create.
    * ``latency`` delays every operation by that many seconds.
    * ``visible_after`` simulates eventual consistency: a new object is missing
      from that many reads (``lookup``/``get_current``) of its type.
    """

    def __init__(
        self,
        *,
        generate: Mapping[
            str, Callable[[str, Mapping[str, Any]], Mapping[str, Any]]
        ]
        | None = None,
        latency: float = 0.0,
        visible_after: int = 0,
    ) -> None:
        self.generate = dict(generate or {})
        self.latency = latency
        self.visible_after = visible_after
        self._records: dict[tuple[str, str], dict[str, Any]] = {}
        self._hidden: dict[tuple[str, str], int] = {}
        self._failures: list[_Failure] = []
        self._counter = 0
        self.calls: list[tuple[str, str, Any]] = []
        self._active = 0
        #: Highest number of operations that ran at the same time.
        self.max_active = 0

    # --- Test API --------------------------------------------------------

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

    def modify(self, object_type: str, id: str, **values: Any) -> None:
        """Change a record like another client would."""
        self._records[(object_type, id)].update(copy.deepcopy(values))

    def fail_next(
        self,
        operation: str,
        object_type: str | None = None,
        error: BaseException | None = None,
        *,
        times: int = 1,
        after_commit: bool = False,
    ) -> None:
        """Make the next matching operation(s) raise ``error``.

        With ``after_commit``, the operation is executed first and only its
        response is lost.
        """
        if operation not in ("lookup", "get_current", "create", "update"):
            raise ValueError(f"Unknown operation {operation!r}")
        self._failures.append(
            _Failure(
                operation,
                object_type,
                error or ConnectionError("injected failure"),
                after_commit,
                times,
            )
        )

    def records(self, object_type: str | None = None) -> dict[str, dict[str, Any]]:
        """Return a copy of stored records, optionally filtered by type."""
        return {
            ext_id: copy.deepcopy(data)
            for (typ, ext_id), data in self._records.items()
            if object_type is None or typ == object_type
        }

    def count(self, object_type: str | None = None) -> int:
        """Number of stored records."""
        return len(self.records(object_type))

    def clear(self) -> None:
        """Remove all records, recorded calls, and pending failures."""
        self._records.clear()
        self._hidden.clear()
        self._failures.clear()
        self.calls.clear()
        self._counter = 0

    def call_count(self, operation: str, object_type: str | None = None) -> int:
        return sum(
            1
            for name, typ, _ in self.calls
            if name == operation and object_type in (None, typ)
        )

    @property
    def mutation_count(self) -> int:
        """Number of create and update calls."""
        return self.call_count("create") + self.call_count("update")

    # --- TargetPort ------------------------------------------------------

    async def _operate(
        self,
        operation: str,
        object_type: str,
        detail: Any,
        execute: Callable[[], Any],
    ) -> Any:
        self.calls.append((operation, object_type, copy.deepcopy(detail)))
        failure = next(
            (
                item
                for item in self._failures
                if item.operation == operation
                and item.object_type in (None, object_type)
            ),
            None,
        )
        if failure is not None:
            failure.times -= 1
            if failure.times <= 0:
                self._failures.remove(failure)
        self._active += 1
        self.max_active = max(self.max_active, self._active)
        try:
            await asyncio.sleep(self.latency)
            if failure is not None and not failure.after_commit:
                raise failure.error
            result = execute()
            if failure is not None:
                raise failure.error
            return result
        finally:
            self._active -= 1

    def _record(self, key: tuple[str, str]) -> TargetRecord:
        data = self._records[key]
        return TargetRecord(
            id=key[1], data=copy.deepcopy(data), raw=copy.deepcopy(data)
        )

    def _visible(self, key: tuple[str, str]) -> bool:
        remaining = self._hidden.get(key, 0)
        if remaining:
            self._hidden[key] = remaining - 1
        return key in self._records and not remaining

    async def lookup(
        self, object_type: str, match: Mapping[str, Any]
    ) -> TargetRecord | list[TargetRecord] | None:
        def execute() -> Any:
            found = [
                self._record(key)
                for key, data in list(self._records.items())
                if key[0] == object_type
                and self._visible(key)
                and all(
                    name in data and data[name] == value
                    for name, value in match.items()
                )
            ]
            return found if len(found) > 1 else found[0] if found else None

        return await self._operate("lookup", object_type, dict(match), execute)

    async def get_current(
        self, object_type: str, external_id: str
    ) -> TargetRecord | None:
        key = (object_type, external_id)
        return await self._operate(
            "get_current",
            object_type,
            external_id,
            lambda: self._record(key) if self._visible(key) else None,
        )

    async def create(
        self, object_type: str, payload: Mapping[str, Any]
    ) -> TargetRecord:
        def execute() -> TargetRecord:
            self._counter += 1
            external_id = f"{object_type}-{self._counter}"
            key = (object_type, external_id)
            data = copy.deepcopy(dict(payload))
            if object_type in self.generate:
                data.update(self.generate[object_type](external_id, data))
            self._records[key] = data
            self._hidden[key] = self.visible_after
            return self._record(key)

        return await self._operate("create", object_type, dict(payload), execute)

    async def update(
        self,
        object_type: str,
        external_id: str,
        payload: Mapping[str, Any],
    ) -> TargetRecord:
        def execute() -> TargetRecord:
            key = (object_type, external_id)
            if key not in self._records:
                raise TargetNotFoundError(
                    f"Unknown {object_type} record {external_id!r}"
                )
            self._records[key].update(copy.deepcopy(dict(payload)))
            return self._record(key)

        return await self._operate("update", object_type, dict(payload), execute)


class InMemoryCheckpointStore:
    """Checkpoint store for tests; ``reports`` holds the latest dict per id."""

    def __init__(self) -> None:
        self.reports: dict[str, dict[str, Any]] = {}
        self.save_count = 0

    async def load(self, request_id: str) -> dict[str, Any] | None:
        return copy.deepcopy(self.reports.get(request_id))

    async def save(self, request_id: str, report: Mapping[str, Any]) -> None:
        self.save_count += 1
        self.reports[request_id] = copy.deepcopy(dict(report))


async def assert_idempotent(
    engine: Any, recipe: Any, inputs: Any = None, **kwargs: Any
) -> RunReport:
    """Run a recipe twice; the second run must not create or update anything.

    Returns the report of the second run.
    """
    (await engine.run(recipe, inputs, **kwargs)).raise_for_error()
    report: RunReport = await engine.run(recipe, inputs, **kwargs)
    report.raise_for_error()
    changed = [
        f"{key} ({result.action.value}: {', '.join(result.changes)})"
        for key, result in report.objects.items()
        if result.action in (Action.CREATED, Action.UPDATED)
    ]
    if changed:
        raise AssertionError(
            f"Recipe {report.recipe!r} is not idempotent; the second run "
            "changed " + "; ".join(changed)
        )
    return report


__all__ = ["InMemoryTarget", "InMemoryCheckpointStore", "assert_idempotent"]
