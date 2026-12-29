"""Asynchronous recipe execution engine."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Callable, Collection, Mapping
from typing import Any
from weakref import WeakKeyDictionary, WeakValueDictionary

from .checkpoint import CheckpointStore
from .codecs import CodecRegistry
from .dag import Graph, build_graph
from .events import RunEvent
from .identity import IdentityStrategy, uuid5_identity
from .model import Recipe, as_recipe
from .ports import TargetPort
from .report import ExecutionMode, RunReport
from .runner import Run, prepare_inputs


class _Limits:
    """Concurrency limits shared by all runs of an engine in one event loop."""

    def __init__(self, total: int | None, per_target: Mapping[str, int]) -> None:
        self._total = asyncio.Semaphore(total) if total else None
        self._targets = {
            name: asyncio.Semaphore(limit) for name, limit in per_target.items()
        }
        self._locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()

    @contextlib.asynccontextmanager
    async def call(self, target: str | None) -> AsyncIterator[None]:
        # Wait for the target first, so that a busy target does not use up the
        # total budget with operations that cannot start anyway.
        async with contextlib.AsyncExitStack() as stack:
            for limit in (self._targets.get(target or ""), self._total):
                if limit is not None:
                    await stack.enter_async_context(limit)
            yield

    @contextlib.asynccontextmanager
    async def exclusive(self, key: str) -> AsyncIterator[None]:
        lock = self._locks.get(key)
        if lock is None:
            lock = self._locks[key] = asyncio.Lock()
        async with lock:
            yield


class Engine:
    """Async recipe execution engine.

    ``target`` is the default adapter; ``targets`` are named adapters selected
    by ``ObjectSpec.target``. ``context`` is an application object available as
    ``ctx.services``. ``on_event`` is a (sync or async) callable, or several.
    ``resume_policy(previous, current)`` replaces the default compatibility
    checks and returns a reason to refuse a previous report, or ``None``.
    """

    def __init__(
        self,
        target: TargetPort | None = None,
        *,
        targets: Mapping[str, TargetPort] | None = None,
        context: Any = None,
        max_concurrency: int | None = None,
        target_limits: Mapping[str, int] | None = None,
        checkpoint_store: CheckpointStore | None = None,
        identity: IdentityStrategy = uuid5_identity,
        codecs: CodecRegistry | None = None,
        on_event: Callable[[RunEvent], Any]
        | list[Callable[[RunEvent], Any]]
        | tuple[Callable[[RunEvent], Any], ...] = (),
        resume_policy: Callable[[RunReport, RunReport], str | None] | None = None,
    ) -> None:
        self.target = target
        self.targets = dict(targets or {})
        self.context = context
        self.max_concurrency = max_concurrency
        self.target_limits = dict(target_limits or {})
        for name, limit in {"": max_concurrency, **self.target_limits}.items():
            if limit is not None and limit < 1:
                raise ValueError("Concurrency limits must be at least 1")
            if name and name not in self.targets:
                raise ValueError(f"target_limits names unknown target {name!r}")
        self.checkpoint_store = checkpoint_store
        self.identity = identity
        self.codecs = codecs or CodecRegistry()
        self.subscribers = (on_event,) if callable(on_event) else tuple(on_event)
        self.resume_policy = resume_policy
        self._loop_limits: WeakKeyDictionary[Any, _Limits] = WeakKeyDictionary()

    def _limits(self) -> _Limits:
        # asyncio primitives belong to one loop; run_sync() uses a new one.
        loop = asyncio.get_running_loop()
        if loop not in self._loop_limits:
            self._loop_limits[loop] = _Limits(
                self.max_concurrency, self.target_limits
            )
        return self._loop_limits[loop]

    def build_graph(self, recipe: Recipe | type) -> Graph:
        """Validate a recipe and return its dependency graph."""
        return build_graph(as_recipe(recipe), self.codecs)

    async def plan(
        self,
        recipe: Recipe | type,
        inputs: Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> RunReport:
        """Shortcut for ``run(..., mode=ExecutionMode.PLAN)``."""
        return await self.run(recipe, inputs, mode=ExecutionMode.PLAN, **kwargs)

    async def run(
        self,
        recipe: Recipe | type,
        inputs: Mapping[str, Any] | None = None,
        *,
        mode: ExecutionMode = ExecutionMode.APPLY,
        target: TargetPort | None = None,
        previous_report: RunReport | Mapping[str, Any] | None = None,
        request_id: str | None = None,
        context: Any = None,
        resume: bool = True,
        allow_recreate: Collection[str] = (),
    ) -> RunReport:
        """Run a recipe and return its report; failures do not raise.

        ``request_id`` identifies the logical request across runs. It is the
        namespace of ``resource.uuid`` and the key of the checkpoint store.
        ``resume=False`` ignores a stored checkpoint. ``allow_recreate`` names
        objects (see ``report.uncertain``) that may be created although an
        earlier create may have succeeded.

        If the call is cancelled while objects are being mutated, no new
        mutation is started, and in-flight ones are completed (and
        checkpointed) before ``CancelledError`` is raised. A second
        cancellation does not wait.
        """
        if isinstance(allow_recreate, str):
            raise ValueError("allow_recreate must be a collection of addresses")
        targets: dict[str, Any] = dict(self.targets)
        default = target if target is not None else self.target
        if default is not None:
            targets[""] = default
        run = Run(
            self,
            as_recipe(recipe),
            ExecutionMode(mode),
            targets,
            previous_report,
            None if request_id is None else str(request_id),
            context if context is not None else self.context,
            resume,
            allow_recreate,
        )
        task = asyncio.ensure_future(run.execute(inputs))
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            try:
                if run.applying and not task.done():
                    run.abort = True
                    await asyncio.shield(task)
            finally:
                if not task.done():
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
            raise

    def run_sync(
        self,
        recipe: Recipe | type,
        inputs: Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> RunReport:
        """Blocking variant of :meth:`run` for use outside an event loop."""
        return asyncio.run(self.run(recipe, inputs, **kwargs))


async def run_recipe(
    recipe: Recipe | type,
    inputs: Mapping[str, Any] | None = None,
    *,
    target: TargetPort | None = None,
    **kwargs: Any,
) -> RunReport:
    """Convenience wrapper around ``Engine.run``."""
    return await Engine(target).run(recipe, inputs, **kwargs)


__all__ = ["Engine", "run_recipe", "prepare_inputs"]
