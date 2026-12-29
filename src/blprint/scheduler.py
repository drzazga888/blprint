"""Concurrent execution of a dependency graph."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from typing import Any, Literal

from .dag import find_cycle
from .errors import CycleError


class NeedsDependencies(Exception):
    """Raised by a runner to be re-run after additional nodes are done."""

    def __init__(self, deps: set[str]) -> None:
        super().__init__(deps)
        self.deps = deps


async def run_dag(
    deps: Mapping[str, set[str]],
    runner: Callable[[str], Awaitable[Any]],
    *,
    on_failure: Literal["cancel", "drain", "collect"],
    stopped: Callable[[], bool] = lambda: False,
) -> dict[str, BaseException]:
    """Run nodes in dependency order, maximally concurrently.

    After a failure, ``cancel`` cancels running nodes, ``drain`` lets them
    finish without starting new ones, and ``collect`` keeps running every node
    that does not depend on a failed one. Returns the failures by node.
    """
    deps = {node: set(names) for node, names in deps.items()}
    pending = set(deps)
    done: set[str] = set()
    unreachable: set[str] = set()
    failures: dict[str, BaseException] = {}
    running: dict[asyncio.Future[Any], str] = {}

    def halted() -> bool:
        return stopped() or bool(failures and on_failure != "collect")

    try:
        while True:
            if not halted():
                while True:
                    dead = {
                        node
                        for node in pending
                        if deps[node] & (failures.keys() | unreachable)
                    }
                    if not dead:
                        break
                    pending -= dead
                    unreachable |= dead
                for node in sorted(n for n in pending if deps[n] <= done):
                    pending.remove(node)
                    running[asyncio.ensure_future(runner(node))] = node
            if not running:
                break
            finished, _ = await asyncio.wait(
                running, return_when=asyncio.FIRST_COMPLETED
            )
            for task in finished:
                node = running.pop(task)
                error = (
                    asyncio.CancelledError()
                    if task.cancelled()
                    else task.exception()
                )
                if error is None:
                    done.add(node)
                elif isinstance(error, NeedsDependencies):
                    deps[node] |= error.deps
                    pending.add(node)
                else:
                    failures[node] = error
            if failures and on_failure == "cancel":
                break
    finally:
        # Only reached with running tasks if we were cancelled or fail fast.
        for task in running:
            task.cancel()
        if running:
            await asyncio.gather(*running, return_exceptions=True)

    if pending and not halted():
        cycle = find_cycle({node: deps[node] & pending for node in pending})
        node = min(pending)
        failures[node] = CycleError(
            [f"object:{name}" for name in cycle or sorted(pending)]
        )
    return failures


__all__ = ["NeedsDependencies", "run_dag"]
