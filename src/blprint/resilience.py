"""Optional target wrappers: retries, rate limits, and blocking clients."""

from __future__ import annotations

import asyncio
import random
import threading
import time
from collections.abc import Awaitable, Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any

from .errors import (
    TargetRateLimitError,
    TargetTimeoutError,
    TargetTransientError,
    TargetUnknownOutcomeError,
)


@dataclass(frozen=True)
class ExponentialBackoff:
    """Delay before retry ``attempt`` (1-based), with full jitter."""

    base: float = 0.5
    factor: float = 2.0
    maximum: float = 30.0
    jitter: bool = True

    def delay(self, attempt: int) -> float:
        delay = min(self.maximum, self.base * self.factor ** (attempt - 1))
        return random.uniform(0, delay) if self.jitter else delay


class PollTimeoutError(TimeoutError):
    """The condition was not met in time (not a timeout of ``read`` itself)."""


async def poll_until(
    read: Callable[[], Awaitable[Any]],
    until: Callable[[Any], bool] = lambda value: value is not None,
    *,
    timeout: float,
    backoff: ExponentialBackoff = ExponentialBackoff(
        base=0.1, maximum=2.0, jitter=False
    ),
) -> Any:
    """Call ``read`` until its result satisfies ``until``.

    Reads at least once; raises ``TimeoutError`` when time is up.
    """
    deadline = time.monotonic() + timeout
    attempt = 0
    while True:
        value = await read()
        if until(value):
            return value
        attempt += 1
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise PollTimeoutError(f"Condition not met within {timeout} seconds")
        await asyncio.sleep(min(remaining, backoff.delay(attempt)))


class TargetWrapper:
    """Base class for middleware around a ``TargetPort``."""

    def __init__(self, target: Any) -> None:
        self.target = target

    @property
    def idempotent_create(self) -> bool:
        """Whether the wrapped adapter guarantees idempotent creates."""
        return bool(getattr(self.target, "idempotent_create", False))

    async def call(self, operation: str, *args: Any) -> Any:
        """Forward one operation; override to add behavior."""
        return await getattr(self.target, operation)(*args)

    async def lookup(self, object_type: str, match: Mapping[str, Any]) -> Any:
        return await self.call("lookup", object_type, match)

    async def get_current(self, object_type: str, external_id: str) -> Any:
        return await self.call("get_current", object_type, external_id)

    async def create(self, object_type: str, payload: Mapping[str, Any]) -> Any:
        return await self.call("create", object_type, payload)

    async def update(
        self, object_type: str, external_id: str, payload: Mapping[str, Any]
    ) -> Any:
        return await self.call("update", object_type, external_id, payload)


class RetryTarget(TargetWrapper):
    """Retries failed operations and optionally limits their duration.

    Reads and updates are idempotent and are also retried if their outcome is
    unknown. ``create`` is not, because a second attempt could create a
    duplicate; the engine looks the object up instead. The exception are
    adapters that declare ``idempotent_create``.
    """

    def __init__(
        self,
        target: Any,
        *,
        max_attempts: int = 3,
        backoff: ExponentialBackoff = ExponentialBackoff(),
        retry_on: tuple[type[Exception], ...] = (
            TargetTransientError,
            TargetRateLimitError,
        ),
        timeout: float | None = None,
    ) -> None:
        super().__init__(target)
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        self.max_attempts = max_attempts
        self.backoff = backoff
        self.retry_on = retry_on
        self.timeout = timeout

    async def call(self, operation: str, *args: Any) -> Any:
        attempt = 1
        while True:
            try:
                return await self._attempt(operation, *args)
            except Exception as exc:
                uncertain = isinstance(exc, TargetUnknownOutcomeError)
                retryable = (
                    operation != "create" or self.idempotent_create
                    if uncertain
                    else isinstance(exc, self.retry_on)
                )
                if not retryable or attempt >= self.max_attempts:
                    raise
                delay = self.backoff.delay(attempt)
                delay = max(delay, getattr(exc, "retry_after", None) or 0)
            attempt += 1
            await asyncio.sleep(delay)

    async def _attempt(self, operation: str, *args: Any) -> Any:
        call = super().call(operation, *args)
        if self.timeout is None:
            return await call
        try:
            return await asyncio.wait_for(call, self.timeout)
        except (TimeoutError, asyncio.TimeoutError) as exc:
            raise TargetTimeoutError(
                f"No response to {operation} within {self.timeout} seconds",
                operation=operation,
            ) from exc


class RateLimitTarget(TargetWrapper):
    """Starts at most ``rate`` operations per ``per`` seconds, evenly spaced."""

    def __init__(self, target: Any, *, rate: float, per: float = 1.0) -> None:
        super().__init__(target)
        if rate <= 0 or per <= 0:
            raise ValueError("rate and per must be positive")
        self._interval = per / rate
        self._next = 0.0

    async def call(self, operation: str, *args: Any) -> Any:
        now = time.monotonic()
        start = max(now, self._next)
        self._next = start + self._interval
        if start > now:
            await asyncio.sleep(start - now)
        return await super().call(operation, *args)


class ThreadedTarget(TargetWrapper):
    """Runs a blocking (synchronous) adapter in worker threads.

    Pass ``factory`` instead of ``target`` to create one adapter per thread,
    for clients that are not thread-safe. Adapters made by the factory are
    closed by :meth:`aclose` if they have a ``close()`` method.
    """

    def __init__(
        self,
        target: Any = None,
        *,
        factory: Callable[[], Any] | None = None,
        max_workers: int = 5,
    ) -> None:
        if (target is None) == (factory is None):
            raise ValueError("Pass either target or factory")
        super().__init__(target)
        self._factory = factory
        self._local = threading.local()
        self._created: list[Any] = []
        self._executor = ThreadPoolExecutor(
            max_workers=max_workers, thread_name_prefix="blprint-target"
        )

    @property
    def idempotent_create(self) -> bool:
        source = self.target if self._factory is None else self._factory
        return bool(getattr(source, "idempotent_create", False))

    def _adapter(self) -> Any:
        if self._factory is None:
            return self.target
        if not hasattr(self._local, "adapter"):
            self._local.adapter = self._factory()
            self._created.append(self._local.adapter)
        return self._local.adapter

    async def call(self, operation: str, *args: Any) -> Any:
        return await asyncio.get_running_loop().run_in_executor(
            self._executor, lambda: getattr(self._adapter(), operation)(*args)
        )

    async def aclose(self) -> None:
        """Wait for running operations and close adapters from the factory."""
        await asyncio.to_thread(self._executor.shutdown)
        for adapter in self._created:
            close = getattr(adapter, "close", None)
            if close is not None:
                await asyncio.to_thread(close)
        self._created.clear()

    async def __aenter__(self) -> "ThreadedTarget":
        return self

    async def __aexit__(self, *exc_info: Any) -> None:
        await self.aclose()


__all__ = [
    "ExponentialBackoff",
    "RateLimitTarget",
    "RetryTarget",
    "TargetWrapper",
    "ThreadedTarget",
    "poll_until",
]
