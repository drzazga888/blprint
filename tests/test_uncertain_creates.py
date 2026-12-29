"""Creates with an unknown outcome, lagging reads, and concurrent runs."""

from __future__ import annotations

import asyncio

import pytest

from blprint import (
    Action,
    Engine,
    ExponentialBackoff,
    InMemoryCheckpointStore,
    InMemoryTarget,
    ObjectSpec,
    PatchSpec,
    RateLimitTarget,
    Recipe,
    RecipeSpec,
    Ref,
    RetryTarget,
    TargetTimeoutError,
    TargetTransientError,
    TargetValidationError,
    ThreadedTarget,
    poll_until,
)


@pytest.fixture(autouse=True)
def fast_polling(monkeypatch) -> None:
    monkeypatch.setitem(
        poll_until.__kwdefaults__, "backoff", ExponentialBackoff(base=0.001, maximum=0.001)
    )


def recipe(**options) -> Recipe:
    spec = ObjectSpec(
        key="item",
        object_type="item",
        fields={"correlation": Ref("resource.uuid")},
        lookup_fields=("correlation",),
        **options,
    )
    return Recipe(name="example", objects=(spec,))


def lagging(reads: int = 5) -> InMemoryTarget:
    target = InMemoryTarget(visible_after=reads)
    target.fail_next("create", "item", TargetTimeoutError("lost"), after_commit=True)
    return target


# --- Uncertain creates ----------------------------------------------------


async def test_uncertain_create_stays_pending_until_it_is_visible() -> None:
    target = lagging(5)
    engine = Engine(target, checkpoint_store=InMemoryCheckpointStore())
    first = await engine.run(recipe(), request_id="r")
    assert first.objects["item"].action is Action.UNCERTAIN
    assert first.uncertain == ["item"]
    for _ in range(10):
        report = await engine.run(recipe(), request_id="r")
        assert target.count("item") == 1
        if report.ok:
            break
        assert report.errors[0].code == "create_uncertain"
        assert "allow_recreate=['item']" in report.errors[0].message
        assert report.uncertain == ["item"]
    assert report.objects["item"].action is Action.UNCHANGED
    assert report.uncertain == []


async def test_plan_reports_an_uncertain_create() -> None:
    target = lagging()
    first = await Engine(target).run(recipe(), request_id="r")
    plan = await Engine(target).plan(recipe(), request_id="r", previous_report=first)
    assert plan.errors[0].code == "create_uncertain"


async def test_rediscovery_timeout_waits_after_a_lost_response() -> None:
    target = lagging(5)
    report = await Engine(target).run(recipe(rediscovery_timeout=5), request_id="r")
    report.raise_for_error()
    assert report.objects["item"].action is Action.CREATED
    assert target.count("item") == 1


async def test_rediscovery_timeout_survives_failing_lookups() -> None:
    target = lagging(1)

    class Flaky(InMemoryTarget):
        failed = False

        async def lookup(self, object_type, match):
            if target.count("item") and not self.failed:
                self.failed = True
                raise TargetTransientError("busy")
            return await target.lookup(object_type, match)

        async def create(self, object_type, payload):
            return await target.create(object_type, payload)

    report = await Engine(Flaky()).run(recipe(rediscovery_timeout=5), request_id="r")
    report.raise_for_error()


async def test_rediscovery_timeout_is_bounded() -> None:
    target = InMemoryTarget()
    target.fail_next("create", "item", TargetTimeoutError("lost"))
    spec = recipe(rediscovery_timeout=0.02)
    first = await Engine(target).run(spec, request_id="r")
    assert first.uncertain == ["item"]
    second = await Engine(target).run(spec, request_id="r", previous_report=first)
    assert second.errors[0].code == "create_uncertain"
    assert target.count("item") == 0


async def test_rediscovery_timeout_waits_for_recorded_ids() -> None:
    target = InMemoryTarget(visible_after=5)
    spec = recipe(rediscovery_timeout=5)
    first = await Engine(target).run(spec, request_id="r")
    second = await Engine(target).run(spec, request_id="r", previous_report=first)
    assert second.objects["item"].action is Action.UNCHANGED
    assert target.count("item") == 1


async def test_recreate_needs_permission() -> None:
    target = InMemoryTarget()
    target.fail_next("create", "item", TargetTimeoutError("lost"))  # not committed
    engine = Engine(target, checkpoint_store=InMemoryCheckpointStore())
    first = await engine.run(recipe(), request_id="r")
    assert (await engine.run(recipe(), request_id="r")).failed
    report = await engine.run(
        recipe(), request_id="r", allow_recreate=first.uncertain
    )
    report.raise_for_error()
    assert report.objects["item"].action is Action.CREATED
    assert report.warnings == []

    again = await engine.run(recipe(), request_id="r", allow_recreate=["item"])
    assert [w.code for w in again.warnings] == ["not_uncertain"]
    with pytest.raises(ValueError, match="collection"):
        await engine.run(recipe(), request_id="r", allow_recreate="item")


async def test_recreate_addresses_nested_and_renamed_objects() -> None:
    target = InMemoryTarget()
    target.fail_next("create", "item", TargetTimeoutError("lost"))

    def parent(key: str, **options) -> Recipe:
        return Recipe(name="p", objects=(RecipeSpec(key=key, recipe=recipe(), **options),))

    first = await Engine(target).run(parent("old"), request_id="r")
    assert first.uncertain == ["old.item"]
    renamed = parent("new", aliases=("old",))
    options = {"request_id": "r", "previous_report": first}
    refused = await Engine(target).run(renamed, **options)
    assert "allow_recreate=['old.item']" in refused.errors[0].message
    report = await Engine(target).run(
        renamed, **options, allow_recreate=["old.item"]
    )
    report.raise_for_error()
    assert report.uncertain == []


async def test_create_policy_repeats_without_asking() -> None:
    target = InMemoryTarget()
    target.fail_next("create", "item", TargetTimeoutError("lost"))
    spec = recipe(on_uncertain_create="create")
    first = await Engine(target).run(spec, request_id="r")
    second = await Engine(target).run(spec, request_id="r", previous_report=first)
    assert second.objects["item"].action is Action.CREATED
    with pytest.raises(ValueError, match="on_uncertain_create"):
        recipe(on_uncertain_create="maybe")


class Idempotent(InMemoryTarget):
    idempotent_create = True

    async def create(self, object_type, payload):
        for external_id, data in self.records(object_type).items():
            if data["correlation"] == payload["correlation"]:
                self.calls.append(("create", object_type, dict(payload)))
                return self._record((object_type, external_id))
        return await super().create(object_type, payload)


async def test_idempotent_adapter_may_repeat_creates() -> None:
    target = Idempotent(visible_after=50)
    target.fail_next("create", "item", TargetTimeoutError("lost"), after_commit=True)
    first = await Engine(target).run(recipe(), request_id="r")
    assert first.uncertain == ["item"]
    second = await Engine(target).run(recipe(), request_id="r", previous_report=first)
    second.raise_for_error()
    assert target.count("item") == 1


async def test_wrappers_pass_on_idempotency() -> None:
    target = Idempotent(visible_after=50)
    target.fail_next("create", "item", TargetTimeoutError("lost"), after_commit=True)
    wrapped = RetryTarget(
        RateLimitTarget(target, rate=1000), backoff=ExponentialBackoff(base=0.001)
    )
    (await Engine(wrapped).run(recipe(), request_id="r")).raise_for_error()
    assert target.count("item") == 1

    assert ThreadedTarget(target).idempotent_create
    assert ThreadedTarget(factory=Idempotent).idempotent_create
    assert not RetryTarget(InMemoryTarget()).idempotent_create


async def test_attempt_is_recorded_before_the_create() -> None:
    """A crash between the create and the next checkpoint must be noticed."""
    store = InMemoryCheckpointStore()
    seen = []

    class Watching(InMemoryTarget):
        async def create(self, object_type, payload):
            seen.append(store.reports["r"]["objects"]["item"]["action"])
            return await super().create(object_type, payload)

    target = Watching()
    engine = Engine(target, checkpoint_store=store)
    target.fail_next("create", "item", TargetValidationError("no"))
    failed = await engine.run(recipe(), request_id="r")
    assert failed.uncertain == []  # a definite failure
    (await engine.run(recipe(), request_id="r")).raise_for_error()
    assert seen == ["uncertain", "uncertain"]


# --- Concurrency keys -----------------------------------------------------


async def test_concurrent_runs_with_a_key_create_once() -> None:
    target = InMemoryTarget(latency=0.002)
    engine = Engine(target)
    spec = recipe(concurrency_key="shared")
    runs = await asyncio.gather(
        *(engine.run(spec, request_id="r") for _ in range(3))
    )
    assert sorted(r.objects["item"].action.value for r in runs) == [
        "created", "unchanged", "unchanged",
    ]
    assert target.count("item") == 1


async def test_updates_with_a_key_see_earlier_writes() -> None:
    def tagged(tag: str, patch: bool) -> Recipe:
        options = {"merge_fields": ("tags",), "concurrency_key": "board"}
        board = ObjectSpec(
            key="board",
            object_type="board",
            fields={"name": "b"} if patch else {"name": "b", "tags": [tag]},
            lookup_fields=("name",),
            **({} if patch else options),
        )
        extra = PatchSpec(key="tag", target="board", fields={"tags": [tag]}, **options)
        return Recipe(name="r", objects=(board, extra) if patch else (board,))

    for patch in (False, True):
        target = InMemoryTarget(latency=0.002)
        target.seed("board", {"name": "b", "tags": []})
        engine = Engine(target)
        runs = await asyncio.gather(
            *(engine.run(tagged(tag, patch)) for tag in ("x", "y"))
        )
        for run in runs:
            run.raise_for_error()
        (board,) = target.records("board").values()
        assert sorted(board["tags"]) == ["x", "y"]


async def test_objects_without_a_key_are_not_read_twice() -> None:
    target = InMemoryTarget()
    await Engine(target).run(recipe(), request_id="r")
    assert target.call_count("lookup") == 1
