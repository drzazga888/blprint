"""Lifecycles, comparison, discovery, codecs, checkpoints, and resilience."""

from __future__ import annotations

import asyncio
import json
import threading
import time
from dataclasses import dataclass, field

import pydantic
import pytest

from blprint import (
    UNSET,
    Action,
    CodecRegistry,
    Computed,
    Engine,
    EventType,
    ExecutionMode,
    ExponentialBackoff,
    Hooks,
    InMemoryCheckpointStore,
    InMemoryTarget,
    Lifecycle,
    Lookup,
    MultipleMatches,
    ObjectGroup,
    ObjectSpec,
    PatchSpec,
    RateLimitTarget,
    Recipe,
    RecipeSpec,
    Ref,
    RetryTarget,
    RunReport,
    TargetConflictError,
    TargetRateLimitError,
    TargetRecord,
    TargetTimeoutError,
    TargetTransientError,
    TargetUnknownOutcomeError,
    ThreadedTarget,
    Validation,
    assert_idempotent,
    server_field,
)


@pytest.fixture
def target() -> InMemoryTarget:
    return InMemoryTarget()


def item(key="item", object_type="item", **kwargs) -> ObjectSpec:
    options = {"fields": {"name": "x"}, "lookup_fields": ("name",), **kwargs}
    return ObjectSpec(key=key, object_type=object_type, **options)


def recipe(*objects, **kwargs) -> Recipe:
    return Recipe(name="r", objects=objects, **kwargs)


async def run(target, *objects, inputs=None, **kwargs) -> RunReport:
    return await Engine(target).run(recipe(*objects), inputs, **kwargs)


# --- Lifecycle ------------------------------------------------------------


@pytest.mark.parametrize(
    ("lifecycle", "missing", "existing"),
    [
        (Lifecycle.UPSERT, Action.CREATED, Action.UPDATED),
        (Lifecycle.CREATE_ONLY, Action.CREATED, None),
        (Lifecycle.UPDATE_ONLY, None, Action.UPDATED),
        (Lifecycle.ENSURE_EXISTS, Action.CREATED, Action.UNCHANGED),
        (Lifecycle.READ_ONLY, None, Action.READ),
    ],
)
async def test_lifecycle(target, lifecycle, missing, existing) -> None:
    spec = item(fields={"name": "x", "v": 2}, lifecycle=lifecycle)
    for expected, seeded in ((missing, False), (existing, True)):
        target.clear()
        if seeded:
            target.seed("item", {"name": "x", "v": 1})
        report = await run(target, spec)
        if expected is None:
            assert report.errors[0].code == "lifecycle_violation"
            assert target.mutation_count == 0
        else:
            assert report.objects["item"].action is expected


async def test_optional_read(target) -> None:
    spec = item(lifecycle=Lifecycle.READ_ONLY, missing_ok=True)
    user = item("user", "user", fields={"n": Ref("objects.item.id", default=None)}, lookup_fields=("n",))
    report = await run(target, spec, user)
    assert report.objects["item"].reason == "not found"
    assert report.objects["user"].action is Action.CREATED


async def test_create_only_accepts_its_own_object_on_resume(target) -> None:
    spec = item(lifecycle=Lifecycle.CREATE_ONLY)
    first = await run(target, spec)
    second = await run(target, spec, previous_report=first)
    assert second.objects["item"].action is Action.UNCHANGED


# --- Comparison -----------------------------------------------------------


async def test_field_policies(target) -> None:
    current = {
        "name": "x",
        "status": "closed",
        "labels": ["b", "a"],
        "meta": {"theirs": 1, "ours": 1},
        "watchers": ["bob"],
        "due": "2026-01-01T00:00:00Z",
        "unmanaged": "keep",
    }
    id = target.seed("item", current)
    options = {
        "create_only_fields": ("status",),
        "unordered_fields": ("labels",),
        "merge_fields": ("meta", "watchers"),
        "comparators": {"due": lambda now, want: now.startswith(str(want))},
    }
    same = {
        "name": "x",
        "status": "open",
        "labels": ["a", "b"],
        "meta": {"ours": 1},
        "watchers": ["bob"],
        "due": "2026-01-01",
        "omitted": UNSET,
    }
    report = await run(target, item(fields=same, **options))
    assert report.objects["item"].action is Action.UNCHANGED

    changed = {**same, "meta": {"ours": 2}, "watchers": ["eve"], "due": None}
    report = await run(
        target, item(fields=changed, update_payload="changes", **options)
    )
    report.raise_for_error()
    assert set(report.objects["item"].changes) == {"meta", "watchers", "due"}
    assert target.records("item")[id] == {
        **current,
        "meta": {"theirs": 1, "ours": 2},
        "watchers": ["bob", "eve"],
        "due": None,
    }


async def test_immutable_fields(target) -> None:
    spec = item(fields={"name": "x", "type": "a"}, immutable_fields=("type",))
    await assert_idempotent(Engine(target), recipe(spec))
    report = await run(
        target, item(fields={"name": "x", "type": "b"}, immutable_fields=("type",))
    )
    assert report.errors[0].code == "lifecycle_violation"
    assert target.call_count("update") == 0


@pytest.mark.parametrize(
    "option", ["lookup_fields", "create_only_fields", "sensitive_fields"]
)
def test_single_string_is_rejected_as_collection(option) -> None:
    with pytest.raises(ValueError, match="must be a collection"):
        item(**{option: "name"})


# --- Discovery ------------------------------------------------------------


async def test_ambiguous_lookup(target) -> None:
    target.seed("item", {"name": "x"})
    target.seed("item", {"name": "x"})
    report = await run(target, item())
    assert report.errors[0].details["error_type"] == "TargetAmbiguousMatchError"
    lookup = Lookup(fields=("name",), on_multiple=MultipleMatches.FIRST)
    report = await run(target, item(lookup_fields=None, lookup=lookup))
    assert report.object_ids == {"item": "item-1"}


async def test_lookup_strategies_in_order(target) -> None:
    target.seed("item", {"name": "other", "legacy": "L"}, id="by-id")
    target.seed("item", {"name": "x"}, id="by-name")

    async def custom(ctx, payload):
        return ctx.inputs.get("custom")

    spec = item(
        lookup_fields=None,
        lookup=(
            Lookup(id=Ref("inputs.id", default=None)),
            Lookup(fn=custom),
            Lookup(fields=("name",)),
        ),
        lifecycle=Lifecycle.READ_ONLY,
    )
    for inputs, expected in (
        ({"id": "by-id"}, "by-id"),
        ({"id": "gone", "custom": "by-id"}, "by-id"),
        ({}, "by-name"),
    ):
        report = await run(target, spec, inputs=inputs)
        report.raise_for_error()
        assert report.objects["item"].external_id == expected


async def test_previous_report_is_checked(target) -> None:
    first = await run(target, item(), request_id="r1")
    other = await Engine(target).run(
        Recipe(name="other", objects=(item(),)), previous_report=first
    )
    assert other.errors[0].code == "resume_incompatible"
    other = await run(target, item(), request_id="r2", previous_report=first)
    assert other.errors[0].code == "resume_incompatible"
    # The id of one logical object is not used for a different one.
    other = await run(target, item(object_type="user"), previous_report=first)
    assert other.errors[0].code == "resume_incompatible"
    assert target.mutation_count == 1
    # Plain ids carry no such information and are taken at face value.
    other = await run(target, item(), previous_report=first.object_ids)
    assert other.objects["item"].action is Action.UNCHANGED


async def test_failed_resume_does_not_lose_known_ids(target) -> None:
    first = await run(target, item(lookup_fields=None))
    broken = await run(
        target,
        item(lookup_fields=None),
        item("bad", fields={"name": Ref("inputs.missing")}),
        previous_report=first,
    )
    assert broken.failed and broken.objects == {}
    assert broken.object_ids == first.object_ids
    again = await run(
        target,
        item(lookup_fields=None),
        previous_report=RunReport.from_dict(json.loads(json.dumps(broken.to_dict()))),
    )
    again.raise_for_error()
    assert target.count("item") == 1


# --- Refresh --------------------------------------------------------------


async def test_refresh_after_mutation() -> None:
    class Terse(InMemoryTarget):
        async def create(self, object_type, payload):
            return TargetRecord(id=(await super().create(object_type, payload)).id)

        async def update(self, object_type, external_id, payload):
            await super().update(object_type, external_id, payload)
            return TargetRecord(id=external_id)

    def generate(id, data):
        return {"number": 7}

    def objects(**kwargs):
        return (
            item(**kwargs),
            item("child", "child", fields={"name": Ref("objects.item.number")}),
        )

    target = Terse(generate={"item": generate}, visible_after=2)
    report = await run(target, *objects())
    assert report.errors[0].node == "child"

    target.clear()
    report = await run(target, *objects(refresh_after_create=True))
    assert "not readable after it was created" in report.errors[0].message
    assert report.object_ids == {"item": "item-1"}  # recorded for resume

    target.clear()
    report = await run(
        target, *objects(refresh_after_create=True, refresh_timeout=5)
    )
    report.raise_for_error()
    assert [r["name"] for r in target.records("child").values()] == [7]


# --- Typed objects --------------------------------------------------------


@dataclass
class Owner:
    email: str


@dataclass
class Project:
    name: str
    owner: Owner
    parents: list[Owner] = field(default_factory=list)
    id: str = server_field()
    number: str = server_field()


class Ticket(pydantic.BaseModel):
    summary: str
    project: str
    key: str | None = None


async def test_typed_objects() -> None:
    target = InMemoryTarget(generate={"project": lambda id, data: {"number": "N1"}})

    def ticket(ctx):
        project = ctx.resource("project")
        assert isinstance(project, Project) or ctx.report.mode is ExecutionMode.PLAN
        return Ticket(summary=f"Configure {project.number}", project=project.id)

    objects = (
        item(
            "project", "project",
            fields=Project(name=Ref("inputs.name"), owner=Owner("o@x"), parents=[Owner("p@x")]),
        ),
        item("ticket", "ticket", fields=ticket, deps=("project",), lookup_fields=("summary",)),
    )
    plan = await run(target, *objects, inputs={"name": "n"}, mode=ExecutionMode.PLAN)
    plan.raise_for_error()
    assert plan.objects["ticket"].action is Action.BLOCKED
    report = await run(target, *objects, inputs={"name": "n"})
    report.raise_for_error()
    [data] = target.records("project").values()
    assert data == {
        "name": "n", "owner": {"email": "o@x"}, "parents": [{"email": "p@x"}], "number": "N1",
    }
    project = report.objects["project"].value
    assert project == Project("n", Owner("o@x"), [Owner("p@x")], project.id, "N1")
    assert report.objects["ticket"].value.summary == "Configure N1"
    # ``key`` was never set on the model, so it is not managed.
    assert "key" not in report.objects["ticket"].payload
    await assert_idempotent(Engine(target), recipe(*objects), {"name": "n"})


async def test_custom_codec(target) -> None:
    class Point:
        def __init__(self, x):
            self.x = x

    class PointCodec:
        def dump(self, obj):
            return {"x": obj.x}

        def load(self, data):
            return Point(data["x"])

    engine = Engine(target, codecs=CodecRegistry({Point: PointCodec()}))
    spec = item(fields=lambda ctx: Point(3), lookup_fields=("x",))
    follower = item(
        "f", "f", deps=("item",), lookup_fields=("y",),
        fields=lambda ctx: {"y": ctx.resource("item").x + 1},
    )
    report = await assert_idempotent(engine, recipe(spec, follower))
    assert report.objects["item"].value.x == 3
    assert [r["y"] for r in target.records("f").values()] == [4]


async def test_services_are_injected(target) -> None:
    engine = Engine(target, context={"greeting": "hi"})
    child = Recipe(
        name="c",
        objects=(item(fields=lambda ctx: {"name": ctx.services["greeting"]}),),
    )
    parent = Recipe(
        name="p",
        computed=(Computed("g", lambda ctx: ctx.services["greeting"]),),
        validations=(Validation("v", lambda ctx: ctx.services["greeting"] == "hi"),),
        objects=(RecipeSpec(key="child", recipe=child),),
    )
    report = await engine.run(parent)
    report.raise_for_error()
    assert report.objects["child.item"].payload == {"name": "hi"}
    assert "greeting" not in json.dumps(report.to_dict())


# --- Targets and concurrency ----------------------------------------------


async def test_target_routing() -> None:
    a, b = InMemoryTarget(), InMemoryTarget()
    engine = Engine(targets={"a": a, "b": b})
    report = await engine.run(
        recipe(
            item("one", target="a"),
            item("two", target="b", fields={"name": Ref("objects.one.id")}),
            PatchSpec(key="patch", target="two", fields={"x": 1}),
        )
    )
    report.raise_for_error()
    assert (a.count(), b.count(), b.call_count("update")) == (1, 1, 1)
    for bad in (item(target="c"), item()):
        report = await engine.run(recipe(item("ok", target="a", fields={"name": "new"}), bad))
        assert report.errors[0].code == "invalid_recipe"
    assert a.count() == 1


async def test_concurrency_limits() -> None:
    a, b = InMemoryTarget(latency=0.002), InMemoryTarget(latency=0.002)
    objects = [
        item(f"{name}{i}", target=name, fields={"name": i})
        for name in "ab"
        for i in range(8)
    ]
    engine = Engine(targets={"a": a, "b": b}, target_limits={"a": 2}, max_concurrency=5)
    (await engine.run(recipe(*objects))).raise_for_error()
    assert a.max_active == 2
    assert 2 < b.max_active <= 5


async def test_concurrency_key_serializes_objects() -> None:
    target = InMemoryTarget(latency=0.002)
    parent = item("parent", "parent")
    children = [
        item(f"c{i}", fields={"name": i}, concurrency_key=Ref("objects.parent.id"))
        for i in range(4)
    ]
    report = await run(target, parent, *children)
    report.raise_for_error()
    assert target.max_active == 4  # preflight reads
    target.clear()
    target.max_active = 0
    children = [
        item(f"c{i}", fields={"name": i}, lookup_fields=None, concurrency_key="k")
        for i in range(4)
    ]
    (await run(target, *children)).raise_for_error()
    assert target.max_active == 1


async def test_no_queued_mutation_starts_after_a_failure() -> None:
    target = InMemoryTarget(latency=0.001)
    target.fail_next("create")
    objects = [item(f"o{i}", fields={"name": i}) for i in range(10)]
    report = await Engine(target, max_concurrency=1).run(recipe(*objects))
    assert len(report.errors) == 1
    assert target.call_count("create") == 1


def test_engine_works_across_event_loops() -> None:
    engine = Engine(InMemoryTarget(latency=0.001), max_concurrency=1)
    objects = [item(f"o{i}", fields={"name": i}) for i in range(3)]
    for _ in range(2):
        assert engine.run_sync(recipe(*objects)).ok


# --- Unknown outcomes and checkpoints -------------------------------------


async def test_lost_create_response_is_rediscovered(target) -> None:
    target.fail_next("create", error=TargetTimeoutError("lost"), after_commit=True)
    report = await run(target, item())
    report.raise_for_error()
    assert report.objects["item"].action is Action.CREATED
    assert report.object_ids == {"item": "item-1"}


async def test_lost_create_response_without_lookup_is_not_repeated(target) -> None:
    target.fail_next("create", error=asyncio.TimeoutError(), after_commit=True)
    spec = item(lookup_fields=None)
    report = await run(target, spec)
    assert report.failed
    assert report.objects["item"].action is Action.UNCERTAIN
    previous = json.loads(json.dumps(report.to_dict()))
    again = await run(target, spec, previous_report=previous)
    assert again.errors[0].code == "create_uncertain"
    assert target.count("item") == 1
    # Still uncertain after another failed run; resolved by a lookup.
    third = await run(target, item(), previous_report=again)
    assert third.objects["item"].action is Action.UNCHANGED


def chain() -> Recipe:
    return recipe(
        item("a", "a", lookup_fields=None),
        item("b", "b", lookup_fields=None, fields={"a": Ref("objects.a.id")}),
    )


async def test_checkpoints_survive_a_crash(target) -> None:
    """Simulates a process dying at every possible checkpoint."""

    class Crash(BaseException):
        pass

    class CrashingStore(InMemoryCheckpointStore):
        def __init__(self, crash_at):
            super().__init__()
            self.crash_at = crash_at

        async def save(self, request_id, report):
            await super().save(request_id, report)
            if self.save_count == self.crash_at:
                raise asyncio.CancelledError  # not a regular failure

    for crash_at in (2, 4):  # after ``a`` / ``b`` was created and saved
        target.clear()
        store = CrashingStore(crash_at)
        engine = Engine(target, checkpoint_store=store)
        try:
            await engine.run(chain(), request_id="r")
        except asyncio.CancelledError:
            pass
        report = await engine.run(chain(), request_id="r")
        report.raise_for_error()
        assert (target.count("a"), target.count("b")) == (1, 1)
        json.dumps(store.reports)


async def test_checkpoint_records_attempt_before_untraceable_create() -> None:
    store = InMemoryCheckpointStore()
    seen = []

    class Watching(InMemoryTarget):
        async def create(self, object_type, payload):
            seen.append(store.reports["r"]["objects"]["a"]["action"])
            return await super().create(object_type, payload)

    engine = Engine(Watching(), checkpoint_store=store)
    await engine.run(recipe(item("a", "a", lookup_fields=None)), request_id="r")
    assert seen == ["uncertain"]
    assert store.reports["r"]["objects"]["a"]["action"] == "created"


async def test_checkpoint_modes_and_failures(target) -> None:
    store = InMemoryCheckpointStore()
    engine = Engine(target, checkpoint_store=store)
    report = await engine.run(chain())
    assert "request_id" in report.errors[0].message
    await engine.run(chain(), request_id="r")
    saved = store.reports["r"]
    plan = await engine.plan(chain(), request_id="r")
    assert plan.summary == {"unchanged": 2}
    assert store.reports["r"] is saved
    # A fresh run does not see the stored ids (and there is no lookup).
    fresh = await engine.run(chain(), request_id="r", resume=False)
    assert fresh.summary == {"created": 2}

    class Broken(InMemoryCheckpointStore):
        async def save(self, request_id, report):
            raise OSError("disk full")

    target.clear()
    report = await Engine(target, checkpoint_store=Broken()).run(
        recipe(item("a", "a"), item("b", "b", deps=("a",))), request_id="r"
    )
    assert report.errors[0].code == "checkpoint_failed"
    # The attempt could not be recorded, so nothing was sent.
    assert target.mutation_count == 0
    assert report.uncertain == []


async def test_resume_warnings_and_policy(target) -> None:
    first = await Engine(target).run(recipe(item(), version="1"), {"x": 1})
    second = await Engine(target).run(
        recipe(item(), version="2"), {"x": 2}, previous_report=first
    )
    second.raise_for_error()
    assert [w.code for w in second.warnings] == [
        "recipe_version_changed", "inputs_changed",
    ]
    strict = Engine(target, resume_policy=lambda old, new: "no")
    report = await strict.run(recipe(item()), previous_report=first)
    assert report.errors[0].message == "no"


async def test_cancellation_completes_in_flight_mutations() -> None:
    target = InMemoryTarget(latency=0.02)
    store = InMemoryCheckpointStore()
    engine = Engine(target, checkpoint_store=store)
    objects = recipe(item("a", "a"), item("b", "b", deps=("a",)))
    task = asyncio.create_task(engine.run(objects, request_id="r"))
    while target.call_count("create") == 0:
        assert not task.done()
        await asyncio.sleep(0.001)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert (target.count("a"), target.count("b")) == (1, 0)
    assert store.reports["r"]["objects"]["a"]["action"] == "created"
    assert store.reports["r"]["errors"][0]["code"] == "cancelled"
    assert len(asyncio.all_tasks()) == 1


async def test_cancellation_before_mutation_is_immediate() -> None:
    started = asyncio.Event()

    async def slow(ctx):
        started.set()
        await asyncio.sleep(60)

    task = asyncio.create_task(
        Engine().run(
            Recipe(name="r", computed=(Computed("s", slow),)),
            mode=ExecutionMode.VALIDATE,
        )
    )
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 1)
    assert len(asyncio.all_tasks()) == 1


# --- Target wrappers ------------------------------------------------------

FAST = ExponentialBackoff(base=0.0001)


async def test_retry_target(target) -> None:
    retrying = RetryTarget(target, backoff=FAST)
    target.fail_next("lookup", error=TargetRateLimitError(retry_after=0.001))
    target.fail_next("create", error=TargetTransientError(), times=2)
    (await run(retrying, item())).raise_for_error()
    assert target.call_count("create") == 3

    target.fail_next("update", error=TargetUnknownOutcomeError(), after_commit=True)
    report = await run(retrying, item(fields={"name": "x", "v": 1}))
    report.raise_for_error()
    assert target.call_count("update") == 2

    # create is not repeated if it may have worked; others are not retried.
    for error in (TargetUnknownOutcomeError(), TargetConflictError()):
        target.clear()
        target.fail_next("create", error=error)
        assert (await run(retrying, item())).failed
        assert target.call_count("create") == 1


async def test_retry_target_timeout() -> None:
    target = InMemoryTarget(latency=0.05)
    retrying = RetryTarget(target, backoff=FAST, timeout=0.005, max_attempts=2)
    with pytest.raises(TargetTimeoutError):
        await retrying.lookup("t", {})
    assert target.call_count("lookup") == 2


async def test_rate_limit_target(target) -> None:
    limited = RateLimitTarget(target, rate=5, per=0.05)
    start = time.monotonic()
    await asyncio.gather(*(limited.lookup("t", {}) for _ in range(4)))
    assert time.monotonic() - start >= 0.029


async def test_threaded_target() -> None:
    created = []

    class Client:
        def __init__(self):
            self.thread = threading.get_ident()
            self.closed = False
            created.append(self)

        def lookup(self, object_type, match):
            assert threading.get_ident() == self.thread
            time.sleep(0.002)
            return None

        def create(self, object_type, payload):
            assert threading.get_ident() == self.thread
            return TargetRecord(id=str(payload["name"]))

        def close(self):
            self.closed = True

    async with ThreadedTarget(factory=Client, max_workers=3) as threaded:
        objects = [item(f"o{i}", fields={"name": i}) for i in range(6)]
        (await run(threaded, *objects)).raise_for_error()
    assert 1 < len(created) <= 3
    assert all(client.closed for client in created)


# --- Reporting ------------------------------------------------------------


async def test_sensitive_values_are_masked(target) -> None:
    target.seed("item", {"name": "x", "auth": {"token": "old-token", "user": "u"}})
    child = Recipe(
        name="c",
        sensitive_inputs=("password",),
        objects=(item("c", "c", fields={"name": "c", "pw": Ref("inputs.password")}),),
    )
    objects = recipe(
        item(
            fields={"name": "x", "auth": {"token": Ref("inputs.token"), "user": "u"}},
            sensitive_fields=("auth.token",),
        ),
        # The secret travels to an object that does not declare it.
        item("copy", "copy", fields={"name": "url?t=${objects.item.auth.token}"}),
        RecipeSpec(key="child", recipe=child, inputs={"password": "hunter22"}),
        outputs={"token": Ref("objects.item.auth.token")},
    )
    events = []
    store = InMemoryCheckpointStore()
    engine = Engine(target, checkpoint_store=store, on_event=events.append)
    for mode in (ExecutionMode.PLAN, ExecutionMode.APPLY):
        report = await engine.run(
            objects, {"token": "new-token"}, mode=mode, request_id="r"
        )
        report.raise_for_error()
        texts = [
            json.dumps(report.to_dict(include_payload=True, include_current=True)),
            report.render(), repr(report), repr(events), json.dumps(store.reports),
        ]
        for text in texts:
            for secret in ("old-token", "new-token", "hunter22"):
                assert secret not in text
        change = report.to_dict()["objects"]["item"]["changes"]["auth"]
        assert change["after"] == {"token": "***", "user": "u"}
    # The engine and the caller still see the real values.
    assert report.outputs == {"token": "new-token"}
    assert [r["name"] for r in target.records("copy").values()] == ["url?t=new-token"]

    target.fail_next("lookup", error=ValueError("bad token new-token"))
    report = await engine.run(objects, {"token": "new-token"}, request_id="q")
    assert "bad token ***" in report.errors[0].message


async def test_events(target) -> None:
    events = []

    async def subscriber(event):
        events.append((event.type, event.address, event.action))

    def broken(event):
        if event.type is EventType.RUN_COMPLETED:
            raise RuntimeError("nope")

    objects = recipe(item(), item("off", when=False), computed=(Computed("c", lambda ctx: 1),))
    report = await Engine(target, on_event=[subscriber, broken]).run(objects)
    assert report.ok
    assert [w.code for w in report.warnings] == ["event_error"]
    # Independent objects complete in any order.
    skipped = (EventType.OBJECT_COMPLETED, "off", Action.SKIPPED)
    assert skipped in events
    assert [event for event in events if event != skipped] == [
        (EventType.RUN_STARTED, None, None),
        (EventType.INPUTS_VALIDATED, None, None),
        (EventType.COMPUTED, "c", None),
        (EventType.OBJECT_CREATING, "item", None),
        (EventType.OBJECT_COMPLETED, "item", Action.CREATED),
        (EventType.RUN_COMPLETED, None, None),
    ]
    events.clear()
    target.fail_next("lookup")
    await Engine(target, on_event=subscriber).run(objects)
    assert (EventType.OBJECT_FAILED, "item", None) in events


async def test_render(target) -> None:
    target.seed("item", {"name": "x", "description": "old"})
    report = await run(
        target,
        item(fields={"name": "x", "description": "new"}),
        item("made", "made"),
        item("later", "later", fields={"name": Ref("objects.made.id")}),
        item("off", when=False),
        mode=ExecutionMode.PLAN,
    )
    assert report.render() == """\
r (plan, ok)
  ~ item   UPDATE
      description:
        - "old"
        + "new"
  + made   CREATE
      name: "x"
  ? later  BLOCKED
      known after apply: objects.made.id
  - off    SKIPPED
      condition is false
Total: 1 skipped, 1 to create, 1 to update, 1 blocked
"""


def test_graph_inspection() -> None:
    child = Recipe(name="c", objects=(item("x"), item("y", deps=("x",))))
    graph = Engine().build_graph(
        recipe(
            item("a", fields={"name": Ref("v")}),
            item("b", fields={"name": Ref("objects.a.id")}),
            RecipeSpec(key="n", recipe=child, inputs={"b": Ref("objects.b.id")}),
            computed=(Computed("v", lambda ctx: 1),),
        )
    )
    assert graph.dependencies("a") == ["computed:v"]
    assert graph.dependents("a") == ["b"]
    assert graph.topological_order() == ["computed:v", "a", "b", "n"]
    assert graph.children["n"].dependencies("y") == ["x"]
    with pytest.raises(KeyError):
        graph.dependencies("nope")
    mermaid = graph.to_mermaid()
    assert 'subgraph n3["n"]' in mermaid and "n2 --> n3" in mermaid
    assert '"n.x" -> "n.y";' in graph.to_dot()


async def test_report_roundtrip(target) -> None:
    report = await run(
        target, item(), item("off", when=False), request_id="r",
        previous_report={"gone": "gone-1"},
    )
    data = json.loads(json.dumps(report.to_dict()))
    assert RunReport.from_dict(data).to_dict() == data
    assert report.object_ids == {"gone": "gone-1", "item": "item-1"}


async def test_nested_hooks_only_see_their_scope(target) -> None:
    errors = []
    child = Recipe(
        name="c",
        objects=(item("x"),),
        hooks=Hooks(on_error=lambda ctx, e: errors.append(("child", e.node))),
    )
    parent = Recipe(
        name="p",
        objects=(
            RecipeSpec(key="c", recipe=child),
            item("own", "own", fields={"name": Ref("inputs.no")}),
        ),
        hooks=Hooks(on_error=lambda ctx, e: errors.append(("parent", e.node))),
    )
    target.fail_next("lookup", "item")
    await Engine(target).run(parent)
    assert sorted(errors) == [("child", "c.x"), ("parent", "c.x"), ("parent", "own")]


async def test_assert_idempotent_detects_drift(target) -> None:
    counter = iter(range(9))
    spec = item(fields=lambda ctx: {"name": "x", "n": next(counter)})
    with pytest.raises(AssertionError, match="item .updated: n"):
        await assert_idempotent(Engine(target), recipe(spec))


async def test_group_max_concurrency_is_validated() -> None:
    with pytest.raises(ValueError):
        ObjectGroup(key="g", for_each=[], factory=item, max_concurrency=0)
