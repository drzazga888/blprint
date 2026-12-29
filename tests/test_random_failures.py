"""Random failures at random points must never cause duplicates."""

from __future__ import annotations

import random

import pytest

from blprint import (
    Engine,
    ExponentialBackoff,
    InMemoryCheckpointStore,
    InMemoryTarget,
    ObjectGroup,
    ObjectSpec,
    PatchSpec,
    Recipe,
    RecipeSpec,
    Ref,
    TargetTimeoutError,
    TargetTransientError,
    poll_until,
)


def build(**options) -> Recipe:
    child = Recipe(
        name="child",
        objects=(
            ObjectGroup(
                key="members",
                for_each=Ref("inputs.members"),
                factory=lambda name: ObjectSpec(
                    object_type="member",
                    fields={"cid": Ref("resource.uuid"), "p": Ref("inputs.project"), "n": name},
                    lookup_fields=("cid",),
                    **options,
                ),
            ),
        ),
        outputs={"ids": Ref("objects.members[*].id")},
    )
    return Recipe(
        name="random",
        objects=(
            ObjectSpec(
                key="project",
                object_type="project",
                fields={"name": "p"},
                lookup_fields=("name",),
                **options,
            ),
            RecipeSpec(
                key="access",
                recipe=child,
                inputs={"project": Ref("objects.project.number"), "members": ["a", "b", "c"]},
            ),
            ObjectSpec(
                key="ticket",
                object_type="ticket",
                fields={"members": Ref("objects.access.outputs.ids")},
                lookup_fields=("members",),
                **options,
            ),
            PatchSpec(
                key="link", target="project", fields={"ticket": Ref("objects.ticket.id")}
            ),
        ),
    )


@pytest.mark.parametrize("seed", range(40))
async def test_random_failures_converge_without_duplicates(seed) -> None:
    rng = random.Random(seed)
    target = InMemoryTarget(
        generate={"project": lambda id, data: {"number": f"N{id}"}}
    )
    store = InMemoryCheckpointStore() if seed % 2 else None
    engine = Engine(target, checkpoint_store=store, max_concurrency=rng.choice([None, 1, 2]))
    previous = None
    uncertain: list[str] = []
    for _ in range(8):
        target._failures.clear()
        target.fail_next(
            rng.choice(["create", "update", "lookup", "get_current"]),
            rng.choice(["project", "member", "ticket"]),
            rng.choice([TargetTimeoutError(), TargetTransientError()]),
            after_commit=rng.random() < 0.5,
        )
        report = await engine.run(
            build(),
            request_id="r",
            previous_report=None if store else previous,
            allow_recreate=uncertain,  # this target has no lag
        )
        previous = report.to_dict()
        uncertain = report.uncertain
    target._failures.clear()
    report = await engine.run(
        build(),
        request_id="r",
        previous_report=None if store else previous,
        allow_recreate=uncertain,
    )
    report.raise_for_error()
    assert {t: target.count(t) for t in ("project", "member", "ticket")} == {
        "project": 1, "member": 3, "ticket": 1,
    }
    before = target.mutation_count
    (await engine.run(build(), request_id="r")).raise_for_error()
    assert target.mutation_count == before


@pytest.mark.parametrize("seed", range(20))
async def test_random_failures_with_lagging_reads(seed, monkeypatch) -> None:
    """Reads that lag behind may delay a run, but never cause duplicates."""
    monkeypatch.setitem(
        poll_until.__kwdefaults__, "backoff", ExponentialBackoff(base=0.001, maximum=0.001)
    )
    rng = random.Random(seed)
    target = InMemoryTarget(
        generate={"project": lambda id, data: {"number": f"N{id}"}},
        visible_after=rng.choice([1, 2, 4]),
    )
    engine = Engine(target, checkpoint_store=InMemoryCheckpointStore())
    recipe = build(rediscovery_timeout=0.1)

    def missing(address: str) -> bool:
        """What a person would check before allowing another create."""
        if "members" not in address:
            return not target.count(address)
        names = [r["n"] for r in target.records("member").values()]
        return address[-2] not in names

    allowed: list[str] = []
    for attempt in range(8):
        target._failures.clear()
        if attempt < 5:
            target.fail_next(
                "create",
                rng.choice(["project", "member", "ticket"]),
                TargetTimeoutError(),
                after_commit=rng.random() < 0.7,
            )
        report = await engine.run(recipe, request_id="r", allow_recreate=allowed)
        allowed = [address for address in report.uncertain if missing(address)]
        names = [r["n"] for r in target.records("member").values()]
        assert len(names) == len(set(names))
        assert target.count("project") <= 1 and target.count("ticket") <= 1
    report.raise_for_error()
    assert target.count("member") == 3
