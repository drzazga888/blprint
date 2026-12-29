"""Random failures at random points must never cause duplicates."""

from __future__ import annotations

import random

import pytest

from blprint import (
    Engine,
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
)


def build() -> Recipe:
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
    for _ in range(8):
        target._failures.clear()
        target.fail_next(
            rng.choice(["create", "update", "lookup", "get_current"]),
            rng.choice(["project", "member", "ticket"]),
            rng.choice([TargetTimeoutError(), TargetTransientError()]),
            after_commit=rng.random() < 0.5,
        )
        report = await engine.run(
            build(), request_id="r", previous_report=None if store else previous
        )
        previous = report.to_dict()
    target._failures.clear()
    report = await engine.run(
        build(), request_id="r", previous_report=None if store else previous
    )
    report.raise_for_error()
    assert {t: target.count(t) for t in ("project", "member", "ticket")} == {
        "project": 1, "member": 3, "ticket": 1,
    }
    before = target.mutation_count
    (await engine.run(build(), request_id="r")).raise_for_error()
    assert target.mutation_count == before
