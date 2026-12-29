"""References, conditions, outputs, collections, nested recipes, identity."""

from __future__ import annotations

import uuid

import pytest

from blprint import (
    UNSET,
    Action,
    Computed,
    Engine,
    ExecutionMode,
    Hooks,
    InMemoryTarget,
    ObjectGroup,
    ObjectSpec,
    PatchSpec,
    Recipe,
    RecipeSpec,
    Ref,
    Stage,
    Validation,
    assert_idempotent,
)
from blprint.errors import DependencyError
from blprint.resolve import SPLAT, parse_path


@pytest.fixture
def target() -> InMemoryTarget:
    return InMemoryTarget(
        generate={
            "project": lambda id, data: {
                "number": f"P-{id}",
                "owner": {"email": "o@example.com"},
                "tags": ["first", "second"],
                "nothing": None,
            }
        }
    )


def project(**kwargs) -> ObjectSpec:
    options = {"fields": {"name": "demo"}, "lookup_fields": ("name",), **kwargs}
    return ObjectSpec(key="project", object_type="project", **options)


def note(fields, key="note", **kwargs) -> ObjectSpec:
    return ObjectSpec(key=key, object_type="note", fields=fields, **kwargs)


async def apply(target, *objects, inputs=None, **kwargs):
    recipe_args = {
        k: kwargs.pop(k) for k in ("outputs", "computed") if k in kwargs
    }
    recipe = Recipe(name="r", objects=objects, **recipe_args)
    return await Engine(target).run(recipe, inputs, **kwargs)


# --- References -----------------------------------------------------------


def test_parse_path() -> None:
    assert parse_path("a.b-c.0") == ("a", "b-c", "0")
    assert parse_path("objects.g[a.b@c.d].id") == ("objects", "g", "a.b@c.d", "id")
    assert parse_path("objects.g[*].id") == ("objects", "g", SPLAT, "id")
    assert parse_path("""a["x]y"]['z']""") == ("a", "x]y", "z")
    for bad in ("", "a..b", ".a", "a.", "a[", "a[]", "[a]", "a[b]c"):
        with pytest.raises(DependencyError):
            parse_path(bad)


async def test_references_to_generated_attributes(target) -> None:
    objects = (
        project(),
        note(
            {
                "number": Ref("objects.project.number"),
                "email": Ref("objects.project.owner.email"),
                "tag": Ref("objects.project.tags[1]"),
                "nothing": Ref("objects.project.nothing", default="unused"),
                "absent": Ref("objects.project.absent", default="fallback"),
                "omitted": Ref("objects.project.absent", default=UNSET),
                "text": "${objects.project.number}/${objects.project.tags.0}",
            },
            lookup_fields=("number",),
        ),
    )
    report = await apply(target, *objects)
    report.raise_for_error()
    assert list(target.records("note").values()) == [
        {
            "number": "P-project-1",
            "email": "o@example.com",
            "tag": "second",
            "nothing": None,  # explicit None is not "missing"
            "absent": "fallback",
            "text": "P-project-1/first",
        }
    ]
    report = await apply(target, *objects)
    assert report.summary == {"unchanged": 2}


async def test_missing_attribute_fails_before_mutation_if_object_exists(
    target,
) -> None:
    target.seed("project", {"name": "demo"})
    report = await apply(
        target, project(), note({"x": Ref("objects.project.typo")})
    )
    assert report.errors[0].code == "resolution_failed"
    assert target.mutation_count == 0


async def test_plan_represents_unresolved_values(target) -> None:
    report = await apply(
        target,
        project(),
        note({"name": Ref("objects.project.name")}, key="known"),
        note({"n": Ref("objects.project.number")}, key="unknown"),
        note({"v": Ref("objects.unknown.n")}, key="chained"),
        outputs={
            "number": Ref("objects.project.number"),
            "name": Ref("objects.project.name"),
        },
        mode=ExecutionMode.PLAN,
    )
    report.raise_for_error()
    # The name is configured, so it is known although the project is not.
    assert report.objects["known"].action is Action.PLANNED_CREATE
    unknown = report.objects["unknown"]
    assert unknown.action is Action.BLOCKED
    assert unknown.unresolved == ("objects.project.number",)
    assert unknown.blocked_by == ("project",)
    assert unknown.depends_on == ("project",)
    assert report.objects["chained"].action is Action.BLOCKED
    assert report.outputs == {"name": "demo"}
    assert report.unresolved_outputs == ("number",)
    assert target.mutation_count == 0


async def test_server_normalized_value_invalidates_preflight_decision() -> None:
    """The preflight assumed the configured value; the server changed it."""
    target = InMemoryTarget(
        generate={"project": lambda id, data: {"name": data["name"].upper()}}
    )
    report = await apply(
        target,
        project(),
        note({"project": Ref("objects.project.name")}, lookup_fields=("project",)),
    )
    report.raise_for_error()
    assert [n["project"] for n in target.records("note").values()] == ["DEMO"]


async def test_callable_fields(target) -> None:
    async def fields(ctx):
        parent = ctx.resource("project")
        return {
            "text": f"{ctx.computed['greeting']} {parent.number}",
            "id": parent.id,
        }

    spec = note(fields, deps=("project",), lookup_fields=("text",))
    computed = (Computed("greeting", lambda ctx: "hi"),)
    plan = await apply(
        target, project(), spec, computed=computed, mode=ExecutionMode.PLAN
    )
    plan.raise_for_error()
    assert plan.objects["note"].unresolved == ("objects.project.number",)
    report = await apply(target, project(), spec, computed=computed)
    report.raise_for_error()
    assert report.objects["note"].payload == {
        "text": "hi P-project-1",
        "id": "project-1",
    }


async def test_callable_fields_must_declare_dependencies(target) -> None:
    report = await apply(
        target, project(), note(lambda ctx: {"p": ctx.resource("project").id})
    )
    assert report.errors[0].code == "dependency_error"
    assert "add it to deps" in report.errors[0].message
    assert target.mutation_count == 0


# --- Conditions -----------------------------------------------------------


async def test_conditional_objects(target) -> None:
    objects = (
        note({"n": 1}, key="notification", when=lambda ctx: ctx.inputs["notify"]),
        note(
            {"ref": Ref("objects.notification.id", default=None)}, key="default"
        ),
        note(
            {"ref": Ref("objects.notification.id")},
            key="follows",
            on_skipped_dependency="skip",
        ),
        note({"n": 2}, key="ordered", deps=("notification",)),
    )
    report = await apply(target, *objects, inputs={"notify": False})
    report.raise_for_error()
    actions = {key: result.action for key, result in report.objects.items()}
    assert actions == {
        "notification": Action.SKIPPED,
        "default": Action.CREATED,
        "follows": Action.SKIPPED,
        "ordered": Action.CREATED,
    }
    assert "notification" in report.objects["follows"].reason

    target.clear()
    report = await apply(
        target,
        note({"n": 1}, key="a", when=False),
        note({"ref": Ref("objects.a.id")}, key="b"),
    )
    assert report.errors[0].node == "b"
    assert "was skipped" in report.errors[0].message
    assert target.mutation_count == 0


async def test_condition_on_generated_value_is_deferred(target) -> None:
    objects = (
        project(),
        note(
            {"n": 1},
            deps=("project",),
            when=lambda ctx: ctx.resource("project").number == "P-project-1",
        ),
    )
    plan = await apply(target, *objects, mode=ExecutionMode.PLAN)
    assert plan.objects["note"].action is Action.BLOCKED
    report = await apply(target, *objects)
    assert report.objects["note"].action is Action.CREATED


async def test_callable_fields_returning_none_skip(target) -> None:
    report = await apply(target, note(lambda ctx: None))
    assert report.objects["note"].action is Action.SKIPPED


# --- Outputs --------------------------------------------------------------


async def test_outputs(target) -> None:
    outputs = {
        "number": Ref("objects.project.number"),
        "nested": {"id": "id=${objects.project.id}"},
        "computed": lambda ctx: ctx.inputs["x"] + 1,
    }
    report = await apply(target, project(), outputs=outputs, inputs={"x": 1})
    report.raise_for_error()
    assert report.outputs == {
        "number": "P-project-1",
        "nested": {"id": "id=project-1"},
        "computed": 2,
    }
    assert report.to_dict()["outputs"] == report.outputs


async def test_invalid_output_is_found_before_mutation(target) -> None:
    report = await apply(
        target, project(), outputs={"bad": Ref("inputs.missing")}
    )
    assert report.errors[0].code == "output_failed"
    assert report.errors[0].stage is Stage.OUTPUTS
    assert target.mutation_count == 0


# --- Collections ----------------------------------------------------------


def members(**kwargs) -> ObjectGroup:
    options = {
        "for_each": Ref("users"),
        "item_key": lambda user: user["email"],
        "factory": lambda user: ObjectSpec(
            object_type="membership",
            fields={"project": Ref("objects.project.id"), "user": user["email"]},
            lookup_fields=("project", "user"),
        ),
        **kwargs,
    }
    return ObjectGroup(key="members", **options)


def users_recipe(*extra, **kwargs) -> Recipe:
    return Recipe(
        name="team",
        computed=(
            Computed("users", lambda ctx: [{"email": e} for e in ctx.inputs["e"]]),
        ),
        objects=(members(**kwargs), project(), *extra),
    )


async def test_collection_items_are_independent_and_order_does_not_matter(
    target,
) -> None:
    engine = Engine(target)
    recipe = users_recipe(
        note(
            {
                "one": Ref("objects.members[a@x.y].id"),
                "all": Ref("objects.members[*].user"),
            },
            lookup_fields=("one",),
        )
    )
    report = await engine.run(recipe, {"e": ["b@x.y", "a@x.y"]})
    report.raise_for_error()
    # The dependency on ``project`` was found in the items.
    first = report.objects["members[a@x.y]"]
    assert first.action is Action.CREATED
    assert first.depends_on == ("project",)
    [created] = target.records("note").values()
    assert created == {"one": first.external_id, "all": ["b@x.y", "a@x.y"]}

    calls = target.mutation_count
    report = await engine.run(users_recipe(), {"e": ["a@x.y", "b@x.y"]})
    assert report.summary == {"unchanged": 3}
    # Removing an item leaves the external object alone.
    report = await engine.run(users_recipe(), {"e": ["a@x.y"]})
    report.raise_for_error()
    assert target.mutation_count == calls
    assert target.count("membership") == 2


async def test_empty_and_duplicate_collections(target) -> None:
    engine = Engine(target)
    report = await engine.run(users_recipe(), {"e": []})
    report.raise_for_error()
    assert set(report.objects) == {"project"}

    target.clear()
    for mode in ExecutionMode:
        report = await engine.run(
            users_recipe(), {"e": ["a", "b", "a"]}, mode=mode
        )
        assert report.errors[0].code == "invalid_recipe"
        assert "Duplicate item key 'a'" in report.errors[0].message
    assert target.mutation_count == 0


async def test_collection_recovers_partially(target) -> None:
    engine = Engine(target)
    inputs = {"e": ["a", "b", "c"]}
    recipe = users_recipe(max_concurrency=1)
    target.fail_next("create", "membership")
    failed = await engine.run(recipe, inputs)
    assert failed.failed
    assert failed.errors[0].node == "members[a]"
    assert target.count("membership") == 0

    target.fail_next("create", "membership", times=2, after_commit=True)
    report = await engine.run(recipe, inputs, previous_report=failed)
    assert target.count("membership") == 1  # lost response, aborted
    target._failures.clear()
    report = await engine.run(recipe, inputs, previous_report=report)
    report.raise_for_error()
    assert target.count("membership") == 3
    assert target.count("project") == 1


async def test_collection_of_generated_values(target) -> None:
    group = ObjectGroup(
        key="tags",
        for_each=Ref("objects.project.tags"),
        factory=lambda tag: note({"tag": tag}, lookup_fields=("tag",)),
    )
    plan = await apply(target, project(), group, mode=ExecutionMode.PLAN)
    plan.raise_for_error()
    assert plan.objects["tags"].action is Action.BLOCKED
    assert plan.objects["tags"].kind == "group"
    report = await apply(target, project(), group)
    report.raise_for_error()
    assert {"tags[first]", "tags[second]"} < set(report.objects)
    assert "tags" not in report.objects


async def test_collection_concurrency_limit() -> None:
    target = InMemoryTarget(latency=0.002)
    group = ObjectGroup(
        key="g",
        for_each=range(1, 9),
        factory=lambda n: note({"n": n}),
        max_concurrency=2,
    )
    (await apply(target, group)).raise_for_error()
    assert target.max_active == 2
    assert target.count("note") == 8


async def test_collection_item_cannot_reference_its_own_collection(target) -> None:
    group = ObjectGroup(
        key="g",
        for_each=["a"],
        factory=lambda n: note({"n": Ref("objects.g[b].id", default=1)}),
    )
    report = await apply(target, group)
    assert report.errors[0].code == "cycle_detected"


async def test_cycle_through_collection_items_is_detected(target) -> None:
    report = await apply(
        target,
        ObjectGroup(
            key="g",
            for_each=["a"],
            factory=lambda n: note({"n": Ref("objects.late.id")}),
        ),
        note({"x": Ref("objects.g[a].id")}, key="late"),
    )
    assert report.errors[0].code == "cycle_detected"
    assert target.mutation_count == 0


# --- Nested recipes -------------------------------------------------------


def access_recipe(**kwargs) -> Recipe:
    return Recipe(
        name="access",
        computed=(
            Computed("emails", lambda ctx: sorted(ctx.inputs["members"])),
            Computed("label", lambda ctx: f"group of {ctx.inputs['project_id']}"),
        ),
        objects=(
            ObjectSpec(
                key="group",
                object_type="group",
                fields={"name": Ref("label"), "project": Ref("inputs.project_id")},
                lookup_fields=("project",),
            ),
            ObjectGroup(
                key="memberships",
                for_each=Ref("emails"),
                factory=lambda email: ObjectSpec(
                    object_type="membership",
                    fields={"group": Ref("objects.group.id"), "user": email},
                    lookup_fields=("group", "user"),
                ),
            ),
        ),
        outputs={"group_id": Ref("objects.group.id")},
        **kwargs,
    )


def workspace_recipe(child: Recipe) -> Recipe:
    return Recipe(
        name="workspace",
        objects=(
            project(),
            RecipeSpec(
                key="access",
                recipe=child,
                inputs={
                    "project_id": Ref("objects.project.id"),
                    "members": Ref("inputs.members"),
                },
            ),
            note({"group": Ref("objects.access.outputs.group_id")}, lookup_fields=("group",)),
        ),
        outputs={"group": Ref("objects.access.outputs.group_id")},
    )


async def test_nested_recipe(target) -> None:
    seen = []
    child = access_recipe(
        validations=(
            Validation("has-members", lambda ctx: bool(ctx.inputs["members"])),
            Validation("id", lambda ctx: ctx.inputs["project_id"].startswith("project")),
        ),
        hooks=Hooks(
            before_run=lambda ctx: seen.append("before"),
            after_run=lambda ctx, report: seen.append(
                (report.recipe, sorted(report.objects), report.outputs)
            ),
            before_mutation=lambda ctx, spec, payload: seen.append(spec.key),
        ),
    )
    recipe = workspace_recipe(child)
    inputs = {"members": ["b", "a"]}
    plan = await Engine(target).plan(recipe, inputs)
    plan.raise_for_error()
    # Members are known, so the collection is expanded although the parent
    # project does not exist yet.
    assert set(plan.objects) == {
        "project", "access.group", "access.memberships[a]",
        "access.memberships[b]", "note",
    }
    assert plan.objects["access.group"].blocked_by == ("project",)
    assert [w.node for w in plan.warnings] == ["access.id"]
    assert target.mutation_count == 0

    seen.clear()
    report = await Engine(target).run(recipe, inputs)
    report.raise_for_error()
    assert report.warnings == []
    assert report.outputs == {"group": report.object_ids["access.group"]}
    assert seen[0] == "before" and seen.count("before") == 1
    assert seen[-1] == (
        "access",
        ["group", "memberships[a]", "memberships[b]"],
        {"group_id": report.outputs["group"]},
    )
    [group] = target.records("group").values()
    assert group["name"] == "group of project-1"
    await assert_idempotent(Engine(target), recipe, inputs)
    assert target.count("membership") == 2


async def test_nested_validation_prevents_all_mutations(target) -> None:
    child = access_recipe(
        validations=(Validation("v", lambda ctx: bool(ctx.inputs["members"])),)
    )
    for mode in ExecutionMode:
        report = await Engine(target).run(
            workspace_recipe(child), {"members": []}, mode=mode
        )
        assert [e.node for e in report.errors] == ["access.v"]
    assert target.mutation_count == 0


async def test_nested_outputs_must_be_declared() -> None:
    for path in ("objects.access.group.id", "objects.access.outputs.typo"):
        recipe = Recipe(
            name="w",
            objects=(
                RecipeSpec(key="access", recipe=access_recipe()),
                note({"x": Ref(path)}),
            ),
        )
        with pytest.raises(DependencyError):
            Engine().build_graph(recipe)


async def test_nested_recipe_can_be_skipped_and_repeated(target) -> None:
    child = Recipe(
        name="c",
        objects=(note({"n": Ref("inputs.n")}, lookup_fields=("n",)),),
        outputs={"id": Ref("objects.note.id")},
    )
    recipe = Recipe(
        name="w",
        objects=(
            RecipeSpec(key="off", recipe=child, when=False),
            ObjectGroup(
                key="many",
                for_each=[1, 2],
                factory=lambda n: RecipeSpec(recipe=child, inputs={"n": n}),
            ),
        ),
        outputs={
            "off": Ref("objects.off.outputs.id", default=None),
            "ids": Ref("objects.many[*].outputs.id"),
        },
    )
    report = await assert_idempotent(Engine(target), recipe)
    assert report.objects["off"].kind == "recipe"
    assert report.objects["off"].action is Action.SKIPPED
    assert {"many[1].note", "many[2].note"} < set(report.objects)
    assert report.outputs["off"] is None
    assert len(set(report.outputs["ids"])) == 2


# --- Identity -------------------------------------------------------------


def correlated(key="note", **kwargs) -> Recipe:
    return Recipe(
        name="ids",
        objects=(
            note(
                {"cid": Ref("resource.uuid"), "path": Ref("resource.path")},
                key=key,
                lookup_fields=("cid",),
                **kwargs,
            ),
        ),
    )


async def test_deterministic_identity(target) -> None:
    engine = Engine(target)
    request = str(uuid.uuid4())
    report = await engine.run(correlated(), request_id=request)
    report.raise_for_error()
    [record] = target.records("note").values()
    assert record["path"] == "ids.note"
    assert record["cid"] == str(uuid.uuid5(uuid.UUID(request), "ids.note"))
    report = await engine.run(correlated(), request_id=request)
    assert report.summary == {"unchanged": 1}
    await engine.run(correlated(), request_id="another request")
    assert target.count("note") == 2


async def test_identity_requires_request_id(target) -> None:
    report = await Engine(target).run(correlated())
    assert "request_id" in report.errors[0].message
    assert target.mutation_count == 0


async def test_custom_identity_strategy(target) -> None:
    engine = Engine(target, identity=lambda request, path: f"{request}:{path}")
    await engine.run(correlated(), request_id="r1")
    [record] = target.records("note").values()
    assert record["cid"] == "r1:ids.note"


async def test_alias_finds_renamed_object(target) -> None:
    engine = Engine(target)
    first = await engine.run(correlated("old"), request_id="r")
    # By correlation id of the former address...
    report = await engine.run(correlated("new", aliases=("old",)), request_id="r")
    report.raise_for_error()
    assert report.objects["new"].action is Action.UPDATED
    assert report.object_ids == {"new": first.object_ids["old"]}
    # ... or by the id in a previous report.
    report = await engine.run(
        correlated("newer", aliases=("old",)), previous_report=first
    )
    report.raise_for_error()
    assert report.object_ids == {"newer": first.object_ids["old"]}
    assert target.count("note") == 1


# --- Patches --------------------------------------------------------------


def patched(**patch) -> Recipe:
    return Recipe(
        name="patched",
        objects=(
            project(fields={"name": "demo", "description": Ref("inputs.d")}),
            note(
                {"project": Ref("objects.project.number")},
                key="ticket",
                lookup_fields=("project",),
            ),
            PatchSpec(
                **{
                    "key": "finalize",
                    "target": Ref("objects.project"),
                    "fields": {"ticket": Ref("objects.ticket.id")},
                    **patch,
                }
            ),
        ),
        outputs={"ticket": Ref("objects.project.ticket")},
    )


async def test_patch_after_dependencies(target) -> None:
    engine = Engine(target)
    plan = await engine.plan(patched(), {"d": "x"})
    plan.raise_for_error()
    assert plan.objects["finalize"].action is Action.BLOCKED
    assert plan.unresolved_outputs == ("ticket",)

    report = await engine.run(patched(), {"d": "x"})
    report.raise_for_error()
    assert report.objects["finalize"].action is Action.UPDATED
    assert report.objects["finalize"].kind == "patch"
    assert set(report.object_ids) == {"project", "ticket"}
    assert report.outputs["ticket"] == report.object_ids["ticket"]
    assert target.count("project") == 1
    await assert_idempotent(engine, patched(), {"d": "x"})

    # Object and patch both change: each sees the other's result.
    [project_id] = target.records("project")
    target.modify("project", project_id, ticket="tampered", foreign="keep")
    report = await engine.run(patched(), {"d": "y"})
    report.raise_for_error()
    assert report.objects["project"].action is Action.UPDATED
    assert report.objects["finalize"].action is Action.UPDATED
    record = target.records("project")[project_id]
    assert record["description"] == "y"
    assert record["foreign"] == "keep"
    assert record["ticket"] == report.object_ids["ticket"]
    await assert_idempotent(engine, patched(), {"d": "y"})


async def test_patch_must_not_touch_fields_owned_by_the_object(target) -> None:
    report = await Engine(target).run(
        patched(fields={"description": Ref("objects.ticket.id")}), {"d": "x"}
    )
    assert "managed by both 'project' and 'finalize'" in report.errors[0].message
    assert target.mutation_count == 0


async def test_create_only_field_can_be_patched(target) -> None:
    objects = (
        project(
            fields={"name": "demo", "status": "new"}, create_only_fields=("status",)
        ),
        PatchSpec(key="ready", target="project", fields={"status": "ready"}),
    )
    recipe = Recipe(name="r", objects=objects)
    report = await assert_idempotent(Engine(target), recipe)
    assert report.summary == {"unchanged": 2}
    [record] = target.records("project").values()
    assert record["status"] == "ready"


async def test_two_objects_must_not_describe_the_same_external_object(
    target,
) -> None:
    same = {"fields": {"name": "x"}, "lookup_fields": ("name",)}
    objects = (
        ObjectSpec(key="a", object_type="t", **same),
        ObjectSpec(key="b", object_type="t", **same),
    )
    report = await apply(target, *objects)
    assert "same external object" in report.errors[0].message
    assert target.mutation_count == 0
    target.seed("t", {"name": "x"})
    report = await apply(target, *objects)
    assert "same external object" in report.errors[0].message


async def test_concurrent_patches_of_one_object(target) -> None:
    recipe = Recipe(
        name="r",
        objects=(
            project(),
            *(
                PatchSpec(
                    key=f"p{i}",
                    target="project",
                    fields={"labels": [f"l{i}"], f"f{i}": i},
                    merge_fields=("labels",),
                )
                for i in range(4)
            ),
        ),
    )
    await assert_idempotent(Engine(target), recipe)
    [record] = target.records("project").values()
    assert sorted(record["labels"]) == ["l0", "l1", "l2", "l3"]
    assert [record[f"f{i}"] for i in range(4)] == [0, 1, 2, 3]


async def test_patch_of_collection_item(target) -> None:
    group = ObjectGroup(
        key="g",
        for_each=["a", "b"],
        factory=lambda n: note({"n": n}, lookup_fields=("n",)),
    )
    patch = PatchSpec(key="p", target="g[b]", fields={"extra": True})
    await assert_idempotent(Engine(target), Recipe(name="r", objects=(group, patch)))
    extras = {r["n"]: r.get("extra") for r in target.records("note").values()}
    assert extras == {"a": None, "b": True}
