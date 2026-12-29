"""Regressions: stale decisions, duplicates, unknown values, and leaks."""

from __future__ import annotations

from dataclasses import dataclass, field

import pydantic
import pytest

from blprint import (
    Action,
    Computed,
    Engine,
    ExecutionMode,
    Hooks,
    InMemoryTarget,
    Lifecycle,
    Lookup,
    ObjectGroup,
    ObjectSpec,
    PatchSpec,
    Recipe,
    RecipeError,
    RecipeSpec,
    Ref,
    TargetTimeoutError,
    Validation,
    assert_idempotent,
    server_field,
)
from blprint.authoring import RecipeClass, input_param


@pytest.fixture
def target() -> InMemoryTarget:
    return InMemoryTarget()


def obj(key, fields=None, *, type=None, **kwargs) -> ObjectSpec:
    fields = {"name": key} if fields is None else fields
    if "lookup" not in kwargs:
        kwargs.setdefault("lookup_fields", ("name",))
    return ObjectSpec(key=key, object_type=type or key, fields=fields, **kwargs)


async def run(target, *objects, inputs=None, hooks=None, **kwargs):
    recipe = Recipe(name="r", objects=objects, hooks=hooks or Hooks())
    return await Engine(target).run(recipe, inputs, **kwargs)


class Slugged(InMemoryTarget):
    """The server derives ``slug`` from ``name``, also on update."""

    async def update(self, object_type, external_id, payload):
        record = await super().update(object_type, external_id, payload)
        if object_type != "org":
            return record
        self.modify("org", external_id, slug=payload["name"].lower())
        return self._record(("org", external_id))


ORG = obj("org", {"code": 1, "name": "New"}, lookup_fields=("code",))


@pytest.fixture
def slugged() -> Slugged:
    target = Slugged()
    target.seed("org", {"code": 1, "name": "Old", "slug": "old"})
    return target


# --- Duplicates -----------------------------------------------------------


async def test_recorded_id_is_used_if_explicit_id_is_gone(target) -> None:
    spec = obj("p", lookup=Lookup(id=Ref("inputs.pid", default=None)))
    first = await run(target, spec, inputs={"pid": "gone"})
    second = await run(target, spec, inputs={"pid": "gone"}, previous_report=first)
    assert second.objects["p"].action is Action.UNCHANGED


async def test_uncertain_create_with_id_lookup_only_is_not_repeated(target) -> None:
    spec = obj("p", lookup=Lookup(id=Ref("inputs.pid", default=None)))
    target.fail_next("create", error=TargetTimeoutError(), after_commit=True)
    first = await run(target, spec)
    second = await run(target, spec, previous_report=first)
    assert second.errors[0].code == "lifecycle_violation"
    assert target.count("p") == 1


async def test_object_created_in_this_run_has_one_owner(target) -> None:
    report = await run(
        target,
        obj("a", {"name": "n", "mail": "m"}, type="u"),
        obj(
            "b",
            {"name": "n2", "mail": "m", "ref": Ref("objects.a.id")},
            type="u",
            lookup_fields=("mail",),
        ),
    )
    assert "same external object" in report.errors[0].message
    assert target.records("u") == {"u-1": {"name": "n", "mail": "m"}}


async def test_object_created_as_side_effect_is_found() -> None:
    class Repos(InMemoryTarget):
        async def create(self, object_type, payload):
            if object_type == "repo":
                self.seed("branch", {"name": "main"})
            return await super().create(object_type, payload)

    for lifecycle, action in (
        (Lifecycle.READ_ONLY, Action.READ),
        (Lifecycle.UPSERT, Action.UPDATED),
    ):
        target = Repos()
        branch = obj(
            "branch", {"name": "main", "protected": True},
            deps=("repo",), lifecycle=lifecycle,
        )
        report = await run(target, obj("repo"), branch)
        report.raise_for_error()
        assert report.objects["branch"].action is action
        assert target.count("branch") == 1


# --- Stale decisions ------------------------------------------------------


async def test_patch_follows_its_target_to_another_object(slugged) -> None:
    slugged.seed("proj", {"org": "old", "name": "x"}, id="P-old")
    slugged.seed("proj", {"org": "new", "name": "x"}, id="P-new")
    report = await run(
        slugged,
        ORG,
        obj(
            "proj", {"org": Ref("objects.org.slug"), "name": "x"},
            lookup_fields=("org", "name"),
        ),
        PatchSpec(key="done", target="proj", fields={"done": True}),
    )
    report.raise_for_error()
    assert "done" not in slugged.records("proj")["P-old"]
    assert slugged.records("proj")["P-new"]["done"] is True


async def test_hook_is_repeated_if_a_dependency_changed(slugged) -> None:
    def add_slug(ctx, spec, payload):
        if spec.key == "c":
            return {**payload, "org": ctx.resource("org").slug}

    report = await run(
        slugged, ORG, obj("c", deps=("org",)), hooks=Hooks(before_mutation=add_slug)
    )
    report.raise_for_error()
    assert slugged.records("c")["c-2"]["org"] == "new"


async def test_replaced_collection_items_release_their_objects(slugged) -> None:
    group = ObjectGroup(
        key="g",
        for_each=lambda ctx: [ctx.resource("org").slug],
        deps=("org",),
        factory=lambda slug: obj("m", {"name": "fixed"}),
    )
    report = await run(slugged, ORG, group)
    report.raise_for_error()
    assert set(report.objects) == {"org", "g[new]"}


# --- Unknown values -------------------------------------------------------


@pytest.mark.parametrize("format_", [lambda id: id, lambda id: f"/{id}"])
async def test_hook_needing_unknown_value_is_deferred(target, format_) -> None:
    def add_parent(ctx, spec, payload):
        if spec.key == "c":
            return {**payload, "parent": format_(ctx.resource("p").id)}

    report = await run(
        target, obj("p"), obj("c", deps=("p",)), hooks=Hooks(before_mutation=add_parent)
    )
    report.raise_for_error()
    assert target.records("c")["c-2"]["parent"] == format_("p-1")


def nested(**child) -> tuple:
    return (
        obj("p"),
        RecipeSpec(
            key="child",
            recipe=Recipe(name="child", **child),
            inputs={"number": Ref("objects.p.number")},
        ),
    )


async def test_steps_that_saw_unknown_values_are_repeated() -> None:
    target = InMemoryTarget(generate={"p": lambda id, data: {"number": None}})

    def required(ctx):
        # ``is None`` cannot be intercepted, so this passes at first.
        if ctx.inputs["number"] is None:
            raise ValueError("number required")

    def kind(ctx):
        return "none" if ctx.inputs["number"] is None else "some"

    report = await run(target, *nested(validations=(Validation("v", required),)))
    assert report.errors[0].node == "child.v"
    computed = (
        Computed("kind", kind),
        Computed("derived", lambda ctx: ctx["kind"] + "!", deps=("kind",)),
    )
    report = await run(
        target,
        *nested(computed=computed, objects=(obj("c", {"name": Ref("derived")}),)),
    )
    report.raise_for_error()
    assert target.records("c")["c-2"]["name"] == "none!"


async def test_schema_checking_unknown_input_is_deferred(target) -> None:
    @dataclass
    class Inputs:
        number: str

        def __post_init__(self):
            if not self.number:
                raise ValueError("number required")

    target.generate["p"] = lambda id, data: {"number": "1"}
    objects = nested(
        inputs_schema=Inputs, objects=(obj("c", {"name": Ref("inputs.number")}),)
    )
    plan = await run(target, *objects, mode=ExecutionMode.PLAN)
    assert plan.objects["child"].action is Action.BLOCKED
    (await run(target, *objects)).raise_for_error()
    assert target.count("c") == 1


async def test_nested_class_checks_known_inputs_before_mutation(target) -> None:
    from blprint.authoring import validation

    class Child(RecipeClass):
        number: str = input_param()
        size: int = input_param()

        @validation
        def positive(self) -> None:
            if self.size < 1:
                raise ValueError("size must be positive")

    child = RecipeSpec(
        key="child",
        recipe=Child,
        inputs={"number": Ref("objects.p.number"), "size": 0},
    )
    report = await run(target, obj("p"), child)
    assert "size must be positive" in report.errors[0].message
    assert target.mutation_count == 0


async def test_patched_attributes_are_visible_to_dependents(target) -> None:
    objects = (
        obj("p"),
        PatchSpec(key="f", target="p", fields={"url": "u"}),
        obj("c", {"name": Ref("objects.p.url")}, deps=("f",)),
    )
    for seeded in (False, True):
        target.clear()
        if seeded:
            target.seed("p", {"name": "p"})
        report = await run(target, *objects)
        report.raise_for_error()
        assert [r["name"] for r in target.records("c").values()] == ["u"]


# --- Data is not a template -----------------------------------------------


async def test_templates_in_data_are_not_evaluated(target) -> None:
    text = "${inputs.token} costs ${amount}"
    inputs = {"title": text, "token": "secret"}
    report = await run(
        target,
        obj("ref", {"name": Ref("inputs.title")}),
        obj("fn", lambda ctx: {"name": ctx.inputs["title"]}),
        inputs=inputs,
    )
    report.raise_for_error()
    for object_type in ("ref", "fn"):
        assert list(target.records(object_type).values()) == [{"name": text}]


# --- Concurrency key ------------------------------------------------------


async def test_concurrency_key_is_checked_in_preflight(target) -> None:
    report = await run(
        target, obj("a"), obj("b", deps=("a",), concurrency_key=Ref("inputs.typo"))
    )
    assert report.errors[0].node == "b"
    assert target.mutation_count == 0
    skipped = obj(
        "b",
        {"name": Ref("objects.a.id")},
        concurrency_key=Ref("objects.a.id"),
        on_skipped_dependency="skip",
    )
    report = await run(target, obj("a", when=False), skipped)
    report.raise_for_error()
    assert report.objects["b"].action is Action.SKIPPED


# --- Typed objects --------------------------------------------------------


class Owner(pydantic.BaseModel):
    email: str


class Strict(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(extra="forbid")
    name: str
    owner: Owner
    display: str = pydantic.Field(default="", alias="displayName")


async def test_pydantic_aliases_nesting_and_strictness(target) -> None:
    target.generate["p"] = lambda id, data: {"extra": 1}

    def recipe(display):
        return Recipe(
            name="r",
            objects=(
                obj(
                    "p",
                    lambda ctx: Strict(
                        name="p", owner=Owner(email="e"), displayName=display
                    ),
                ),
                obj(
                    "c",
                    lambda ctx: {
                        "name": ctx.resource("p").owner.email,
                        "display": ctx.resource("p").display,
                    },
                    deps=("p",),
                ),
            ),
        )

    engine = Engine(target)
    for display in ("one", "two"):  # create, then update
        report = await assert_idempotent(engine, recipe(display))
        assert report.objects["p"].value.display == display
        assert target.records("p")["p-1"]["displayName"] == display
        assert target.records("c")["c-2"]["display"] == display


async def test_write_only_fields_do_not_break_typed_objects() -> None:
    class Hiding(InMemoryTarget):
        def _record(self, key):
            record = super()._record(key)
            record.data.pop("password", None)
            return record

    @dataclass
    class Service:
        name: str
        password: str
        tags: list[str] = field(default_factory=list)
        id: str = server_field()

    spec = obj(
        "s", lambda ctx: Service("s", "pw"), create_only_fields=("password",)
    )
    report = await assert_idempotent(Engine(Hiding()), Recipe(name="r", objects=(spec,)))
    assert report.objects["s"].value == Service("s", "pw", [], "s-1")


# --- Leaks ----------------------------------------------------------------


async def test_secrets_added_by_hooks_and_escaped_in_errors() -> None:
    import json

    class Rejecting(InMemoryTarget):
        async def create(self, object_type, payload):
            raise RuntimeError(f"{payload} {json.dumps(payload)}")

    secret = 'line one\nline "two"'
    report = await run(
        Rejecting(),
        obj("k", sensitive_fields=("pem",)),
        hooks=Hooks(before_mutation=lambda ctx, spec, p: {**p, "pem": secret}),
    )
    assert "line" not in report.errors[0].message


def test_reserved_names_in_recipe_classes() -> None:
    with pytest.raises(RecipeError, match="reserved"):

        class Bad(RecipeClass):
            hooks: str = input_param()


async def test_input_named_version(target) -> None:
    class Versioned(RecipeClass):
        version: str = input_param()

    report = await Engine(target).run(Versioned, {"version": "1"})
    assert report.ok and report.recipe_version is None
