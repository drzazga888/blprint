from __future__ import annotations

import asyncio
import dataclasses
import json
from datetime import date
from decimal import Decimal

import pytest

from blprint import (
    Action,
    Computed,
    Engine,
    ExecutionError,
    ExecutionMode,
    Hooks,
    InMemoryTarget,
    ObjectSpec,
    Recipe,
    Ref,
    RunError,
    RunReport,
    RunStatus,
    Stage,
    Validation,
    ValidationError,
)


async def _run(recipe, inputs=None, target=None, **kwargs):
    return await Engine(target).run(recipe, inputs, **kwargs)


@pytest.fixture
def target() -> InMemoryTarget:
    return InMemoryTarget()


# --- Basic recipe flow -----------------------------------------------------


async def test_create_then_unchanged_then_update(target) -> None:
    async def normalized(ctx):
        await asyncio.sleep(0)
        return ctx.inputs["title"].strip()

    async def summary(ctx):
        return f"[{ctx['key']}] {ctx['normalized']}"

    recipe = Recipe(
        name="issues",
        computed=(
            Computed(
                "key",
                lambda ctx: f"{ctx.inputs['project']}-{ctx.inputs['id']}",
            ),
            Computed("normalized", normalized),
            Computed("summary", summary, deps=("normalized", "key")),
        ),
        validations=(
            Validation(
                "title-not-empty",
                lambda ctx: bool(ctx.inputs["title"].strip()),
                message="Title must not be empty",
            ),
        ),
        objects=(
            ObjectSpec(
                key="issue",
                object_type="issue",
                fields={
                    "key": Ref("key"),
                    "summary": "${summary}",
                    "project": Ref("inputs.project"),
                },
                lookup_fields=("key",),
            ),
        ),
    )

    inputs = {"project": "PRJ", "id": "1", "title": "  First  "}
    report = await _run(recipe, inputs, target)
    assert report.ok, report.errors
    assert report.status == RunStatus.OK
    assert report.stage == Stage.DONE
    result = report.objects["issue"]
    assert result.action == Action.CREATED
    assert result.payload["summary"] == "[PRJ-1] First"
    assert result.external_id is not None
    assert target.call_count("create") == 1

    # Same inputs -> lookup finds object, diff empty -> no update.
    report2 = await _run(recipe, inputs, target)
    assert report2.ok, report2.errors
    assert report2.objects["issue"].action == Action.UNCHANGED
    assert report2.objects["issue"].external_id == result.external_id
    assert target.call_count("create") == 1
    assert target.call_count("update") == 0

    # Changed title -> update with changed summary, same object id.
    changed = {**inputs, "title": "Second"}
    report3 = await _run(recipe, changed, target)
    assert report3.ok, report3.errors
    updated = report3.objects["issue"]
    assert updated.action == Action.UPDATED
    assert updated.external_id == result.external_id
    assert set(updated.changes) == {"summary"}
    assert target.call_count("update") == 1
    assert (
        target.records("issue")[result.external_id]["summary"]
        == "[PRJ-1] Second"
    )


async def test_input_validation_errors() -> None:
    @dataclasses.dataclass
    class In:
        name: str

    recipe = Recipe(name="inputs", inputs_schema=In, objects=())
    cases = [
        ({}, "name"),
        ({"name": "x", "oops": 1}, "oops"),
        (["not", "a", "mapping"], "mapping"),
    ]
    for inputs, fragment in cases:
        report = await _run(recipe, inputs, mode=ExecutionMode.VALIDATE)
        assert not report.ok
        assert report.errors[0].code == "input_invalid"
        assert report.errors[0].stage == Stage.INPUTS
        assert fragment in report.errors[0].message


async def test_dataclass_and_callable_input_schemas() -> None:
    @dataclasses.dataclass
    class In:
        name: str

    seen = []

    async def computed(ctx):
        seen.append(ctx.inputs.name)
        return ctx.inputs.name.upper()

    recipe = Recipe(
        name="dataclass",
        inputs_schema=In,
        computed=(Computed("upper", computed),),
    )
    report = await _run(recipe, {"name": "abc"}, mode=ExecutionMode.VALIDATE)
    assert report.ok, report.errors
    assert seen == ["abc"]

    def callable_schema(data):
        if "x" not in data:
            raise ValueError("x is required")
        return {"x": data["x"] * 2}

    recipe2 = Recipe(name="callable", inputs_schema=callable_schema)
    report2 = await _run(recipe2, {"x": 3}, mode=ExecutionMode.VALIDATE)
    assert report2.ok
    report3 = await _run(recipe2, {}, mode=ExecutionMode.VALIDATE)
    assert not report3.ok
    assert report3.errors[0].code == "input_invalid"
    assert "x is required" in report3.errors[0].message


# --- DAG and computed values ----------------------------------------------


async def test_object_ref_builds_dependency_and_resolves_id(target) -> None:
    recipe = Recipe(
        name="epic-task",
        computed=(Computed("project", lambda ctx: "PRJ"),),
        objects=(
            ObjectSpec(
                key="epic",
                object_type="epic",
                fields={"name": "Epic", "project": "${project}"},
                lookup_fields=("name",),
            ),
            ObjectSpec(
                key="task",
                object_type="task",
                fields={
                    "name": "Task",
                    "epic": Ref("objects.epic.id"),
                    "label": "epic:${objects.epic.id}",
                },
                lookup_fields=("name",),
            ),
        ),
    )
    report = await _run(recipe, {}, target)
    assert report.ok, report.errors
    epic_id = report.object_ids["epic"]
    records = target.records("task")
    assert len(records) == 1
    task_data = next(iter(records.values()))
    assert task_data["epic"] == epic_id
    assert task_data["label"] == f"epic:{epic_id}"


async def test_template_creates_computed_dependency() -> None:
    async def slow(ctx):
        await asyncio.sleep(0.01)
        return "BASE"

    async def unused(ctx):
        return None

    recipe = Recipe(
        name="templates",
        computed=(
            Computed("base", slow),
            Computed("unused", unused),
        ),
        objects=(
            ObjectSpec(
                key="obj",
                object_type="o",
                fields={"value": "prefix-${base}"},
                lookup_fields=("value",),
            ),
        ),
    )
    report = await _run(recipe, {}, InMemoryTarget())
    assert report.ok, report.errors
    assert report.objects["obj"].payload["value"] == "prefix-BASE"


async def test_independent_computed_run_in_parallel() -> None:
    ready = asyncio.Event()
    arrived = 0

    async def rendezvous():
        nonlocal arrived
        arrived += 1
        if arrived == 2:
            ready.set()
        await asyncio.wait_for(ready.wait(), timeout=2)

    async def node_a(ctx):
        await rendezvous()
        return "a"

    async def node_b(ctx):
        await rendezvous()
        return "b"

    recipe = Recipe(
        name="parallel",
        computed=(
            Computed("a", node_a),
            Computed("b", node_b),
            Computed("both", lambda ctx: f"{ctx['a']}{ctx['b']}", deps=("a", "b")),
        ),
    )
    report = await asyncio.wait_for(
        _run(recipe, {}, mode=ExecutionMode.VALIDATE), timeout=2
    )
    assert report.ok, report.errors


async def test_cycle_reported() -> None:
    recipe = Recipe(
        name="cycle",
        computed=(
            Computed("a", lambda ctx: 1, deps=("b",)),
            Computed("b", lambda ctx: 2, deps=("a",)),
        ),
    )
    report = await _run(recipe, {}, mode=ExecutionMode.VALIDATE)
    assert not report.ok
    assert report.errors[0].code == "cycle_detected"
    assert "computed:a" in report.errors[0].message


async def test_unknown_dependency_reported() -> None:
    recipe = Recipe(
        name="unknown",
        computed=(Computed("a", lambda ctx: 1, deps=("missing",)),),
    )
    report = await _run(recipe, {}, mode=ExecutionMode.VALIDATE)
    assert not report.ok
    assert report.errors[0].code == "dependency_error"


async def test_unknown_object_reference_reported() -> None:
    recipe = Recipe(
        name="bad-ref",
        objects=(
            ObjectSpec(
                key="o",
                object_type="o",
                fields={"bad": Ref("objects.other.name")},
            ),
        ),
    )
    report = await _run(recipe, {}, InMemoryTarget())
    assert not report.ok
    assert report.errors[0].code == "dependency_error"
    assert "unknown object 'other'" in report.errors[0].message


async def test_computed_cannot_depend_on_object() -> None:
    recipe = Recipe(
        name="bad-dep",
        computed=(
            Computed("x", lambda ctx: 1, deps=(Ref("objects.obj.id"),)),
        ),
        objects=(
            ObjectSpec(key="obj", object_type="o", fields={"name": "x"}),
        ),
    )
    report = await _run(recipe, {}, mode=ExecutionMode.VALIDATE)
    assert not report.ok
    assert report.errors[0].code == "dependency_error"
    assert "cannot depend on object" in report.errors[0].message


async def test_computed_failure_reported() -> None:
    async def boom(ctx):
        raise RuntimeError("kaboom")

    recipe = Recipe(name="boom", computed=(Computed("bad", boom),))
    report = await _run(recipe, {}, mode=ExecutionMode.VALIDATE)
    assert not report.ok
    assert report.errors[0].code == "computed_failed"
    assert report.errors[0].node == "bad"
    assert "kaboom" in report.errors[0].message


# --- Validations ----------------------------------------------------------


async def test_all_validation_errors_collected(target) -> None:
    def raises_validation(ctx):
        raise ValidationError("custom failure")

    recipe = Recipe(
        name="validations",
        validations=(
            Validation("false-val", lambda ctx: False, message="nope"),
            Validation("returns-str", lambda ctx: "bad value"),
            Validation("raises", raises_validation),
            Validation("ok", lambda ctx: True),
        ),
        objects=(
            ObjectSpec(
                key="o",
                object_type="o",
                fields={"name": "x"},
                lookup_fields=("name",),
            ),
        ),
    )
    report = await _run(recipe, {}, target)
    assert not report.ok
    assert len(report.errors) == 3
    assert all(err.code == "validation_failed" for err in report.errors)
    assert [err.message for err in report.errors] == [
        "nope",
        "bad value",
        "custom failure",
    ]
    assert report.stage == Stage.VALIDATIONS
    assert target.calls == []


async def test_on_error_hook_called() -> None:
    received = []
    recipe = Recipe(
        name="errors",
        validations=(Validation("fail", lambda ctx: False),),
        hooks=Hooks(on_error=lambda ctx, err: received.append(err.code)),
    )
    report = await _run(recipe, {}, mode=ExecutionMode.VALIDATE)
    assert not report.ok
    assert received == ["validation_failed"]


# --- Execution modes ------------------------------------------------------


def _mode_recipe() -> Recipe:
    return Recipe(
        name="modes",
        computed=(Computed("title", lambda ctx: ctx.inputs["title"]),),
        objects=(
            ObjectSpec(
                key="issue",
                object_type="issue",
                fields={
                    "key": Ref("inputs.key"),
                    "summary": Ref("title"),
                    "parent": Ref("objects.epic.id"),
                },
                lookup_fields=("key",),
            ),
            ObjectSpec(
                key="epic",
                object_type="epic",
                fields={"name": "Epic"},
                lookup_fields=("name",),
            ),
        ),
    )


async def test_validate_does_not_require_target() -> None:
    report = await _run(
        _mode_recipe(),
        {"key": "K", "title": "T"},
        mode=ExecutionMode.VALIDATE,
    )
    assert report.ok, report.errors
    assert report.objects == {}
    assert report.mode == ExecutionMode.VALIDATE


async def test_plan_reads_but_does_not_mutate(target) -> None:
    target.seed("issue", {"key": "K", "summary": "Old"})
    report = await _run(
        _mode_recipe(),
        {"key": "K", "title": "New"},
        target,
        mode=ExecutionMode.PLAN,
    )
    assert report.ok, report.errors
    assert target.call_count("create") == 0
    assert target.call_count("update") == 0
    assert target.call_count("lookup") > 0
    assert report.objects["epic"].action == Action.PLANNED_CREATE
    assert report.objects["epic"].external_id is None
    # Dependent object cannot be resolved without the planned epic id.
    assert report.objects["issue"].action == Action.BLOCKED
    assert report.objects["issue"].blocked_by == ("epic",)
    assert report.objects["issue"].payload is None
    assert "issue" not in report.object_ids
    assert "epic" not in report.object_ids


async def test_plan_planned_update(target) -> None:
    target.seed("issue", {"key": "K", "summary": "Old"})
    recipe = Recipe(
        name="plan-update",
        objects=(
            ObjectSpec(
                key="issue",
                object_type="issue",
                fields={"key": "K", "summary": "New"},
                lookup_fields=("key",),
            ),
        ),
    )
    report = await _run(recipe, {}, target, mode=ExecutionMode.PLAN)
    assert report.ok, report.errors
    assert report.objects["issue"].action == Action.PLANNED_UPDATE
    assert report.objects["issue"].external_id is not None
    assert "summary" in report.objects["issue"].changes
    assert target.call_count("update") == 0


async def test_plan_new_object(target) -> None:
    recipe = Recipe(
        name="plan-new",
        objects=(
            ObjectSpec(
                key="o",
                object_type="o",
                fields={"name": "x"},
                lookup_fields=("name",),
            ),
        ),
    )
    report = await _run(recipe, {}, target, mode=ExecutionMode.PLAN)
    assert report.ok, report.errors
    assert report.objects["o"].action == Action.PLANNED_CREATE
    assert target.call_count("create") == 0
    assert target.call_count("update") == 0


async def test_plan_requires_target() -> None:
    report = await _run(
        _mode_recipe(),
        {"key": "K", "title": "T"},
        mode=ExecutionMode.PLAN,
    )
    assert not report.ok
    assert report.errors[0].code == "target_missing"


async def test_plan_collects_independent_object_errors(target) -> None:
    recipe = Recipe(
        name="plan-errors",
        objects=(
            ObjectSpec(
                key="a",
                object_type="o",
                fields={"name": Ref("inputs.missing_a")},
            ),
            ObjectSpec(
                key="b",
                object_type="o",
                fields={"name": Ref("inputs.missing_b")},
            ),
        ),
    )
    report = await _run(recipe, {}, target, mode=ExecutionMode.PLAN)
    assert not report.ok
    assert [error.node for error in report.errors] == ["a", "b"]
    assert all(
        error.code == "resolution_failed" for error in report.errors
    )
    assert target.call_count("create") == 0
    assert target.call_count("update") == 0


async def test_apply_preflight_blocks_all_writes_on_object_error(target) -> None:
    recipe = Recipe(
        name="preflight-error",
        objects=(
            ObjectSpec(
                key="good",
                object_type="good",
                fields={"name": "x"},
            ),
            ObjectSpec(
                key="bad",
                object_type="bad",
                fields={"name": Ref("inputs.missing")},
            ),
        ),
    )
    report = await _run(recipe, {}, target)
    assert not report.ok
    assert report.status == RunStatus.FAILED
    assert report.stage == Stage.OBJECTS
    assert len(report.errors) == 1
    assert report.errors[0].code == "resolution_failed"
    assert report.errors[0].node == "bad"
    assert target.call_count("create") == 0
    assert target.call_count("update") == 0
    assert report.objects == {}


async def test_apply_preflight_collects_independent_object_errors(target) -> None:
    recipe = Recipe(
        name="preflight-many",
        objects=(
            ObjectSpec(
                key="a",
                object_type="o",
                fields={"name": Ref("inputs.missing_a")},
            ),
            ObjectSpec(
                key="b",
                object_type="o",
                fields={"name": Ref("inputs.missing_b")},
            ),
        ),
    )
    report = await _run(recipe, {}, target)
    assert not report.ok
    assert [error.node for error in report.errors] == ["a", "b"]
    assert target.call_count("create") == 0


async def test_apply_preflight_hook_failure_prevents_all_writes(target) -> None:
    calls: list[str] = []

    def before_mutation(ctx, spec, payload):
        calls.append(spec.key)
        if spec.key == "second":
            raise ValueError("rejected by policy")

    recipe = Recipe(
        name="preflight-hook",
        objects=(
            ObjectSpec(key="first", object_type="o", fields={"name": "1"}),
            ObjectSpec(key="second", object_type="o", fields={"name": "2"}),
        ),
        hooks=Hooks(before_mutation=before_mutation),
    )
    report = await _run(recipe, {}, target)
    assert not report.ok
    assert report.errors[0].code == "hook_error"
    assert report.errors[0].node == "second"
    assert "rejected by policy" in report.errors[0].message
    assert set(calls) == {"first", "second"}
    assert target.call_count("create") == 0
    assert target.call_count("update") == 0


async def test_apply_preflight_checks_placeholder_dependent_payload(
    target,
) -> None:
    recipe = Recipe(
        name="preflight-placeholder",
        objects=(
            ObjectSpec(
                key="parent",
                object_type="parent",
                fields={"name": "Parent"},
                lookup_fields=("name",),
            ),
            ObjectSpec(
                key="child",
                object_type="child",
                fields={
                    "name": "Child",
                    "parent": Ref("objects.parent.id"),
                    "broken": Ref("inputs.missing"),
                },
                lookup_fields=("name",),
            ),
        ),
    )
    report = await _run(recipe, {}, target)
    assert not report.ok
    assert report.errors[0].node == "child"
    assert report.errors[0].code == "resolution_failed"
    assert target.call_count("create") == 0
    assert report.objects == {}


async def test_apply_preflight_defers_dependent_hook_to_real_id(target) -> None:
    seen: list[str] = []

    def before_mutation(ctx, spec, payload):
        if spec.key == "task":
            seen.append(payload["epic"])

    recipe = Recipe(
        name="preflight-deferred-hook",
        objects=(
            ObjectSpec(
                key="epic",
                object_type="epic",
                fields={"name": "Epic"},
                lookup_fields=("name",),
            ),
            ObjectSpec(
                key="task",
                object_type="task",
                fields={"name": "Task", "epic": Ref("objects.epic.id")},
                lookup_fields=("name",),
            ),
        ),
        hooks=Hooks(before_mutation=before_mutation),
    )
    report = await _run(recipe, {}, target)
    assert report.ok, report.errors
    epic_id = report.object_ids["epic"]
    assert seen == [epic_id]
    task_data = next(iter(target.records("task").values()))
    assert task_data["epic"] == epic_id


async def test_apply_preflight_reuses_discovery_reads(target) -> None:
    target.seed("issue", {"key": "K", "summary": "Old"})
    recipe = Recipe(
        name="preflight-reuse",
        objects=(
            ObjectSpec(
                key="issue",
                object_type="issue",
                fields={"key": "K", "summary": "New"},
                lookup_fields=("key",),
            ),
        ),
    )
    report = await _run(recipe, {}, target)
    assert report.ok, report.errors
    assert report.objects["issue"].action == Action.UPDATED
    assert target.call_count("lookup") == 1
    assert target.call_count("get_current") == 0
    assert target.call_count("update") == 1


# --- Diffing --------------------------------------------------------------


async def test_normalize_and_compare_fields(target) -> None:
    target.seed(
        "issue",
        {
            "key": "K",
            "summary": "Hello ",
            "status": "open",
            "extra": "keep-me",
        },
    )

    def norm(data):
        out = dict(data)
        if isinstance(out.get("summary"), str):
            out["summary"] = out["summary"].strip()
        if isinstance(out.get("status"), str):
            out["status"] = out["status"].lower()
        return out

    recipe = Recipe(
        name="diff",
        objects=(
            ObjectSpec(
                key="issue",
                object_type="issue",
                fields={"key": "K", "summary": "Hello", "status": "OPEN"},
                lookup_fields=("key",),
                normalize=norm,
            ),
        ),
    )
    report = await _run(recipe, {}, target)
    assert report.ok, report.errors
    assert report.objects["issue"].action == Action.UNCHANGED
    assert target.call_count("update") == 0

    # compare_fields excludes status from comparison.
    recipe_compare = Recipe(
        name="diff-compare",
        objects=(
            ObjectSpec(
                key="issue",
                object_type="issue",
                fields={"key": "K", "summary": "Hello", "status": "closed"},
                lookup_fields=("key",),
                normalize=norm,
                compare_fields=("summary",),
            ),
        ),
    )
    report3 = await _run(recipe_compare, {}, target)
    assert report3.objects["issue"].action == Action.UNCHANGED


async def test_partial_update_payload_only_changed_fields(target) -> None:
    external_id = target.seed(
        "issue",
        {"key": "K", "summary": "Old", "status": "open", "extra": "x"},
    )
    recipe = Recipe(
        name="partial",
        objects=(
            ObjectSpec(
                key="issue",
                object_type="issue",
                fields={"key": "K", "summary": "New", "status": "open"},
                lookup_fields=("key",),
                update_payload="changes",
                compare_fields=("summary",),
            ),
        ),
    )
    report = await _run(recipe, {}, target)
    assert report.ok, report.errors
    result = report.objects["issue"]
    assert result.action == Action.UPDATED
    assert result.changes["summary"].before == "Old"
    assert result.changes["summary"].after == "New"
    update_calls = [call for call in target.calls if call[0] == "update"]
    assert len(update_calls) == 1
    assert update_calls[0][2] == {"summary": "New"}
    records = target.records("issue")
    assert records[external_id]["summary"] == "New"
    assert records[external_id]["status"] == "open"
    assert records[external_id]["extra"] == "x"


# --- Reports and resume ---------------------------------------------------


class FlakyTarget(InMemoryTarget):
    def __init__(self) -> None:
        super().__init__()
        self.fail_type: str | None = "task"

    async def create(self, object_type, payload):
        if object_type == self.fail_type:
            raise ConnectionError("temporary failure")
        return await super().create(object_type, payload)


def _resume_recipe() -> Recipe:
    return Recipe(
        name="resume",
        objects=(
            ObjectSpec(
                key="epic",
                object_type="epic",
                fields={"name": "Epic"},
                lookup_fields=("name",),
            ),
            ObjectSpec(
                key="task",
                object_type="task",
                fields={"name": "Task", "epic": Ref("objects.epic.id")},
                lookup_fields=("name",),
            ),
        ),
    )


async def test_abort_returns_partial_report_and_resume_upserts() -> None:
    flaky = FlakyTarget()
    report = await _run(_resume_recipe(), {}, flaky)
    assert not report.ok
    assert report.errors[0].code == "target_error"
    assert report.errors[0].node == "task"
    assert report.errors[0].stage == Stage.OBJECTS
    assert "epic" in report.objects
    assert report.objects["epic"].action == Action.CREATED
    epic_id = report.object_ids["epic"]
    assert "task" not in report.objects
    assert flaky.call_count("create") == 1

    # Resume using serialized previous report: epic unchanged, task created.
    flaky.fail_type = None
    previous = RunReport.from_dict(report.to_dict())
    report2 = await _run(
        _resume_recipe(), {}, flaky, previous_report=previous
    )
    assert report2.ok, report2.errors
    assert report2.objects["epic"].action == Action.UNCHANGED
    assert report2.objects["epic"].external_id == epic_id
    assert report2.objects["task"].action == Action.CREATED
    task_data = next(iter(flaky.records("task").values()))
    assert task_data["epic"] == epic_id
    assert flaky.call_count("create") == 2  # epic + task total
    assert len(flaky.records("epic")) == 1
    assert len(flaky.records("task")) == 1


async def test_resume_uses_known_id_for_update(target) -> None:
    report = await _run(
        Recipe(
            name="update-resume",
            objects=(
                ObjectSpec(
                    key="epic",
                    object_type="epic",
                    fields={"name": "Epic"},
                    lookup_fields=("name",),
                ),
            ),
        ),
        {},
        target,
    )
    assert report.ok
    epic_id = report.object_ids["epic"]

    recipe2 = Recipe(
        name="update-resume",
        computed=(Computed("n", lambda ctx: "Renamed"),),
        objects=(
            ObjectSpec(
                key="epic",
                object_type="epic",
                fields={"name": Ref("n")},
                # Deliberately no lookup; known id from previous report.
            ),
        ),
    )
    report2 = await _run(recipe2, {}, target, previous_report=report.to_dict())
    assert report2.ok, report2.errors
    assert report2.objects["epic"].action == Action.UPDATED
    assert report2.objects["epic"].external_id == epic_id
    assert target.records("epic")[epic_id]["name"] == "Renamed"
    assert target.call_count("get_current") == 1


async def test_resume_known_id_missing_falls_back_to_lookup(target) -> None:
    description = lambda: Recipe(
        name="missing-id",
        objects=(
            ObjectSpec(
                key="epic",
                object_type="epic",
                fields={"name": "Epic"},
                lookup_fields=("name",),
            ),
        ),
    )
    report = await _run(description(), {}, target)
    assert report.ok
    target.clear()
    report2 = await _run(description(), {}, target, previous_report=report)
    assert report2.ok
    assert report2.objects["epic"].action == Action.CREATED


# --- Hooks ----------------------------------------------------------------


async def test_hooks_wrap_run_and_mutation(target) -> None:
    events: list[str] = []

    def before_run(ctx):
        events.append("before_run")

    async def after_run(ctx, report):
        events.append("after_run")

    def before_mutation(ctx, spec, payload):
        events.append(f"before:{spec.key}")
        payload["tagged"] = True
        return payload

    def after_mutation(ctx, spec, result):
        events.append(f"after:{result.action.value}")

    recipe = Recipe(
        name="hooks",
        objects=(
            ObjectSpec(
                key="o",
                object_type="o",
                fields={"name": "x"},
                lookup_fields=("name",),
            ),
        ),
        hooks=Hooks(
            before_run=before_run,
            after_run=after_run,
            before_mutation=before_mutation,
            after_mutation=after_mutation,
        ),
    )
    report = await _run(recipe, {}, target)
    assert report.ok, report.errors
    assert report.objects["o"].payload["tagged"] is True
    record = next(iter(target.records("o").values()))
    assert record["tagged"] is True
    assert events == ["before_run", "before:o", "after:created", "after_run"]


async def test_hook_failure_is_reported(target) -> None:
    def before_mutation(ctx, spec, payload):
        raise ValueError("policy rejected")

    recipe = Recipe(
        name="hook-fail",
        objects=(
            ObjectSpec(
                key="o",
                object_type="o",
                fields={"name": "x"},
                lookup_fields=("name",),
            ),
        ),
        hooks=Hooks(before_mutation=before_mutation),
    )
    report = await _run(recipe, {}, target)
    assert not report.ok
    assert report.errors[0].code == "hook_error"
    assert "policy rejected" in report.errors[0].message
    assert target.call_count("create") == 0


async def test_after_mutation_failure_is_non_fatal_warning(target) -> None:
    calls = []

    def after_mutation(ctx, spec, result):
        calls.append(spec.key)
        if spec.key == "o1":
            raise RuntimeError("post-hook failed")

    recipe = Recipe(
        name="after-fail",
        objects=(
            ObjectSpec(key="o1", object_type="o1", fields={"name": "x"}),
            ObjectSpec(
                key="o2",
                object_type="o2",
                fields={"name": "y"},
                deps=("o1",),
            ),
        ),
        hooks=Hooks(after_mutation=after_mutation),
    )
    report = await _run(recipe, {}, target)
    assert report.ok, report.errors
    assert len(report.warnings) == 1
    assert report.warnings[0].code == "hook_error"
    assert report.warnings[0].node == "o1"
    assert calls == ["o1", "o2"]
    # Both mutations happened and are available for resume.
    assert set(report.object_ids) == {"o1", "o2"}
    assert report.objects["o1"].action == Action.CREATED
    assert report.objects["o2"].action == Action.CREATED


# --- Reports and errors ---------------------------------------------------


async def test_concurrent_inflight_mutation_drains_on_error() -> None:
    class SlowFailTarget(InMemoryTarget):
        def __init__(self) -> None:
            super().__init__()
            self.slow_started = asyncio.Event()

        async def create(self, object_type, payload):
            if object_type == "slow":
                self.slow_started.set()
                await asyncio.sleep(0.05)
                return await super().create(object_type, payload)
            if object_type == "fast":
                await self.slow_started.wait()
                raise RuntimeError("fast failed")
            return await super().create(object_type, payload)

    target = SlowFailTarget()
    recipe = Recipe(
        name="drain",
        objects=(
            ObjectSpec(key="slow", object_type="slow", fields={"name": "s"}),
            ObjectSpec(key="fast", object_type="fast", fields={"name": "f"}),
        ),
    )
    report = await _run(recipe, {}, target)
    assert not report.ok
    assert report.errors[0].node == "fast"
    # In-flight slow mutation completed and is recorded for resume.
    assert report.objects["slow"].action == Action.CREATED
    assert "slow" in report.object_ids
    assert len(target.records("slow")) == 1


async def test_report_serialization_is_json_safe(target) -> None:
    target.seed("doc", {"key": "K"})
    recipe = Recipe(
        name="json-safe",
        objects=(
            ObjectSpec(
                key="doc",
                object_type="doc",
                fields={
                    "key": "K",
                    "when": date(2026, 1, 2),
                    "amount": Decimal("1.50"),
                },
                lookup_fields=("key",),
            ),
        ),
    )
    report = await _run(recipe, {}, target)
    assert report.ok, report.errors

    compact = report.to_dict()
    assert "payload" not in compact["objects"]["doc"]
    assert "current" not in compact["objects"]["doc"]
    json.dumps(compact)
    assert compact["objects"]["doc"]["changes"]["when"]["after"] == "2026-01-02"

    with_payload = report.to_dict(include_payload=True, include_current=True)
    json.dumps(with_payload)
    assert with_payload["objects"]["doc"]["payload"]["amount"] == "1.50"


async def test_report_serialization_roundtrip(target) -> None:
    target.seed("issue", {"key": "K", "summary": "Old"})
    recipe = Recipe(
        name="report",
        objects=(
            ObjectSpec(
                key="issue",
                object_type="issue",
                fields={"key": "K", "summary": "New"},
                lookup_fields=("key",),
            ),
        ),
    )
    report = await _run(recipe, {}, target)
    assert report.ok
    restored = RunReport.from_dict(report.to_dict())
    assert restored.recipe == report.recipe
    assert restored.mode == report.mode
    assert restored.status == report.status
    assert restored.stage == report.stage
    assert restored.objects["issue"].action == Action.UPDATED
    assert restored.objects["issue"].changes["summary"].before == "Old"
    assert restored.object_ids == report.object_ids


async def test_failed_report_serialization() -> None:
    recipe = Recipe(
        name="failed-report",
        validations=(Validation("fail", lambda ctx: False),),
    )
    report = await _run(recipe, {}, mode=ExecutionMode.VALIDATE)
    restored = RunReport.from_dict(report.to_dict())
    assert not restored.ok
    assert restored.errors[0].code == "validation_failed"
    assert restored.errors[0].stage == Stage.VALIDATIONS


def test_report_raise_for_error() -> None:
    report = RunReport(
        recipe="r",
        status=RunStatus.FAILED,
        errors=[RunError(code="x", message="boom")],
    )
    with pytest.raises(ExecutionError):
        report.raise_for_error()


async def test_target_errors_are_wrapped() -> None:
    class BrokenTarget(InMemoryTarget):
        async def lookup(self, object_type, match):
            raise RuntimeError("network down")

    recipe = Recipe(
        name="broken",
        objects=(
            ObjectSpec(
                key="o",
                object_type="o",
                fields={"name": "x"},
                lookup_fields=("name",),
            ),
        ),
    )
    report = await _run(recipe, {}, BrokenTarget())
    assert not report.ok
    assert report.errors[0].code == "target_error"
    assert "network down" in report.errors[0].message
    assert report.errors[0].details["operation"] == "lookup"


async def test_after_run_hook_failure_is_non_fatal_warning() -> None:
    def after_run(ctx, report):
        raise RuntimeError("cleanup failed")

    recipe = Recipe(
        name="after-run",
        hooks=Hooks(after_run=after_run),
    )
    report = await _run(recipe, {}, mode=ExecutionMode.VALIDATE)
    assert report.ok, report.errors
    assert report.stage == Stage.DONE
    assert len(report.warnings) == 1
    assert report.warnings[0].code == "hook_error"
    assert report.warnings[0].stage == Stage.HOOKS
    restored = RunReport.from_dict(report.to_dict())
    assert len(restored.warnings) == 1
