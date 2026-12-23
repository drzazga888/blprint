from __future__ import annotations

import asyncio
import dataclasses
import unittest
from typing import TypedDict

from blprint import (
    Action,
    Computed,
    Engine,
    ExecutionMode,
    Hooks,
    InMemoryTarget,
    ObjectSpec,
    Phase,
    Recipe,
    Ref,
    RunReport,
    RunStatus,
    TargetRecord,
    Validation,
    ValidationError,
)


class IssueInputs(TypedDict):
    project: str
    id: str
    title: str


async def _run(recipe, inputs=None, target=None, **kwargs):
    return await Engine(target).run(recipe, inputs, **kwargs)


class BasicTests(unittest.IsolatedAsyncioTestCase):
    async def test_create_then_unchanged_then_update(self) -> None:
        upstream = InMemoryTarget()

        async def normalized(ctx):
            await asyncio.sleep(0)
            return ctx.inputs["title"].strip()

        async def summary(ctx):
            return f"[{ctx['key']}] {ctx['normalized']}"

        recipe = Recipe(
            name="issues",
            inputs_schema=IssueInputs,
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
        report = await _run(recipe, inputs, upstream)
        self.assertTrue(report.ok, report.errors)
        self.assertEqual(report.status, RunStatus.OK)
        self.assertEqual(report.phase, Phase.DONE)
        result = report.objects["issue"]
        self.assertEqual(result.action, Action.CREATED)
        self.assertEqual(result.payload["summary"], "[PRJ-1] First")
        self.assertIsNotNone(result.external_id)
        self.assertEqual(upstream.call_count("create"), 1)

        # Same inputs -> lookup finds object, diff empty -> no update.
        report2 = await _run(recipe, inputs, upstream)
        self.assertTrue(report2.ok, report2.errors)
        self.assertEqual(report2.objects["issue"].action, Action.UNCHANGED)
        self.assertEqual(
            report2.objects["issue"].external_id, result.external_id
        )
        self.assertEqual(upstream.call_count("create"), 1)
        self.assertEqual(upstream.call_count("update"), 0)

        # Changed title -> update with changed summary, same object id.
        changed = {**inputs, "title": "Second"}
        report3 = await _run(recipe, changed, upstream)
        self.assertTrue(report3.ok, report3.errors)
        updated = report3.objects["issue"]
        self.assertEqual(updated.action, Action.UPDATED)
        self.assertEqual(updated.external_id, result.external_id)
        self.assertEqual(set(updated.changes), {"summary"})
        self.assertEqual(upstream.call_count("update"), 1)
        self.assertEqual(
            upstream.records("issue")[result.external_id]["summary"],
            "[PRJ-1] Second",
        )

    async def test_typed_dict_input_validation(self) -> None:
        recipe = Recipe(
            name="inputs",
            inputs_schema=IssueInputs,
            objects=(),
        )
        missing = await _run(recipe, {"project": "P"}, mode=ExecutionMode.VALIDATE)
        self.assertFalse(missing.ok)
        self.assertEqual(missing.errors[0].code, "input_invalid")
        self.assertIn("title", missing.errors[0].message)

        wrong_type = await _run(
            recipe,
            {"project": "P", "id": "1", "title": 123},
            mode=ExecutionMode.VALIDATE,
        )
        self.assertFalse(wrong_type.ok)
        self.assertEqual(wrong_type.errors[0].code, "input_invalid")

        extra = await _run(
            recipe,
            {"project": "P", "id": "1", "title": "x", "oops": 1},
            mode=ExecutionMode.VALIDATE,
        )
        self.assertFalse(extra.ok)
        self.assertIn("Unexpected input", extra.errors[0].message)

    async def test_dataclass_and_callable_input_schemas(self) -> None:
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
        self.assertTrue(report.ok, report.errors)
        self.assertEqual(seen, ["abc"])

        def callable_schema(data):
            if "x" not in data:
                raise ValueError("x is required")
            return {"x": data["x"] * 2}

        recipe2 = Recipe(name="callable", inputs_schema=callable_schema)
        report2 = await _run(recipe2, {"x": 3}, mode=ExecutionMode.VALIDATE)
        self.assertTrue(report2.ok)
        report3 = await _run(recipe2, {}, mode=ExecutionMode.VALIDATE)
        self.assertFalse(report3.ok)
        self.assertEqual(report3.errors[0].code, "input_invalid")
        self.assertIn("x is required", report3.errors[0].message)


class DagTests(unittest.IsolatedAsyncioTestCase):
    async def test_object_ref_builds_dependency_and_resolves_id(self) -> None:
        target = InMemoryTarget()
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
        self.assertTrue(report.ok, report.errors)
        epic_id = report.object_ids["epic"]
        task = target.records("task")
        self.assertEqual(len(task), 1)
        task_data = next(iter(task.values()))
        self.assertEqual(task_data["epic"], epic_id)
        self.assertEqual(task_data["label"], f"epic:{epic_id}")

    async def test_template_creates_computed_dependency(self) -> None:
        order: list[str] = []

        async def slow(ctx):
            await asyncio.sleep(0.01)
            order.append("base")
            return "BASE"

        async def uses_template(ctx):
            return None

        recipe = Recipe(
            name="templates",
            computed=(
                Computed("base", slow),
                Computed("unused", uses_template),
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
        target = InMemoryTarget()
        report = await _run(recipe, {}, target)
        self.assertTrue(report.ok, report.errors)
        self.assertEqual(report.objects["obj"].payload["value"], "prefix-BASE")

    async def test_independent_computed_run_in_parallel(self) -> None:
        barrier = asyncio.Barrier(2)

        async def node_a(ctx):
            await barrier.wait()
            return "a"

        async def node_b(ctx):
            await barrier.wait()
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
        self.assertTrue(report.ok, report.errors)

    async def test_cycle_reported(self) -> None:
        recipe = Recipe(
            name="cycle",
            computed=(
                Computed("a", lambda ctx: 1, deps=("b",)),
                Computed("b", lambda ctx: 2, deps=("a",)),
            ),
        )
        report = await _run(recipe, {}, mode=ExecutionMode.VALIDATE)
        self.assertFalse(report.ok)
        self.assertEqual(report.errors[0].code, "cycle_detected")
        self.assertIn("computed:a", report.errors[0].message)

    async def test_unknown_dependency_reported(self) -> None:
        recipe = Recipe(
            name="unknown",
            computed=(Computed("a", lambda ctx: 1, deps=("missing",)),),
        )
        report = await _run(recipe, {}, mode=ExecutionMode.VALIDATE)
        self.assertFalse(report.ok)
        self.assertEqual(report.errors[0].code, "dependency_error")

    async def test_computed_cannot_depend_on_object(self) -> None:
        recipe = Recipe(
            name="bad-dep",
            computed=(
                Computed(
                    "x",
                    lambda ctx: 1,
                    deps=(Ref("objects.obj.id"),),
                ),
            ),
            objects=(
                ObjectSpec(
                    key="obj", object_type="o", fields={"name": "x"}
                ),
            ),
        )
        report = await _run(recipe, {}, mode=ExecutionMode.VALIDATE)
        self.assertFalse(report.ok)
        self.assertEqual(report.errors[0].code, "dependency_error")
        self.assertIn("cannot depend on object", report.errors[0].message)

    async def test_computed_failure_reported(self) -> None:
        async def boom(ctx):
            raise RuntimeError("kaboom")

        recipe = Recipe(
            name="boom",
            computed=(Computed("bad", boom),),
        )
        report = await _run(recipe, {}, mode=ExecutionMode.VALIDATE)
        self.assertFalse(report.ok)
        self.assertEqual(report.errors[0].code, "computed_failed")
        self.assertEqual(report.errors[0].node, "bad")
        self.assertIn("kaboom", report.errors[0].message)


class ValidationTests(unittest.IsolatedAsyncioTestCase):
    async def test_all_validation_errors_collected(self) -> None:
        calls = []
        recipe = Recipe(
            name="validations",
            validations=(
                Validation("false-val", lambda ctx: False, message="nope"),
                Validation("returns-str", lambda ctx: "bad value"),
                Validation(
                    "raises",
                    lambda ctx: (_ for _ in ()).throw(
                        ValidationError("custom failure")
                    ),
                ),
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
        target = InMemoryTarget()
        report = await _run(recipe, {}, target)
        self.assertFalse(report.ok)
        self.assertEqual(len(report.errors), 3)
        self.assertTrue(
            all(err.code == "validation_failed" for err in report.errors)
        )
        self.assertEqual(
            [err.message for err in report.errors],
            ["nope", "bad value", "custom failure"],
        )
        self.assertEqual(report.phase, Phase.VALIDATIONS)
        self.assertEqual(target.calls, [])
        self.assertFalse(any(calls))

    async def test_validation_unknown_dep_reported(self) -> None:
        recipe = Recipe(
            name="bad-validation-dep",
            validations=(
                Validation(
                    "v", lambda ctx: True, deps=("missing",)
                ),
            ),
        )
        report = await _run(recipe, {}, mode=ExecutionMode.VALIDATE)
        self.assertFalse(report.ok)
        self.assertEqual(report.errors[0].code, "dependency_error")

    async def test_on_error_hook_called(self) -> None:
        received = []
        recipe = Recipe(
            name="errors",
            validations=(Validation("fail", lambda ctx: False),),
            hooks=Hooks(on_error=lambda ctx, err: received.append(err.code)),
        )
        report = await _run(recipe, {}, mode=ExecutionMode.VALIDATE)
        self.assertFalse(report.ok)
        self.assertEqual(received, ["validation_failed"])


class ModeTests(unittest.IsolatedAsyncioTestCase):
    def _recipe(self):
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

    async def test_validate_does_not_require_target(self) -> None:
        report = await _run(
            self._recipe(),
            {"key": "K", "title": "T"},
            mode=ExecutionMode.VALIDATE,
        )
        self.assertTrue(report.ok, report.errors)
        self.assertEqual(report.objects, {})
        self.assertEqual(report.mode, ExecutionMode.VALIDATE)

    async def test_prevalidate_reads_but_does_not_mutate(self) -> None:
        target = InMemoryTarget()
        target.seed("issue", {"key": "K", "summary": "Old"})
        report = await _run(
            self._recipe(),
            {"key": "K", "title": "New"},
            target,
            mode=ExecutionMode.PREVALIDATE,
        )
        self.assertTrue(report.ok, report.errors)
        self.assertEqual(target.call_count("create"), 0)
        self.assertEqual(target.call_count("update"), 0)
        self.assertGreater(target.call_count("lookup"), 0)
        self.assertEqual(
            report.objects["issue"].action, Action.PLANNED_UPDATE
        )
        self.assertEqual(
            report.objects["epic"].action, Action.PLANNED_CREATE
        )
        self.assertIsNone(report.objects["epic"].external_id)
        # Dependent planned-create payload has unresolved id as None.
        self.assertIsNone(report.objects["issue"].payload["parent"])
        self.assertIn("issue", report.object_ids)
        self.assertNotIn("epic", report.object_ids)

    async def test_prevalidate_new_object(self) -> None:
        target = InMemoryTarget()
        report = await _run(
            self._recipe(),
            {"key": "K", "title": "T"},
            target,
            mode=ExecutionMode.PREVALIDATE,
        )
        self.assertTrue(report.ok, report.errors)
        self.assertEqual(
            report.objects["issue"].action, Action.PLANNED_CREATE
        )
        self.assertEqual(target.call_count("create"), 0)
        self.assertEqual(target.call_count("update"), 0)

    async def test_prevalidate_requires_target(self) -> None:
        report = await _run(
            self._recipe(),
            {"key": "K", "title": "T"},
            mode=ExecutionMode.PREVALIDATE,
        )
        self.assertFalse(report.ok)
        self.assertEqual(report.errors[0].code, "target_missing")


class DiffTests(unittest.IsolatedAsyncioTestCase):
    async def test_normalize_compare_and_ignore(self) -> None:
        target = InMemoryTarget()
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
                    fields={
                        "key": "K",
                        "summary": "Hello",
                        "status": "OPEN",
                    },
                    lookup_fields=("key",),
                    normalize=norm,
                ),
            ),
        )
        report = await _run(recipe, {}, target)
        self.assertTrue(report.ok, report.errors)
        self.assertEqual(report.objects["issue"].action, Action.UNCHANGED)
        self.assertEqual(target.call_count("update"), 0)

        # ignore_fields excludes status from comparison.
        recipe_ignore = Recipe(
            name="diff-ignore",
            objects=(
                ObjectSpec(
                    key="issue",
                    object_type="issue",
                    fields={
                        "key": "K",
                        "summary": "Hello",
                        "status": "closed",
                    },
                    lookup_fields=("key",),
                    normalize=norm,
                    ignore_fields=("status",),
                    update_payload="changes",
                ),
            ),
        )
        report2 = await _run(recipe_ignore, {}, target)
        self.assertEqual(report2.objects["issue"].action, Action.UNCHANGED)

        # compare_fields excludes status explicitly.
        recipe_compare = Recipe(
            name="diff-compare",
            objects=(
                ObjectSpec(
                    key="issue",
                    object_type="issue",
                    fields={
                        "key": "K",
                        "summary": "Hello",
                        "status": "closed",
                    },
                    lookup_fields=("key",),
                    normalize=norm,
                    compare_fields=("summary",),
                ),
            ),
        )
        report3 = await _run(recipe_compare, {}, target)
        self.assertEqual(report3.objects["issue"].action, Action.UNCHANGED)

    async def test_partial_update_payload_only_changed_fields(self) -> None:
        target = InMemoryTarget()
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
                    fields={
                        "key": "K",
                        "summary": "New",
                        "status": "open",
                    },
                    lookup_fields=("key",),
                    update_payload="changes",
                    compare_fields=("summary",),
                ),
            ),
        )
        report = await _run(recipe, {}, target)
        self.assertTrue(report.ok, report.errors)
        result = report.objects["issue"]
        self.assertEqual(result.action, Action.UPDATED)
        self.assertEqual(result.changes["summary"].before, "Old")
        self.assertEqual(result.changes["summary"].after, "New")
        update_calls = [c for c in target.calls if c[0] == "update"]
        self.assertEqual(len(update_calls), 1)
        self.assertEqual(update_calls[0][2], {"summary": "New"})
        records = target.records("issue")
        self.assertEqual(records[external_id]["summary"], "New")
        self.assertEqual(records[external_id]["status"], "open")
        self.assertEqual(records[external_id]["extra"], "x")


class ResumeTests(unittest.IsolatedAsyncioTestCase):
    class FlakyTarget(InMemoryTarget):
        def __init__(self) -> None:
            super().__init__()
            self.fail_type: str | None = "task"

        async def create(self, object_type, payload):
            if object_type == self.fail_type:
                raise ConnectionError("temporary failure")
            return await super().create(object_type, payload)

    def _recipe(self):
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

    async def test_abort_returns_partial_report_and_resume_upserts(self) -> None:
        target = self.FlakyTarget()
        report = await _run(self._recipe(), {}, target)
        self.assertFalse(report.ok)
        self.assertEqual(report.errors[0].code, "target_error")
        self.assertEqual(report.errors[0].node, "task")
        self.assertEqual(report.errors[0].phase, Phase.OBJECTS)
        self.assertIn("epic", report.objects)
        self.assertEqual(report.objects["epic"].action, Action.CREATED)
        epic_id = report.object_ids["epic"]
        self.assertNotIn("task", report.objects)
        self.assertEqual(target.call_count("create"), 1)

        # Resume using serialized previous report: epic unchanged, task created.
        target.fail_type = None
        previous = RunReport.from_dict(report.to_dict())
        report2 = await _run(
            self._recipe(), {}, target, previous_report=previous
        )
        self.assertTrue(report2.ok, report2.errors)
        self.assertEqual(report2.objects["epic"].action, Action.UNCHANGED)
        self.assertEqual(report2.objects["epic"].external_id, epic_id)
        self.assertEqual(report2.objects["task"].action, Action.CREATED)
        task_data = next(iter(target.records("task").values()))
        self.assertEqual(task_data["epic"], epic_id)
        self.assertEqual(target.call_count("create"), 2)  # epic + task total
        self.assertEqual(len(target.records("epic")), 1)
        self.assertEqual(len(target.records("task")), 1)

    async def test_resume_uses_known_id_for_update(self) -> None:
        target = InMemoryTarget()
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
        self.assertTrue(report.ok)
        epic_id = report.object_ids["epic"]

        def change_name(ctx):
            return "Renamed"

        recipe2 = Recipe(
            name="update-resume",
            computed=(Computed("n", change_name),),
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
        self.assertTrue(report2.ok, report2.errors)
        self.assertEqual(report2.objects["epic"].action, Action.UPDATED)
        self.assertEqual(report2.objects["epic"].external_id, epic_id)
        self.assertEqual(target.records("epic")[epic_id]["name"], "Renamed")
        # get_current was used instead of lookup.
        self.assertEqual(target.call_count("get_current"), 1)

    async def test_resume_known_id_missing_falls_back_to_lookup(self) -> None:
        target = InMemoryTarget()
        report = await _run(
            Recipe(
                name="missing-id",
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
        self.assertTrue(report.ok)
        # Remove record and re-run with old report; should create again.
        target._records.clear()
        report2 = await _run(
            Recipe(
                name="missing-id",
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
            previous_report=report,
        )
        self.assertTrue(report2.ok)
        self.assertEqual(report2.objects["epic"].action, Action.CREATED)


class HookTests(unittest.IsolatedAsyncioTestCase):
    async def test_hooks_wrap_run_and_mutation(self) -> None:
        events: list[str] = []
        target = InMemoryTarget()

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
        self.assertTrue(report.ok, report.errors)
        self.assertEqual(report.objects["o"].payload["tagged"], True)
        record = next(iter(target.records("o").values()))
        self.assertTrue(record["tagged"])
        self.assertEqual(
            events,
            ["before_run", "before:o", "after:created", "after_run"],
        )

    async def test_hook_failure_is_reported(self) -> None:
        target = InMemoryTarget()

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
        self.assertFalse(report.ok)
        self.assertEqual(report.errors[0].code, "hook_error")
        self.assertIn("policy rejected", report.errors[0].message)
        self.assertEqual(target.call_count("create"), 0)

    async def test_after_mutation_failure_keeps_created_id(self) -> None:
        target = InMemoryTarget()

        def after_mutation(ctx, spec, result):
            raise RuntimeError("post-hook failed")

        recipe = Recipe(
            name="after-fail",
            objects=(
                ObjectSpec(
                    key="o",
                    object_type="o",
                    fields={"name": "x"},
                ),
            ),
            hooks=Hooks(after_mutation=after_mutation),
        )
        report = await _run(recipe, {}, target)
        self.assertFalse(report.ok)
        self.assertEqual(report.errors[0].code, "hook_error")
        # Mutation happened and its result is available for resume.
        self.assertIn("o", report.object_ids)
        self.assertEqual(report.objects["o"].action, Action.CREATED)


class ReportTests(unittest.IsolatedAsyncioTestCase):
    async def test_report_serialization_roundtrip(self) -> None:
        target = InMemoryTarget()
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
        self.assertTrue(report.ok)
        data = report.to_dict()
        restored = RunReport.from_dict(data)
        self.assertEqual(restored.recipe, report.recipe)
        self.assertEqual(restored.mode, report.mode)
        self.assertEqual(restored.status, report.status)
        self.assertEqual(restored.phase, report.phase)
        self.assertEqual(
            restored.objects["issue"].action, Action.UPDATED
        )
        self.assertEqual(
            restored.objects["issue"].changes["summary"].before, "Old"
        )
        self.assertEqual(restored.object_ids, report.object_ids)

    async def test_failed_report_serialization(self) -> None:
        recipe = Recipe(
            name="failed-report",
            validations=(Validation("fail", lambda ctx: False),),
        )
        report = await _run(recipe, {}, mode=ExecutionMode.VALIDATE)
        restored = RunReport.from_dict(report.to_dict())
        self.assertFalse(restored.ok)
        self.assertEqual(restored.errors[0].code, "validation_failed")
        self.assertEqual(restored.errors[0].phase, Phase.VALIDATIONS)

    def test_report_raise_for_error(self) -> None:
        from blprint import ExecutionError, RunError

        report = RunReport(
            recipe="r",
            status=RunStatus.FAILED,
            errors=[RunError(code="x", message="boom")],
        )
        with self.assertRaises(ExecutionError):
            report.raise_for_error()

    async def test_target_errors_are_wrapped(self) -> None:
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
        self.assertFalse(report.ok)
        self.assertEqual(report.errors[0].code, "target_error")
        self.assertIn("network down", report.errors[0].message)
        self.assertEqual(report.errors[0].details["operation"], "lookup")

    async def test_after_run_hook_failure_marks_failed(self) -> None:
        def after_run(ctx, report):
            raise RuntimeError("cleanup failed")

        recipe = Recipe(
            name="after-run",
            hooks=Hooks(after_run=after_run),
        )
        report = await _run(recipe, {}, mode=ExecutionMode.VALIDATE)
        self.assertFalse(report.ok)
        self.assertEqual(report.errors[0].code, "hook_error")
        self.assertEqual(report.phase, Phase.HOOKS)


if __name__ == "__main__":
    unittest.main()
