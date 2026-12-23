# blprint

Async, stateless object reconciler for Python. `blprint` creates and updates
objects in external systems (Jira, REST/GraphQL APIs, databases, ...) from
composable `Recipe` definitions.

Design rationale lives in [`architecture-decisions.md`](architecture-decisions.md).

## Features

- **Recipes as layers:** validated inputs, async computed values,
  validations, object specifications, and lifecycle hooks.
- **Dependency DAG:** explicit `deps` plus automatic discovery from `Ref` and
  `${...}` templates. Cycles and unknown dependencies are reported before any
  I/O. Independent computed values and objects run concurrently with `asyncio`.
- **Stateless upsert:** objects are matched by `lookup_fields` or by ids from a
  previous report; existing objects are read and compared before updating, so
  unchanged objects are not written.
- **Safe partial runs:** mutations stop on the first error after in-flight
  mutations finish, and `RunReport` keeps the ids of created/updated objects.
  The report is JSON-safe and can be passed back as `previous_report` to
  resume safely.
- **Execution modes:** `VALIDATE` (inputs/computed/validations only),
  `PLAN` (adds lookup/get_current and produces a plan without mutations), and
  `APPLY` (two-phase: non-mutating preflight for the whole object DAG, then
  writes only when preflight is clean).
- **Ports and adapters:** core talks only to the `TargetPort` protocol. An
  `InMemoryTarget` fake is included for tests.
- **No runtime dependencies** (Python 3.10+ standard library only).

## Quick start

```python
import asyncio

from blprint import (
    Computed,
    Engine,
    InMemoryTarget,
    ObjectSpec,
    Recipe,
    Ref,
    Validation,
)


async def run_example() -> None:
    target = InMemoryTarget()

    recipe = Recipe(
        name="issue-sync",
        inputs_schema=lambda data: {"project": data["project"], "title": data["title"].strip()},
        computed=(
            Computed(
                "key",
                lambda ctx: f"{ctx.inputs['project']}-{ctx.inputs['title'][:3].upper()}",
            ),
            Computed(
                "summary",
                lambda ctx: f"{ctx.inputs['project']}: {ctx.inputs['title']}",
                deps=("key",),
            ),
        ),
        validations=(
            Validation(
                "title-required",
                lambda ctx: bool(ctx.inputs["title"]),
                message="title must not be empty",
            ),
        ),
        objects=(
            ObjectSpec(
                key="epic",
                object_type="epic",
                fields={"name": "${summary}"},
                lookup_fields=("name",),
            ),
            ObjectSpec(
                key="task",
                object_type="task",
                fields={
                    "key": Ref("key"),
                    "summary": "${summary}",
                    "epic": Ref("objects.epic.id"),
                },
                lookup_fields=("key",),
                update_payload="changes",
            ),
        ),
    )

    engine = Engine(target)
    inputs = {"project": "PRJ", "title": "First issue"}
    report = await engine.run(recipe, inputs)
    report.raise_for_error()
    print(report.objects["task"].action, report.object_ids)

    # Re-running with the same inputs is a no-op (lookup + diff).
    report2 = await engine.run(recipe, inputs)
    print(report2.objects["task"].action)  # Action.UNCHANGED


asyncio.run(run_example())
```

## Core concepts

### Inputs

`Recipe.inputs_schema` may be:

- a dataclass type (constructed with the input mapping), or
- a callable receiving the raw mapping and returning normalized inputs
  (or `None` to keep the mapping).

Invalid or non-mapping inputs stop the run with an `input_invalid` error.

### Computed values

`Computed(name, fn, deps=())` computes asynchronous values. `fn(ctx)` can be
sync or async and reads previously computed values via `ctx["name"]`,
`ctx.name`, or `ctx.resolve_path(...)`. Dependencies are explicit (`deps`) and
executed as a parallel DAG. Computed nodes cannot depend on objects.

### References and templates

`Ref("path")` and strings containing `${path}` are resolved recursively in
object fields:

- `inputs.field` — validated input,
- `objects.<key>.id` — external id of another object (adds an object DAG edge),
- `<computed>` or `<computed>.<nested>` — computed value.

A string that consists solely of `${path}` keeps the referenced value's type;
mixed strings interpolate with `str()`. Any `Ref`/template creates dependency
edges automatically. Only `objects.<key>.id` is supported for object results.

### Objects and diffing

`ObjectSpec(key, object_type, fields, ...)` defines objects to reconcile:

- `lookup_fields` selects fields from the resolved payload used for discovery
  via `TargetPort.lookup`.
- `compare_fields` and `normalize` control how desired and current states are
  compared. By default all desired fields are compared.
- `update_payload="full"` (default) sends the whole desired payload;
  `"changes"` sends only changed fields.
- Existing objects with no changes produce `Action.UNCHANGED` and no write.

### Execution modes

| Mode | Inputs/computed/validations | Target reads | Writes |
| --- | --- | --- | --- |
| `ExecutionMode.VALIDATE` | yes | no | no |
| `ExecutionMode.PLAN` | yes | lookup/get_current | no (plans only) |
| `ExecutionMode.APPLY` | yes | yes | create/update |

In `PLAN`, an object whose payload references the future id of a
planned-create object is reported as `Action.BLOCKED` with `blocked_by`, rather
than being planned with a fake `None` id. Independent object errors are
collected across the whole object DAG.

In `APPLY`, non-mutating work runs as a preflight phase before the first write:
payload resolution, discovery reads (`lookup`/`get_current`), diff/normalize,
and `before_mutation` hooks run across the whole object DAG, and independent
object errors are collected. Writes begin only if preflight is clean, and
preflight reads/decisions are reused without repeating them. Objects whose
payload references the planned id of a newly created parent are resolved with a
temporary placeholder during preflight (so their field references and
`lookup_fields` are still checked); their discovery, diff, and hook run in the
apply phase once the real parent id exists.

### Reports and resume

`Engine.run(...)` always returns a `RunReport` (`ok`, `errors`, `warnings`,
`objects`, `object_ids`, `stage`, `status`). On failure, completed objects
remain in the report. Serialize with `report.to_dict()` (JSON-safe values;
payload/current snapshots are omitted unless `include_payload=True` /
`include_current=True`) and resume with:

```python
report = await engine.run(recipe, inputs, previous_report=previous_report)
```

Objects with a known id from the report are fetched with `get_current` and
updated only if their diff is non-empty; missing objects are discovered by
lookup or created.

### Hooks

`Hooks` supports `before_run(ctx)`, `after_run(ctx, report)`,
`before_mutation(ctx, spec, payload)`, `after_mutation(ctx, spec, result)`, and
`on_error(ctx, error)`. Hooks may be sync or async. `before_mutation` may
return a replacement payload mapping.

`before_run` and `before_mutation` failures abort the run. In `APPLY`,
`before_mutation` runs during the preflight phase before any write, so it
should be treated as pure validation/payload transformation (it is deferred to
the apply phase for objects that reference a newly created parent id).
`after_mutation` and `after_run` failures are reported in `report.warnings`
without failing the run or aborting subsequent objects.

### Target adapter

Implement `blprint.ports.TargetPort`:

```python
class TargetPort(Protocol):
    async def lookup(self, object_type, match) -> TargetRecord | None: ...
    async def get_current(self, object_type, external_id) -> TargetRecord | None: ...
    async def create(self, object_type, payload) -> TargetRecord: ...
    async def update(self, object_type, external_id, payload) -> TargetRecord: ...
```

Retry, rate limiting, and vendor error mapping belong in adapter wrappers.
`InMemoryTarget` in `blprint.testing` is a ready-made fake for unit tests.

## Development

```bash
uv run --group dev pytest
```

Tests use `pytest` with `pytest-asyncio` (async mode is enabled in
`pyproject.toml`).
