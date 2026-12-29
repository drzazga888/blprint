# blprint

Async, stateless object reconciler for Python. `blprint` creates and updates
objects in external systems (Jira, REST/GraphQL APIs, databases, ...) from
composable `Recipe` definitions.

Design rationale lives in [`architecture-decisions.md`](architecture-decisions.md).

## Features

- **Recipes as layers:** validated inputs, async computed values, validations,
  objects, outputs, and hooks. Recipes nest.
- **Dependency graph:** explicit `deps` plus automatic discovery from `Ref` and
  `${...}` templates, to any attribute a target returned. Cycles and unknown
  dependencies are reported before any I/O; independent nodes run concurrently.
- **Dynamic structure:** collections (`ObjectGroup`), conditions (`when`), nested
  recipes (`RecipeSpec`), and later updates of the same object (`PatchSpec`).
- **Stateless upsert:** objects are found by lookup, correlation id, or the ids
  in a previous report, and only written if something differs.
- **Safe partial runs:** nothing is written until every check that can be made
  up front has passed. After a failure, in-flight mutations finish, and the
  `RunReport` can be used to resume. Checkpoints are optional.
- **Plans:** `engine.plan(...)` shows field-level changes and says exactly which
  values are only known after apply.
- **Ports and adapters:** the core only talks to the `TargetPort` protocol.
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

A larger example with two targets, a nested recipe, a collection, and a patch is
in [`examples/workspace.py`](examples/workspace.py).

### Inputs

`Recipe.inputs_schema` may be a dataclass type, or a callable that receives the
raw mapping and returns normalized inputs (`None` keeps the mapping). Invalid
inputs stop the run with an `input_invalid` error before any target is called.
With pydantic, use `inputs_schema=MyModel.model_validate`. Values of
`sensitive_inputs=("password",)` are masked wherever they show up in reports.

### Computed values

`Computed(name, fn, deps=())` computes a value with a sync or async `fn(ctx)`.
Computed values form their own DAG through `deps` and cannot depend on objects;
use callable `fields` for that.

### References

| Path | Value |
| --- | --- |
| `inputs.<field>` | validated input |
| `<computed>.<path>` | computed value |
| `objects.<key>.id` | external id |
| `objects.<key>.<path>` | any attribute the target returned, e.g. `owner.email` or `tags[0]` |
| `objects.<group>[<item>].<path>` | attribute of a collection item |
| `objects.<group>[*].<path>` | list with the attribute of every item |
| `objects.<recipe>.outputs.<name>` | output of a nested recipe |
| `resource.uuid`, `.path`, `.key` | identity of the current object |

Use them as `Ref("path")` or inside strings as `${path}`. A string that is only
`${path}` keeps the type of the value. Strings that come from inputs, computed
values, targets, or functions are data and never evaluated as templates. A
`factory` that puts foreign strings into `fields` should therefore use
`fields=lambda ctx: {...}`.

`Ref(path, default=...)` covers attributes that do not exist and objects that
were skipped. An explicit `None` is a value, so it does not trigger the default,
and neither does a value that is merely not known yet. Use `UNSET` as a field
value or default to leave a field out of the payload.

### Objects

`ObjectSpec(key, object_type, fields, ...)`. `fields` is a mapping, a typed
object, or a sync/async function:

```python
ObjectSpec(
    key="ticket",
    object_type="ticket",
    deps=("project", "owner"),
    fields=lambda ctx: {
        "summary": f"Configure {ctx.resource('project').number}",
        "assignee": ctx["owner"].id,
    },
)
```

`ctx.resource(key)` requires the object in `deps`. Using a value that does not
exist yet raises internally, and the engine calls the function again once it
does. Functions must therefore be free of side effects.

**Discovery.** `lookup_fields` matches payload fields. `lookup=` takes one or
several `Lookup` strategies, tried in order: `Lookup(fields=...)`,
`Lookup(id=Ref(...))`, `Lookup(fn=...)`. Several matches are an error unless
`on_multiple="first"`. An object without any lookup is created on every run
that does not know its id from a previous report.

**Lifecycle.**

| `lifecycle` | Missing | Existing |
| --- | --- | --- |
| `UPSERT` (default) | create | update if changed |
| `CREATE_ONLY` | create | fail, unless created by a previous run |
| `UPDATE_ONLY` | fail | update if changed |
| `ENSURE_EXISTS` | create | leave unchanged |
| `READ_ONLY` | fail | read |

`missing_ok=True` skips a missing object instead of failing. Nothing is ever
deleted: an object that leaves the recipe stays in the target and is listed in
`report.carried` when resuming.

**Comparison.** Only fields in the payload are managed.

| Option | Effect |
| --- | --- |
| `create_only_fields` | sent on create, then neither compared nor sent |
| `immutable_fields` | a later difference is an error |
| `merge_fields` | mappings are deep-merged, lists unioned; foreign content stays |
| `unordered_fields` | list order is ignored |
| `comparators` | `{field: fn(current, desired) -> bool}` |
| `compare_fields`, `normalize` | restrict or normalize what is compared |
| `update_payload` | `"full"` (default) or `"changes"` |

**After a mutation.** `refresh_after_create` / `refresh_after_update` read the
object again if the target answers with an incomplete record;
`refresh_timeout` keeps polling until it is readable.

### Conditions

`when=` is a bool, `Ref`, or `fn(ctx)`. A falsy value, or `fields` returning
`None`, gives `Action.SKIPPED`. A reference to a skipped object uses its
`default`, or follows `on_skipped_dependency="fail"` (default) or `"skip"`.

### Collections

```python
ObjectGroup(
    key="memberships",
    for_each=Ref("users"),
    item_key=lambda user: user.email,
    factory=lambda user: ObjectSpec(
        object_type="membership",
        fields={"project_id": Ref("objects.project.id"), "user_id": user.id},
        lookup_fields=("project_id", "user_id"),
    ),
    max_concurrency=5,
)
```

Every item is reported as `memberships[<item key>]`. Duplicate keys are an
error. The factory may also return a `PatchSpec` or `RecipeSpec`.

### Nested recipes

`RecipeSpec(key, recipe, inputs)` embeds a recipe, with its own inputs,
computed values, validations, hooks, and outputs. Its objects are reported as
`<key>.<object>`. The parent can only reference declared outputs. A nested
recipe is one node of the parent's graph: what depends on it waits for all of it.

### Patches

```python
PatchSpec(
    key="finalize",
    target="project",
    fields={"ticket_url": Ref("objects.ticket.url")},
)
```

A patch updates an object that another spec created or found. It never creates
one and is compared with the latest state. Objects with the patch in their
`deps` see the patched attributes. Two specs may not manage the same
field, because they would overwrite each other on every run. If the object spec
only sets an initial value, list the field in its `create_only_fields`; if both
contribute to a mapping or list, list it in `merge_fields` of both.

### Outputs

`Recipe.outputs` maps names to references, templates, or `fn(ctx)`. They are
available as `report.outputs` and see the final state of all objects, patches
included. `outputs_schema` works like `inputs_schema`.

### Identity

Every object has an address (`access.memberships[ann]`), and with
`engine.run(..., request_id=...)` also a deterministic correlation id: a UUIDv5
of request id, recipe name, and address. Store it in the target to make creation
idempotent when there is no natural key:

```python
fields={"correlation_id": Ref("resource.uuid"), ...},
lookup_fields=("correlation_id",),
```

`aliases=("old_key",)` keeps finding an object after its key changed.
`Engine(identity=fn)` replaces the strategy.

### Class-based recipes

`blprint.authoring` is an optional layer that compiles to a `Recipe`.
Dependencies follow from parameter names.

```python
from blprint.authoring import (
    RecipeClass, computed, input_param, output, patch, resource, validation,
)

class Workspace(RecipeClass):
    name: str = input_param()
    owner_email: str = input_param()
    create_ticket: bool = input_param(default=True)

    @computed
    async def owner(self) -> User:
        return await self.context.directory.get_user(self.owner_email)

    @validation
    def owner_is_active(self, owner: User) -> None:
        if not owner.active:
            raise ValueError("Owner must be active")

    @resource(lookup_fields=("name",))
    def project(self, owner: User) -> Project:
        return Project(name=self.name, owner_id=owner.id)

    @resource(lookup_fields=("project_id",))
    def ticket(self, project: Project) -> Ticket | None:
        if not self.create_ticket:
            return None
        return Ticket(summary=f"Configure {project.number}", project_id=project.id)

    @output
    def project_number(self, project: Project) -> str:
        return project.number

report = await engine.run(Workspace, {"name": "demo", "owner_email": "o@x"})
```

`@resource(for_each=Ref("inputs.members"))` defines a collection,
`@nested(OtherRecipe)` embeds a recipe, and `@patch("project")` patches a
resource. Subclasses can add and override steps, or remove one with
`step = None`.

Annotations are for type checkers only: `count: int = input_param()` accepts
`"bad"`. To validate an input at run time, pass `parse`, any function that
returns the value to use or raises:

```python
class Settings(BaseModel):
    region: str
    size: int = 1

class Deployment(RecipeClass):
    count: int = input_param(parse=TypeAdapter(int).validate_python)
    settings: Settings = input_param(parse=Settings.model_validate)

    @validation
    def fits(self) -> None:  # checks across inputs
        if self.count > self.settings.size:
            raise ValueError("count exceeds size")
```

A rejected input stops the run with `input_invalid` before any target is called.
Inputs of a nested recipe that depend on an object which does not exist yet are
parsed once it does. Defaults are not parsed. Errors about `sensitive` inputs do
not quote the value.

### Typed objects

Dataclasses and pydantic v2 models work as `fields` without setup. Declare
attributes that the target generates with `server_field()`:

```python
@dataclass
class Project:
    name: str
    owner_id: int
    number: str = server_field()
```

`ctx.resource("project")` and `report.objects["project"].value` are then
`Project` instances. Pydantic fields that were never set are left out of the
payload, and field aliases are used as attribute names. Register other types with `Engine(codecs=CodecRegistry({Type: codec}))`.

## Running

### Execution modes

| Mode | Inputs, computed, validations | Target reads | Writes |
| --- | --- | --- | --- |
| `VALIDATE` | yes | no | no |
| `PLAN` | yes | yes | no |
| `APPLY` | yes | yes | yes |

`APPLY` starts with a preflight that makes every check a plan makes and runs the
`before_mutation` hooks. Writes begin only if it is clean. Decisions are
reused, unless a dependency turned out different from what preflight assumed.

An object is `Action.BLOCKED` in a plan if it needs a value that is only known
after apply; `unresolved` lists the references and `blocked_by` the objects.
`report.render()` prints a plan or report.
`engine.build_graph(recipe)` returns a `Graph` with `dependencies()`,
`dependents()`, `topological_order()`, `to_mermaid()`, and `to_dot()`.

### Engine options

```python
engine = Engine(
    targets={"projects": project_target, "tickets": ticket_target},
    context=ApplicationContext(...),        # ctx.services
    max_concurrency=20,                     # target calls at a time
    target_limits={"projects": 4},
    checkpoint_store=store,
    on_event=lambda event: log.info("%s", event),
)
```

`ObjectSpec.target` selects an adapter by name; `Engine(target)` sets the
default one. Limits are shared by concurrent runs of the engine.

**Concurrent runs.** Decisions are made before the first write, so two runs of
the same request can both plan to create the same object:

```python
await asyncio.gather(
    engine.run(recipe, inputs, request_id="r1"),
    engine.run(recipe, inputs, request_id="r1"),
)
```

Objects with the same `concurrency_key` (a value, `Ref`, or `fn(ctx)`) are
applied one at a time, and each planned write is decided again once it is its
turn. The second run then finds the object that the first one created. Without a
key, both runs may create it. The key has limits:

- It only works within one `Engine` instance and event loop. Across processes or
  workers, rely on a unique constraint in the target, or a lock around the run.
- The target has to return an object as soon as it is created. If its reads lag
  behind, the second run cannot see it either.
- Runs with the same `request_id` still overwrite each other's checkpoints.

### Reports and resume

`Engine.run(...)` returns a `RunReport` instead of raising. Results are in
`objects` by address; `report.to_dict()` is JSON-safe. To resume:

```python
report = await engine.run(recipe, inputs, previous_report=report)
```

A report is refused if it belongs to another recipe or request, or if an id
belongs to another object type. A plain `{address: id}` mapping is not checked.

With a `CheckpointStore` (`async load(request_id)`, `async save(request_id,
report)`), the report is saved after every mutation and picked up by the next run
with the same `request_id`. `resume=False` starts fresh.

If the response to a create is lost (`TargetTimeoutError`,
`TargetUnknownOutcomeError`), the engine looks the object up. If it cannot be
found, the result is `Action.UNCERTAIN`, and `report.uncertain` lists its
address. A later run looks again. If the object is still missing, that is no
proof that it does not exist, because reads can lag behind, so the run fails with
`create_uncertain` instead of creating a possible duplicate. What you can do:

| | |
| --- | --- |
| `rediscovery_timeout=30` on the object | keep looking for up to 30 seconds before giving up |
| `engine.run(..., allow_recreate=["project"])` | create it again, after you checked that it does not exist |
| `idempotent_create = True` on the adapter | repeating a create returns the existing object, so it is always safe |
| `on_uncertain_create="create"` on the object | create it again without asking; only safe if lookups never lag |

`rediscovery_timeout` also applies to objects whose id was recorded by an earlier
run. If such an object is not found, it counts as deleted and is created again,
so set the timeout for every target with lagging reads.

With a `CheckpointStore`, the attempt is saved before each create, so a process
that dies in between also leaves the object uncertain. This needs a
`previous_report` or a checkpoint: a run without either knows nothing of earlier
attempts.

### Sensitive data

`sensitive_fields=("password", "credentials.secret")` masks these paths in
serialized reports, `render()`, and checkpoints. Their values are also masked
wherever else they appear, such as in error messages, other objects, and
outputs, if they have at least four characters. Python attributes such as
`report.outputs` and `result.payload` keep the real values.

### Hooks and events

`Hooks` supports `before_run(ctx)`, `after_run(ctx, report)`,
`before_mutation(ctx, spec, payload)`, `after_mutation(ctx, spec, result)`, and
`on_error(ctx, error)`, sync or async. `before_mutation` may return a
replacement payload. It runs during preflight, and again if the decision has to
be re-evaluated, so treat it as validation and transformation only. Failures of
`before_run` and `before_mutation` abort the run; those of `after_mutation` and
`after_run` become `report.warnings`.

`Engine(on_event=...)` receives a `RunEvent` for each step of a run, across all
nested recipes. Events carry no payloads.

## Targets

Implement `blprint.TargetPort`:

```python
class TargetPort(Protocol):
    async def lookup(self, object_type, match) -> TargetRecord | Sequence[TargetRecord] | None: ...
    async def get_current(self, object_type, external_id) -> TargetRecord | None: ...
    async def create(self, object_type, payload) -> TargetRecord: ...
    async def update(self, object_type, external_id, payload) -> TargetRecord: ...
```

Translate vendor errors into `TargetError` subclasses. What matters most is
whether a failed create may have been applied:

| Not applied | May have been applied |
| --- | --- |
| `TargetTransientError`, `TargetRateLimitError`, `TargetValidationError`, `TargetConflictError`, `TargetAlreadyExistsError`, `TargetNotFoundError` | `TargetTimeoutError`, `TargetUnknownOutcomeError` |

Optional wrappers:

- `RetryTarget(target, max_attempts=3, timeout=30)` retries with exponential
  backoff and honors `retry_after`. It does not repeat a create that may have
  been applied, unless the adapter declares `idempotent_create = True`.
- `RateLimitTarget(target, rate=10, per=1)` spaces out operations.
- `ThreadedTarget(sync_target)` runs a blocking adapter in threads;
  `ThreadedTarget(factory=...)` creates one adapter per thread.
- `poll_until(read, until, timeout=...)` helps with eventual consistency.

## Testing recipes

```python
from blprint import InMemoryTarget, TargetTimeoutError, assert_idempotent

target = InMemoryTarget(
    generate={"project": lambda id, data: {"number": f"P-{id}"}},
)
target.fail_next("create", "ticket", TargetTimeoutError(), after_commit=True)

report = await Engine(target).run(recipe, inputs)
assert target.count("ticket") == 1

await assert_idempotent(Engine(target), recipe, inputs)
```

`InMemoryTarget` also offers `seed`, `modify`, `calls`, `latency`, and
`visible_after` for eventual consistency. `InMemoryCheckpointStore` does the
same for checkpoints.

## Development

```bash
uv run --group dev pytest
```
