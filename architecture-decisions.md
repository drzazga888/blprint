# Architecture Decisions

Design rationale for `blprint`, an async, stateless object reconciler for
external systems. Implementation-level usage lives in [`README.md`](README.md).

## Scope

`blprint` creates and updates objects in external systems from composable
`Recipe` definitions, alongside input handling, asynchronous `computed` fields,
validations, and read-only planning before persistence.

## Decisions

### ADR-001: Input schema instead of one model for the whole recipe
- **Decision:** `Recipe.inputs_schema` is a dataclass, callable, or `None`; the
  entire recipe is not described by a single `pydantic` model.
- **Rationale:** Multi-step recipes with dynamic logic exceed the boundaries of
  a rigid model.
- **Consequences:** Input validation is separated from the computation graph
  and object definitions.

### ADR-002: Hybrid `Recipe` composition (step DAG + lightweight DSL)
- **Decision:** A recipe combines a dependency graph with explicit `deps`, a
  lightweight reference DSL (`Ref`, `${...}` templates), and plain Python
  callables.
- **Rationale:** Full Python power for complex cases, with easy static analysis
  and automatic dependency detection for simple mappings.
- **Consequences:** `Recipe` is layered into inputs, computed values and
  validations, objects (`ObjectSpec`), and hooks.

### ADR-003: Abort on mutation error, partial report, upsert on resume
- **Decision:** On a mutation error during `APPLY`, the engine stops scheduling
  new mutations, lets in-flight mutations drain, and returns a `RunReport`
  containing completed objects and their external ids. A subsequent run resumes
  via `previous_report` and upserts by known id or lookup key.
- **Rationale:** Avoids destructive rollback against external systems and
  allows safely completing the flow after a failure.
- **Consequences:** Reports are serializable and reusable across runs; writes
  rely on idempotent lookup/upsert behavior in the target adapter.

### ADR-004: Stateless core
- **Decision:** The library does not maintain its own state store.
- **Rationale:** No hidden I/O, simpler testing, and full control on the client
  application side.
- **Consequences:** Resume state comes from the supplied `previous_report` or
  from reading the target system (`lookup`/`get_current`).

### ADR-005: Compare before `UPDATE`
- **Decision:** For existing objects, the engine compares normalized desired
  state against current target state and calls `update` only when changes are
  detected.
- **Rationale:** Reduces unnecessary writes and protects fields computed
  automatically or modified manually.
- **Consequences:** `ObjectSpec` supports `normalize`, `compare_fields`, and
  `update_payload="full" | "changes"`; adapters must support reading current
  state.

### ADR-006: Dependency detection and DAG execution
- **Decision:** The engine builds a DAG from explicit `deps` and references
  discovered in fields, validates unknown dependencies and cycles before
  execution, and runs independent branches concurrently.
- **Rationale:** Guarantees ordering (e.g. epic before tasks) and maximizes
  throughput under I/O.
- **Consequences:** Computed values cannot depend on object ids, preventing
  cycles between computation and mutation. Invalid `Ref` forms are rejected at
  graph build time.

### ADR-007: Async engine (`asyncio`)
- **Decision:** The core execution model is asynchronous.
- **Rationale:** `computed` nodes and target calls may perform external I/O and
  need controlled concurrency.
- **Consequences:** The engine limits concurrency, because only it knows what is
  waiting. Retries, backoff, and rate limits stay outside of it, as optional
  target wrappers (ADR-020).

### ADR-008: Ports and adapters (`Protocol`)
- **Decision:** The core communicates with targets only through the
  `TargetPort` protocol (`lookup`, `get_current`, `create`, `update`).
- **Rationale:** Domain isolation, easy fakes, and support for multiple target
  systems without hard SDK dependencies.
- **Consequences:** Vendor error mapping, authorization, and `429/5xx` handling
  live in adapters. `InMemoryTarget` is provided for tests.

### ADR-009: Clear execution modes
- **Decision:** Runs are separated into three modes:
  - `VALIDATE`: inputs, `computed`, validations, and graph checks only; no
    target required and no object processing.
  - `PLAN`: adds payload resolution, `lookup`/`get_current`, and diffing;
    produces `PLANNED_CREATE`/`PLANNED_UPDATE`/`BLOCKED` results without writes.
    It runs the same code as the `APPLY` preflight, except for hooks.
  - `APPLY`: reconciles objects against the target using the two-phase preflight
    described in ADR-010.
- **Rationale:** Keeps cheap target-independent checks separate from
  target-aware previews and real mutations.
- **Consequences:** In `PLAN`, objects referencing a value that is only known
  after apply are reported as `BLOCKED` with `blocked_by` and `unresolved`. A plan
  is a `RunReport`; there is no second plan type with the same content.
  Independent object errors are
  collected across the DAG.

### ADR-010: Two-phase preflight in `APPLY`
- **Decision:** `APPLY` first runs a non-mutating preflight over the whole
  object DAG — payload resolution, discovery reads, diff/normalize, and
  `before_mutation` hooks — collecting independent object errors. Writes begin
  only if preflight is clean. Preflight results are reused in the apply phase.
- **Rationale:** Prevents object-level validation, policy, or read errors from
  being discovered only after other objects have already been written.
- **Consequences:**
  - Objects that reference a value that does not exist yet are decided in the
    apply phase; everything else about them is still validated (ADR-011).
  - `before_mutation` runs before any write for objects with fully resolvable
    payloads and should be treated as pure validation/payload transformation.
  - Phase-2 mutation failures can still leave already-created objects; the
    partial report + resume model (ADR-003) covers that case.

### ADR-011: Unknown values are placeholders that cannot be used
- **Decision:** A reference to a value that only exists after apply resolves to
  an `Unknown` object. It can be stored in payloads and typed objects, but
  formatting, comparing, or reading it raises. The engine catches this and
  defers the object, condition, computed value, or validation.
- **Rationale:** User functions need no special cases for planning, and a
  placeholder can never leak into a target as data. Attributes that the recipe
  itself configures are known during planning, which keeps plans precise.
- **Consequences:** User functions may be called more than once and must not have
  side effects. If a function fails after it received an unknown value, the
  failure is attributed to that value, and a genuine error only surfaces in the
  apply phase.

### ADR-012: Decisions are re-evaluated when their basis changes
- **Decision:** Each preflight decision remembers the outcomes of its
  dependencies and the version of the external object it was diffed against. In
  the apply phase, it is reused only if these are still the same. Otherwise the
  payload is resolved again, and if it differs, the object is looked up and
  diffed again. Creates, and updates changed by a `before_mutation` hook, are
  always decided again in that case.
- **Rationale:** A server may change a value that preflight assumed, create the
  object as a side effect of a dependency, or let several specs update one
  object.

### ADR-013: One owner per external object and field
- **Decision:** Two `ObjectSpec`s that describe the same external object are an
  error. Additional updates are `PatchSpec`s, and a patch must not set a field
  that another spec manages.
- **Rationale:** Specs that disagree on a field overwrite each other on every
  run, so the recipe never converges. Failing in preflight is better than
  updating forever.
- **Consequences:** `create_only_fields` (initial value) and `merge_fields`
  (shared content) express the legitimate cases.

### ADR-014: Nested recipes are one node
- **Decision:** A nested recipe is a single node of its parent's graph, sees only
  its inputs, and exposes only its outputs. Preflight covers the whole tree
  before anything is written.
- **Rationale:** Recipes keep the same meaning standalone and nested, with their
  own hooks and validations.
- **Consequences:** An object that needs one output waits for the whole child.
  If a child input depends on another output of the same child, that is a cycle.

### ADR-015: Collection dependencies are discovered at run time
- **Decision:** The factory of an `ObjectGroup` is called when its collection is
  known. References in the produced specs are then added to the running graph.
- **Rationale:** Users do not have to repeat them in `deps`.
- **Consequences:** `build_graph` does not list them, and a cycle through an item
  is found in preflight rather than statically.

### ADR-016: Correlation ids require a request id
- **Decision:** `resource.uuid` fails without a `request_id`.
- **Rationale:** An id derived from the address alone would be the same for
  every input, and runs would overwrite each other's objects.

### ADR-017: Checkpoints complement target lookups
- **Decision:** The core stays stateless. An optional `CheckpointStore` receives
  the redacted report after each mutation. A failure to save stops the run.
  Before each create, the attempt itself is saved (see ADR-021).
- **Rationale:** A process can die between the mutation and the checkpoint. The
  next run has to know that an object may exist.
- **Consequences:** Reports carry ids that a run did not get to
  (`RunReport.carried`), so a failed resume does not lose them.

### ADR-018: Sensitive values are masked by path and by content
- **Decision:** Values at `sensitive_fields` and `sensitive_inputs` are masked in
  everything serialized or rendered, and so is every other occurrence of them.
- **Rationale:** Secrets travel through references and vendor error messages,
  where no path identifies them.
- **Consequences:** Values shorter than four characters are masked by path only.
  Python objects keep the real values, because callers need them.

### ADR-019: Class-based authoring compiles to `Recipe`
- **Decision:** `blprint.authoring` is a separate, optional module. Dependencies
  come from method signatures.
- **Rationale:** One execution path; no speculative execution or source parsing.

### ADR-020: Resilience is provided as target wrappers
- **Decision:** `RetryTarget`, `RateLimitTarget`, and `ThreadedTarget` wrap any
  `TargetPort`. A create that may have been applied is not retried, unless the
  adapter declares `idempotent_create`.
- **Rationale:** Policies differ per target and compose without engine options.

### ADR-021: An uncertain create is only repeated with permission
- **Decision:** If an earlier create may have succeeded and lookups do not find
  the object, the run fails with `create_uncertain`. Permission comes from
  `allow_recreate` for one run, `on_uncertain_create="create"` for an object, or
  `idempotent_create` for an adapter. `rediscovery_timeout` bounds the wait.
- **Rationale:** With lagging reads, a miss does not prove that nothing was
  created. A run that has to be confirmed is cheaper than a duplicate.
- **Consequences:** A create that really failed without a clear response needs a
  confirmation. An object with a recorded id is different: it did exist, so if it
  is missing after the timeout, it was deleted and is created again.

### ADR-022: Planned writes are decided again under a concurrency key
- **Decision:** After acquiring its `concurrency_key`, a planned write is decided
  again from fresh reads. Objects without a key keep their preflight decision.
- **Rationale:** Another run may have held the key since preflight. The extra
  read is only paid by those who asked for exclusivity.
- **Consequences:** Exclusive within one engine. A lock across workers needs
  leases and fencing, and a unique constraint in the target is more reliable.

### ADR-023: Annotations of class inputs are not enforced
- **Decision:** `input_param(parse=...)` validates at run time; annotations alone
  do not.
- **Rationale:** The core has no dependencies, and enforcing only the annotations
  that the standard library can check would be a surprising half measure.

## Considered and declined

- **`ignore_changes`:** the same behavior as `create_only_fields`; two names for
  one thing invite the question what the difference is.
- **`update_only_fields`:** a field that is not sent on create differs right
  after it, so the second run would always write. A `PatchSpec` does this in the
  same run.
- **Field-specific normalization:** covered by `normalize` and `comparators`.
- **Separate append and merge policies:** `merge_fields` covers both.
- **Routing by Python model type:** `ObjectSpec.target` is explicit and enough.
- **Per-operation limits:** a few lines in a `TargetWrapper`, if a target needs it.
- **Circuit breaker:** a run stops at its first failed mutation anyway.
- **Computed values that depend on objects:** callable `fields` cover the use
  cases and keep validations independent of mutations (ADR-006).
- **Built-in deletion or replacement:** not part of a declarative upsert.
  `RunReport.carried` shows which known objects are no longer in the recipe.
- **Checkpoint store implementations:** storage is up to the application.
- **Splitting the package into subpackages:** the public API is flat, and nested
  packages would only add import paths.

## Boundaries

- Objects depending on a value that does not exist yet cannot have
  lookup/diff/hook fully checked until the parent exists; adapter-level dry-run
  support would be required to close that gap.
- Object ownership (ADR-013) is checked within one run, not between concurrent
  runs or recipes.
- Normalization is recipe-defined because GET vs. PUT/POST representations vary
  by target system.
- Retry and rate-limit policies are intentionally wrapper concerns, not core.
