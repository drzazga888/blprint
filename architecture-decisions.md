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
- **Consequences:** Retry, backoff, rate limiting, and concurrency limits belong
  in adapters.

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
  - `APPLY`: reconciles objects against the target using the two-phase preflight
    described in ADR-010.
- **Rationale:** Keeps cheap target-independent checks separate from
  target-aware previews and real mutations.
- **Consequences:** In `PLAN`, objects referencing a planned-create id are
  reported as `BLOCKED` with `blocked_by`. Independent object errors are
  collected across the DAG.

### ADR-010: Two-phase preflight in `APPLY`
- **Decision:** `APPLY` first runs a non-mutating preflight over the whole
  object DAG — payload resolution, discovery reads, diff/normalize, and
  `before_mutation` hooks — collecting independent object errors. Writes begin
  only if preflight is clean. Preflight results are reused in the apply phase.
- **Rationale:** Prevents object-level validation, policy, or read errors from
  being discovered only after other objects have already been written.
- **Consequences:**
  - Objects that reference the future id of a planned-create object use a
    temporary placeholder during preflight so field references and
    `lookup_fields` are still validated; their discovery, diff, and
    `before_mutation` hook run in the apply phase once the real id exists.
  - `before_mutation` runs before any write for objects with fully resolvable
    payloads and should be treated as pure validation/payload transformation.
  - Phase-2 mutation failures can still leave already-created objects; the
    partial report + resume model (ADR-003) covers that case.

## Boundaries

- Objects depending on a newly created id cannot have lookup/diff/hook fully
  checked until the parent exists; adapter-level dry-run support would be
  required to close that gap.
- Normalization is recipe-defined because GET vs. PUT/POST representations vary
  by target system.
- Retry and rate-limit policies are intentionally adapter concerns, not core.
