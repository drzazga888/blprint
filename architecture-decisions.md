# Architecture Decisions — Async Stateless Object Reconciler

> A document summarizing the design decisions made before further development of the library (e.g. to be placed as `docs/DESIGN.md` or `ADR.md`).

## 1. Goal and scope
This Python library is used for controlled creation and updating of objects in external systems (e.g. Jira, REST/GraphQL APIs) based on composable recipes (`Recipe`). Object creation is one of the pillars — alongside input handling, asynchronous computed fields (`computed`), validation, and safe read-only planning before persistence.

## 2. Key design decisions

### ADR-001: No single `BaseModel` as the contract for the entire recipe
- **Decision:** We do not require the entire recipe to be described by one class inheriting from `pydantic.BaseModel`.
- **Rationale:** Dynamic, multi-step recipes with conditions, utils, and composition quickly exceed the boundaries of a rigid model.
- **Consequences:** We separate the input contract (`inputs_schema` / validators / `TypedDict` / `dataclass`) from the computation graph and object definitions.

### ADR-002: Hybrid `Recipe` composition (step DAG + lightweight DSL)
- **Decision:** The basis of a recipe is a graph of steps/objects with explicit dependencies, optionally supported by a lightweight DSL (e.g. `Ref`, templates, lists of fields to compare).
- **Rationale:** Combines the full power of Python in difficult cases with easier static analysis and automatic dependency detection in simple mappings.
- **Consequences:** `Recipe` is divided into layers: Inputs, Computed & Validations, Objects/ObjectSpecs, and Policies/Hooks.

### ADR-003: Abort on error + partial report and upsert on resume
- **Decision:** On an error during mutation, the engine aborts execution but returns a report containing the IDs/keys of objects already created or updated. The next run performs `upsert` (update existing, insert missing).
- **Rationale:** Avoids destructive rollback against external systems and allows safely completing the flow after a failure.
- **Consequences:** An explicit `RunReport` (with partial results) and a matching / idempotency key (from the report or from the target system) are required.

### ADR-004: Stateless core
- **Decision:** The library does not manage its own state store (`StateStore`, files, DB).
- **Rationale:** No hidden I/O, simpler testing, full control on the client application side.
- **Consequences:** Initial state for a re-run comes from the supplied report/ID or from reading the target system (lookup by key).

### ADR-005: State comparison (diff / hash) before `UPDATE`
- **Decision:** For existing objects, the engine compares the normalized desired state with the current state in the system and calls `update` only when changes are detected.
- **Rationale:** Reduces unnecessary writes and protects against overwriting fields computed automatically or modified manually.
- **Consequences:** The adapter/specification must support reading the current state (`get_current`), normalization, and explicit `compare_fields` / field ignoring.

### ADR-006: Dependency detection and execution as a DAG
- **Decision:** The engine builds a directed acyclic graph (DAG) based on explicit dependencies (`deps`) and references (`Ref`), detects cycles, and runs independent branches in parallel.
- **Rationale:** Ensures the correct order (e.g. Epic before Tasks) and maximizes throughput under I/O.
- **Consequences:** The `computed` context should not depend on mutation `ids` (to avoid cycles).

### ADR-007: Asynchronous engine (`asyncio`)
- **Decision:** The execution core is asynchronous.
- **Rationale:** `computed` nodes can combine simple calculations with database and external API queries, and target calls require controlled concurrency.
- **Consequences:** Rate-limit constraints and semaphores reside in the adapter layer.

### ADR-008: Ports and adapters architecture (`Protocol`)
- **Decision:** The core communicates with the outside world exclusively through injected ports (`Protocol`), with no hard dependencies on specific SDKs or HTTP clients.
- **Rationale:** Domain isolation, easy fake/in-memory testing, ability to support multiple systems.
- **Consequences:** Retry, backoff, handling `429/5xx`, authorization, and error mapping live in adapters (optionally with base helper classes alongside the core).

### ADR-009: Plan mode (read-only preview before mutation)
- **Decision:** The engine supports a mode that stops execution just before the first `create`/`update` — after inputs, `computed`, validation, DAG construction, and discovery reads (`lookup`/`get_current`) have passed.
- **Rationale:** Allows early detection of data, permission, or configuration errors without leaving partial objects in the target system.
- **Consequences:** Clear separation of phases: `VALIDATE`, `PLAN`, `APPLY`. `APPLY` itself first runs a non-mutating preflight across the entire object DAG and starts writes only when preflight is clean; objects depending on planned new ids defer full discovery/diff to the apply phase.

## 3. Open questions / next steps
- [ ] Selection of the final package name and `src/` structure.
- [ ] Specification of the `Ref` format and simple templates (automatic extraction of DAG edges).
- [ ] `RunReport` format (serialization, error codes, diff metadata).
- [ ] `TargetPort` contract + fake adapter for unit tests.
- [ ] Normalization policy for `GET` responses vs. `PUT`/`POST` payloads (e.g. for Jira).
