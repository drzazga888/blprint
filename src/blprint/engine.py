"""Asynchronous recipe execution engine."""

from __future__ import annotations

import asyncio
import dataclasses
import inspect
from collections.abc import Awaitable, Callable, Mapping
from typing import Any

from .context import Context, has_planned_id
from .dag import build_graph
from .errors import (
    CycleError,
    DependencyError,
    HookError,
    InputError,
    RecipeError,
    ResolutionError,
    TargetError,
    UnresolvedObjectError,
    ValidationError,
)
from .model import FieldChange, ObjectSpec, Recipe, TargetRecord
from .ports import TargetPort
from .report import (
    Action,
    ExecutionMode,
    ObjectResult,
    RunError,
    RunReport,
    RunStatus,
    Stage,
)


class _NodeFailure(Exception):
    def __init__(self, kind: str, key: str, cause: BaseException) -> None:
        super().__init__(str(cause))
        self.kind = kind
        self.key = key
        self.cause = cause


def prepare_inputs(schema: Any, raw: Any) -> Any:
    """Validate/normalize raw inputs according to ``inputs_schema``.

    Supported schema forms are a dataclass type or a callable receiving the
    raw mapping and returning normalized inputs (``None`` keeps the mapping).
    """
    if raw is None:
        raw = {}
    if not isinstance(raw, Mapping):
        raise InputError("Recipe inputs must be a mapping")
    data = dict(raw)
    if schema is None:
        return data
    if isinstance(schema, type) and dataclasses.is_dataclass(schema):
        try:
            return schema(**data)
        except (TypeError, ValueError) as exc:
            raise InputError(str(exc)) from exc
    if callable(schema):
        try:
            result = schema(data)
        except InputError:
            raise
        except Exception as exc:
            raise InputError(str(exc) or type(exc).__name__) from exc
        return data if result is None else result
    raise InputError(f"Unsupported inputs_schema: {schema!r}")


async def _maybe_await(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


async def _run_dag(
    deps: Mapping[str, set[str]],
    runner: Callable[[str], Awaitable[Any]],
    *,
    drain_on_error: bool = False,
) -> None:
    """Run nodes respecting dependencies, maximally concurrently.

    On failure, new nodes stop being scheduled. If ``drain_on_error`` is true,
    already running nodes are allowed to finish so their results are recorded;
    otherwise they are cancelled immediately.
    """
    pending = set(deps)
    done: set[str] = set()
    running: dict[asyncio.Future[Any], str] = {}
    first_error: BaseException | None = None

    while pending or running:
        if first_error is None:
            ready = sorted(
                node for node in pending if deps.get(node, set()) <= done
            )
            for node in ready:
                pending.remove(node)
                task = asyncio.ensure_future(runner(node))
                running[task] = node
        if not running:
            if first_error is not None:
                break
            raise RecipeError(
                "Unable to schedule recipe nodes (unresolved dependency cycle)"
            )
        finished, _ = await asyncio.wait(
            running.keys(), return_when=asyncio.FIRST_COMPLETED
        )
        for task in finished:
            node = running.pop(task)
            done.add(node)
            if task.cancelled():
                continue
            exc = task.exception()
            if exc is not None and first_error is None:
                first_error = exc
        if first_error is not None and not drain_on_error:
            for task in running:
                task.cancel()
            if running:
                await asyncio.gather(*running.keys(), return_exceptions=True)
            raise first_error
    if first_error is not None:
        raise first_error


async def _run_dag_collect(
    deps: Mapping[str, set[str]],
    runner: Callable[[str], Awaitable[Any]],
) -> list[_NodeFailure]:
    """Run independent nodes in parallel, collecting all node failures.

    Nodes whose dependencies failed are skipped because their inputs are
    unavailable. All other independent branches still run to completion.
    """
    pending = set(deps)
    done: set[str] = set()
    failed: set[str] = set()
    failures: dict[str, _NodeFailure] = {}
    running: dict[asyncio.Future[Any], str] = {}

    while pending or running:
        blocked = {
            node
            for node in pending
            if deps.get(node, set()) & failed
        }
        if blocked:
            pending -= blocked
            failed |= blocked
        ready = sorted(
            node for node in pending if deps.get(node, set()) <= done
        )
        for node in ready:
            pending.remove(node)
            running[asyncio.ensure_future(runner(node))] = node
        if not running:
            break
        finished, _ = await asyncio.wait(
            running.keys(), return_when=asyncio.FIRST_COMPLETED
        )
        for task in finished:
            node = running.pop(task)
            if task.cancelled():
                continue
            exc = task.exception()
            if exc is None:
                done.add(node)
                continue
            failure = (
                exc
                if isinstance(exc, _NodeFailure)
                else _NodeFailure("object", node, exc)
            )
            failures[node] = failure
            failed.add(node)
    return [failures[node] for node in sorted(failures)]


def _extract_known_ids(previous: Any) -> dict[str, str]:
    if previous is None:
        return {}
    if isinstance(previous, RunReport):
        return previous.object_ids
    if isinstance(previous, Mapping):
        direct = previous.get("object_ids")
        if isinstance(direct, Mapping):
            return {
                str(key): str(value)
                for key, value in direct.items()
                if value is not None
            }
        objects = previous.get("objects")
        if isinstance(objects, Mapping):
            ids: dict[str, str] = {}
            for key, value in objects.items():
                if isinstance(value, Mapping):
                    ext = value.get("external_id", value.get("id"))
                else:
                    ext = getattr(value, "external_id", None)
                if ext is not None:
                    ids[str(key)] = str(ext)
            return ids
        ids = {}
        for key, value in previous.items():
            if isinstance(value, str):
                ids[str(key)] = value
            elif hasattr(value, "external_id") and value.external_id is not None:
                ids[str(key)] = str(value.external_id)
        return ids
    if hasattr(previous, "object_ids"):
        obj_ids = previous.object_ids
        if isinstance(obj_ids, Mapping):
            return {str(k): str(v) for k, v in obj_ids.items() if v is not None}
    raise InputError(f"Unsupported previous_report value: {previous!r}")


def _compute_changes(
    spec: ObjectSpec,
    payload: Mapping[str, Any],
    current: Mapping[str, Any],
) -> tuple[dict[str, FieldChange], dict[str, Any], dict[str, Any]]:
    desired_norm: Mapping[str, Any] = dict(payload)
    current_norm: Mapping[str, Any] = dict(current)
    if spec.normalize is not None:
        try:
            desired_norm = spec.normalize(desired_norm)
            current_norm = spec.normalize(current_norm)
        except Exception as exc:
            raise RecipeError(
                f"Normalization failed for object {spec.key!r}: {exc}"
            ) from exc
        if not isinstance(desired_norm, Mapping) or not isinstance(
            current_norm, Mapping
        ):
            raise RecipeError(
                f"Normalize for object {spec.key!r} must return a mapping"
            )
    desired_norm = dict(desired_norm)
    current_norm = dict(current_norm)
    keys = (
        list(spec.compare_fields)
        if spec.compare_fields is not None
        else list(desired_norm.keys())
    )
    changes: dict[str, FieldChange] = {}
    for name in keys:
        if name not in desired_norm:
            continue
        new_value = desired_norm[name]
        present = name in current_norm
        old_value = current_norm.get(name)
        if not present or old_value != new_value:
            changes[name] = FieldChange(before=old_value, after=new_value)
    return changes, desired_norm, current_norm


@dataclasses.dataclass
class _PreparedObject:
    """Non-mutating preflight result for one object."""

    spec: ObjectSpec
    deferred: bool = False
    unchanged: ObjectResult | None = None
    existing: TargetRecord | None = None
    current: dict[str, Any] | None = None
    changes: dict[str, FieldChange] | None = None
    mutation_action: Action | None = None
    mutation_payload: dict[str, Any] | None = None


class _Run:
    def __init__(
        self,
        recipe: Recipe,
        mode: ExecutionMode,
        target: TargetPort | None,
        previous_report: Any,
    ) -> None:
        self.recipe = recipe
        self.mode = mode
        self.target = target
        self.report = RunReport(recipe=recipe.name, mode=mode)
        self.ctx = Context()
        self.ctx.report = self.report
        self.known_ids = _extract_known_ids(previous_report)
        self.specs: dict[str, ObjectSpec] = {}
        self.prepared: dict[str, _PreparedObject] = {}

    def _fail(
        self,
        code: str,
        message: str,
        *,
        stage: Stage | None = None,
        node: str | None = None,
        object_type: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> RunReport:
        self.report.errors.append(
            RunError(
                code=code,
                message=message,
                stage=stage or self.report.stage,
                node=node,
                object_type=object_type,
                details=details or {},
            )
        )
        self.report.status = RunStatus.FAILED
        return self.report

    async def _invoke_hook(self, name: str, *args: Any) -> Any:
        fn = getattr(self.recipe.hooks, name, None)
        if fn is None:
            return None
        try:
            return await _maybe_await(fn(*args))
        except HookError:
            raise
        except Exception as exc:
            raise HookError(name, exc) from exc

    async def _invoke_optional_hook(
        self,
        name: str,
        *args: Any,
        stage: Stage,
        node: str | None = None,
        object_type: str | None = None,
    ) -> None:
        try:
            await self._invoke_hook(name, *args)
        except HookError as exc:
            self.report.warnings.append(
                RunError(
                    code="hook_error",
                    message=str(exc),
                    stage=stage,
                    node=node,
                    object_type=object_type,
                    details={"hook": exc.hook},
                )
            )

    async def _target_call(
        self,
        operation: str,
        method_name: str,
        *args: Any,
        object_type: str | None = None,
        external_id: str | None = None,
    ) -> Any:
        if self.target is None:
            raise TargetError(
                "No target adapter configured",
                operation=operation,
                object_type=object_type,
                external_id=external_id,
            )
        fn = getattr(self.target, method_name)
        try:
            return await _maybe_await(fn(*args))
        except TargetError:
            raise
        except Exception as exc:
            raise TargetError(
                f"Target {operation} failed: {exc}",
                operation=operation,
                object_type=object_type,
                external_id=external_id,
                cause=exc,
            ) from exc

    def _store_result(self, result: ObjectResult) -> None:
        self.ctx.objects[result.key] = result
        self.report.objects[result.key] = result

    async def execute(self, raw_inputs: Any) -> RunReport:
        try:
            validated_inputs = prepare_inputs(
                self.recipe.inputs_schema, raw_inputs
            )
        except Exception as exc:
            return self._fail(
                "input_invalid",
                str(exc) or type(exc).__name__,
                stage=Stage.INPUTS,
            )
        self.ctx.inputs = validated_inputs

        self.report.stage = Stage.HOOKS
        try:
            await self._invoke_hook("before_run", self.ctx)
        except HookError as exc:
            return self._fail(
                "hook_error",
                str(exc),
                stage=Stage.HOOKS,
                details={"hook": exc.hook},
            )

        self.report.stage = Stage.COMPUTED
        try:
            graph = build_graph(self.recipe)
        except CycleError as exc:
            return self._fail(
                "cycle_detected",
                str(exc),
                stage=Stage.COMPUTED,
                details={"cycle": exc.cycle},
            )
        except DependencyError as exc:
            return self._fail(
                "dependency_error", str(exc), stage=Stage.COMPUTED
            )
        except RecipeError as exc:
            return self._fail(
                "invalid_recipe", str(exc), stage=Stage.COMPUTED
            )

        computed_specs = {node.name: node for node in self.recipe.computed}

        async def run_computed(name: str) -> None:
            spec = computed_specs[name]
            try:
                value = await _maybe_await(spec.fn(self.ctx))
            except Exception as exc:
                raise _NodeFailure("computed", name, exc) from exc
            self.ctx.computed[name] = value

        try:
            await _run_dag(graph.computed_deps, run_computed)
        except _NodeFailure as failure:
            cause = failure.cause
            return self._fail(
                "computed_failed",
                f"Computed {failure.key!r} failed: {cause}",
                stage=Stage.COMPUTED,
                node=failure.key,
                details={
                    "error_type": type(cause).__name__,
                    "cause": str(cause),
                },
            )

        self.report.stage = Stage.VALIDATIONS
        validation_errors: list[RunError] = []
        for validation in self.recipe.validations:
            message: str | None = None
            try:
                outcome = await _maybe_await(validation.fn(self.ctx))
                if outcome is False:
                    message = (
                        validation.message
                        or f"Validation {validation.name!r} failed"
                    )
                elif isinstance(outcome, str) and outcome:
                    message = outcome
            except ValidationError as exc:
                message = str(exc) or (
                    validation.message
                    or f"Validation {validation.name!r} failed"
                )
            except Exception as exc:
                message = f"{type(exc).__name__}: {exc}"
            if message is not None:
                validation_errors.append(
                    RunError(
                        code="validation_failed",
                        message=message,
                        stage=Stage.VALIDATIONS,
                        node=validation.name,
                        details={"validation": validation.name},
                    )
                )
        if validation_errors:
            self.report.errors.extend(validation_errors)
            self.report.status = RunStatus.FAILED
            return self.report

        if self.mode is ExecutionMode.VALIDATE:
            return await self._finish()

        if self.target is None:
            return self._fail(
                "target_missing",
                "ExecutionMode.PLAN/APPLY requires a target adapter",
                stage=Stage.OBJECTS,
            )

        self.report.stage = Stage.OBJECTS
        self.specs = {spec.key: spec for spec in self.recipe.objects}

        async def run_plan_object(key: str) -> None:
            spec = self.specs[key]
            try:
                await self._plan_object(spec)
            except _NodeFailure:
                raise
            except Exception as exc:
                raise _NodeFailure("object", key, exc) from exc

        if self.mode is ExecutionMode.PLAN:
            self.ctx.allow_missing_object_ids = True
            failures = await _run_dag_collect(
                graph.object_deps, run_plan_object
            )
            if failures:
                return self._fail_nodes(failures)
            return await self._finish()

        # APPLY phase 1: run every non-mutating check across the object DAG,
        # collecting all errors before any create/update is performed.
        self.ctx.allow_missing_object_ids = False
        self.ctx.use_planned_placeholders = True

        async def run_preflight_object(key: str) -> None:
            spec = self.specs[key]
            try:
                self.prepared[key] = await self._preflight_object(spec)
            except _NodeFailure:
                raise
            except Exception as exc:
                raise _NodeFailure("object", key, exc) from exc

        failures = await _run_dag_collect(
            graph.object_deps, run_preflight_object
        )
        if failures:
            return self._fail_nodes(failures)

        # APPLY phase 2: only mutate once preflight is completely clean.
        self.ctx.use_planned_placeholders = False

        async def run_apply_object(key: str) -> None:
            spec = self.specs[key]
            try:
                await self._apply_prepared_object(self.prepared[key])
            except _NodeFailure:
                raise
            except Exception as exc:
                raise _NodeFailure("object", key, exc) from exc

        try:
            await _run_dag(
                graph.object_deps, run_apply_object, drain_on_error=True
            )
        except _NodeFailure as failure:
            return self._fail_nodes([failure])

        return await self._finish()

    def _fail_nodes(self, failures: list[_NodeFailure]) -> RunReport:
        for failure in failures:
            self.report.errors.append(self._failure_to_error(failure))
        self.report.status = RunStatus.FAILED
        return self.report

    def _failure_to_error(self, failure: _NodeFailure) -> RunError:
        cause = failure.cause
        spec = self.specs.get(failure.key)
        object_type = spec.object_type if spec is not None else None
        details: dict[str, Any] = {"error_type": type(cause).__name__}
        if isinstance(cause, HookError):
            code = "hook_error"
            details["hook"] = cause.hook
        elif isinstance(cause, TargetError):
            code = "target_error"
            details["operation"] = cause.operation
            if cause.external_id is not None:
                details["external_id"] = cause.external_id
        elif isinstance(cause, ResolutionError):
            code = "resolution_failed"
        elif isinstance(cause, RecipeError):
            code = "invalid_recipe"
        else:
            code = "object_failed"
        return RunError(
            code=code,
            message=f"Object {failure.key!r} failed: {cause}",
            stage=Stage.OBJECTS,
            node=failure.key,
            object_type=object_type,
            details=details,
        )

    async def _finish(self) -> RunReport:
        self.report.stage = Stage.DONE
        self.report.status = RunStatus.OK
        await self._invoke_optional_hook(
            "after_run", self.ctx, self.report, stage=Stage.HOOKS
        )
        return self.report

    def _resolve_payload(self, spec: ObjectSpec) -> dict[str, Any]:
        resolved = self.ctx.resolve(spec.fields)
        if not isinstance(resolved, Mapping):
            raise ResolutionError(
                f"Fields of object {spec.key!r} must resolve to a mapping"
            )
        payload = dict(resolved)
        if spec.lookup_fields is not None:
            missing = [
                name for name in spec.lookup_fields if name not in payload
            ]
            if missing:
                raise ResolutionError(
                    f"Object {spec.key!r} lookup_fields missing from payload: "
                    + ", ".join(missing)
                )
        return payload

    async def _discover(
        self, spec: ObjectSpec, payload: Mapping[str, Any]
    ) -> TargetRecord | None:
        existing: TargetRecord | None = None
        known_id = self.known_ids.get(spec.key)
        if known_id is not None:
            existing = await self._target_call(
                "get_current",
                "get_current",
                spec.object_type,
                known_id,
                object_type=spec.object_type,
                external_id=known_id,
            )
            if existing is not None and not isinstance(existing, TargetRecord):
                raise TargetError(
                    "get_current must return a TargetRecord or None",
                    operation="get_current",
                    object_type=spec.object_type,
                    external_id=known_id,
                )
        if existing is None and spec.lookup_fields is not None:
            lookup_match = {
                name: payload[name] for name in spec.lookup_fields
            }
            existing = await self._target_call(
                "lookup",
                "lookup",
                spec.object_type,
                lookup_match,
                object_type=spec.object_type,
            )
            if existing is not None and not isinstance(existing, TargetRecord):
                raise TargetError(
                    "lookup must return a TargetRecord or None",
                    operation="lookup",
                    object_type=spec.object_type,
                )
        return existing

    def _build_update_payload(
        self,
        spec: ObjectSpec,
        payload: Mapping[str, Any],
        changes: Mapping[str, FieldChange],
    ) -> dict[str, Any]:
        if spec.update_payload == "changes":
            return {
                name: payload[name] for name in changes if name in payload
            }
        return dict(payload)

    async def _before_mutation(
        self, spec: ObjectSpec, payload: dict[str, Any]
    ) -> dict[str, Any]:
        changed = await self._invoke_hook(
            "before_mutation", self.ctx, spec, payload
        )
        if changed is None:
            return payload
        if not isinstance(changed, Mapping):
            raise HookError(
                "before_mutation",
                TypeError("before_mutation must return a mapping or None"),
            )
        return dict(changed)

    async def _perform_update(
        self,
        spec: ObjectSpec,
        existing: TargetRecord,
        changes: dict[str, FieldChange],
        update_payload: dict[str, Any],
        current_data: dict[str, Any],
    ) -> None:
        record = await self._target_call(
            "update",
            "update",
            spec.object_type,
            existing.id,
            update_payload,
            object_type=spec.object_type,
            external_id=existing.id,
        )
        if not isinstance(record, TargetRecord) or not record.id:
            raise TargetError(
                "update must return a TargetRecord with an id",
                operation="update",
                object_type=spec.object_type,
                external_id=existing.id,
            )
        result = ObjectResult(
            key=spec.key,
            object_type=spec.object_type,
            action=Action.UPDATED,
            external_id=record.id,
            changes=changes,
            payload=update_payload,
            current=dict(record.data) if record.data else current_data,
        )
        self._store_result(result)
        await self._invoke_optional_hook(
            "after_mutation",
            self.ctx,
            spec,
            result,
            stage=Stage.OBJECTS,
            node=spec.key,
            object_type=spec.object_type,
        )

    async def _perform_create(
        self, spec: ObjectSpec, create_payload: dict[str, Any]
    ) -> None:
        record = await self._target_call(
            "create",
            "create",
            spec.object_type,
            create_payload,
            object_type=spec.object_type,
        )
        if not isinstance(record, TargetRecord) or not record.id:
            raise TargetError(
                "create must return a TargetRecord with an id",
                operation="create",
                object_type=spec.object_type,
            )
        result = ObjectResult(
            key=spec.key,
            object_type=spec.object_type,
            action=Action.CREATED,
            external_id=record.id,
            changes={
                name: FieldChange(before=None, after=value)
                for name, value in create_payload.items()
            },
            payload=create_payload,
            current=dict(record.data) if record.data else dict(create_payload),
        )
        self._store_result(result)
        await self._invoke_optional_hook(
            "after_mutation",
            self.ctx,
            spec,
            result,
            stage=Stage.OBJECTS,
            node=spec.key,
            object_type=spec.object_type,
        )

    async def _plan_object(self, spec: ObjectSpec) -> None:
        try:
            payload = self._resolve_payload(spec)
        except UnresolvedObjectError as exc:
            self._store_result(
                ObjectResult(
                    key=spec.key,
                    object_type=spec.object_type,
                    action=Action.BLOCKED,
                    external_id=None,
                    blocked_by=(exc.object_key,),
                )
            )
            return

        existing = await self._discover(spec, payload)
        if existing is not None:
            current_data = dict(existing.data)
            changes, _, _ = _compute_changes(spec, payload, current_data)
            if not changes:
                self._store_result(
                    ObjectResult(
                        key=spec.key,
                        object_type=spec.object_type,
                        action=Action.UNCHANGED,
                        external_id=existing.id,
                        changes={},
                        payload=payload,
                        current=current_data,
                    )
                )
                return
            self._store_result(
                ObjectResult(
                    key=spec.key,
                    object_type=spec.object_type,
                    action=Action.PLANNED_UPDATE,
                    external_id=existing.id,
                    changes=changes,
                    payload=payload,
                    current=current_data,
                )
            )
            return

        _, desired_norm, _ = _compute_changes(spec, payload, {})
        changes = {
            name: FieldChange(before=None, after=value)
            for name, value in desired_norm.items()
        }
        self._store_result(
            ObjectResult(
                key=spec.key,
                object_type=spec.object_type,
                action=Action.PLANNED_CREATE,
                external_id=None,
                changes=changes,
                payload=payload,
                current=None,
            )
        )

    async def _preflight_object(self, spec: ObjectSpec) -> _PreparedObject:
        payload = self._resolve_payload(spec)
        if has_planned_id(payload):
            # Full discovery/diff/normalization is deferred until real parent
            # ids exist in the apply phase; resolution and lookup_fields were
            # already validated by _resolve_payload above.
            self.ctx.objects[spec.key] = ObjectResult(
                key=spec.key,
                object_type=spec.object_type,
                action=Action.PLANNED_CREATE,
                external_id=None,
                payload=payload,
            )
            return _PreparedObject(spec=spec, deferred=True)

        existing = await self._discover(spec, payload)
        if existing is not None:
            current_data = dict(existing.data)
            changes, _, _ = _compute_changes(spec, payload, current_data)
            if not changes:
                result = ObjectResult(
                    key=spec.key,
                    object_type=spec.object_type,
                    action=Action.UNCHANGED,
                    external_id=existing.id,
                    changes={},
                    payload=payload,
                    current=current_data,
                )
                self.ctx.objects[spec.key] = result
                return _PreparedObject(spec=spec, unchanged=result)
            update_payload = self._build_update_payload(
                spec, payload, changes
            )
            update_payload = await self._before_mutation(spec, update_payload)
            self.ctx.objects[spec.key] = ObjectResult(
                key=spec.key,
                object_type=spec.object_type,
                action=Action.PLANNED_UPDATE,
                external_id=existing.id,
                changes=changes,
                payload=payload,
                current=current_data,
            )
            return _PreparedObject(
                spec=spec,
                existing=existing,
                current=current_data,
                changes=changes,
                mutation_action=Action.UPDATED,
                mutation_payload=update_payload,
            )

        create_payload = await self._before_mutation(spec, dict(payload))
        self.ctx.objects[spec.key] = ObjectResult(
            key=spec.key,
            object_type=spec.object_type,
            action=Action.PLANNED_CREATE,
            external_id=None,
            payload=payload,
        )
        return _PreparedObject(
            spec=spec,
            mutation_action=Action.CREATED,
            mutation_payload=create_payload,
        )

    async def _apply_object(self, spec: ObjectSpec) -> None:
        payload = self._resolve_payload(spec)
        existing = await self._discover(spec, payload)
        if existing is not None:
            current_data = dict(existing.data)
            changes, _, _ = _compute_changes(spec, payload, current_data)
            if not changes:
                self._store_result(
                    ObjectResult(
                        key=spec.key,
                        object_type=spec.object_type,
                        action=Action.UNCHANGED,
                        external_id=existing.id,
                        changes={},
                        payload=payload,
                        current=current_data,
                    )
                )
                return
            update_payload = self._build_update_payload(spec, payload, changes)
            update_payload = await self._before_mutation(spec, update_payload)
            await self._perform_update(
                spec, existing, changes, update_payload, current_data
            )
            return
        create_payload = await self._before_mutation(spec, dict(payload))
        await self._perform_create(spec, create_payload)

    async def _apply_prepared_object(self, prepared: _PreparedObject) -> None:
        spec = prepared.spec
        if prepared.deferred:
            await self._apply_object(spec)
            return
        if prepared.unchanged is not None:
            self._store_result(prepared.unchanged)
            return
        if prepared.mutation_action is Action.UPDATED:
            assert prepared.existing is not None
            assert prepared.changes is not None
            assert prepared.mutation_payload is not None
            assert prepared.current is not None
            await self._perform_update(
                spec,
                prepared.existing,
                prepared.changes,
                prepared.mutation_payload,
                prepared.current,
            )
            return
        assert prepared.mutation_payload is not None
        await self._perform_create(spec, prepared.mutation_payload)


class Engine:
    """Async recipe execution engine."""

    def __init__(self, target: TargetPort | None = None) -> None:
        self.target = target

    async def run(
        self,
        recipe: Recipe,
        inputs: Mapping[str, Any] | None = None,
        *,
        mode: ExecutionMode = ExecutionMode.APPLY,
        target: TargetPort | None = None,
        previous_report: RunReport | Mapping[str, Any] | None = None,
    ) -> RunReport:
        if not isinstance(mode, ExecutionMode):
            mode = ExecutionMode(mode)
        effective_target = target if target is not None else self.target
        run = _Run(recipe, mode, effective_target, previous_report)
        report = await run.execute(inputs)
        if not report.ok:
            on_error = recipe.hooks.on_error
            if on_error is not None:
                for error in report.errors:
                    try:
                        await _maybe_await(on_error(run.ctx, error))
                    except Exception:
                        pass
        return report

    def run_sync(
        self,
        recipe: Recipe,
        inputs: Mapping[str, Any] | None = None,
        *,
        mode: ExecutionMode = ExecutionMode.APPLY,
        target: TargetPort | None = None,
        previous_report: RunReport | Mapping[str, Any] | None = None,
    ) -> RunReport:
        return asyncio.run(
            self.run(
                recipe,
                inputs,
                mode=mode,
                target=target,
                previous_report=previous_report,
            )
        )


async def run_recipe(
    recipe: Recipe,
    inputs: Mapping[str, Any] | None = None,
    *,
    target: TargetPort | None = None,
    mode: ExecutionMode = ExecutionMode.APPLY,
    previous_report: RunReport | Mapping[str, Any] | None = None,
) -> RunReport:
    """Convenience wrapper around ``Engine.run``."""
    return await Engine(target).run(
        recipe,
        inputs,
        mode=mode,
        previous_report=previous_report,
    )


__all__ = ["Engine", "run_recipe", "prepare_inputs"]
