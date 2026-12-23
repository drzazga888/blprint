"""Asynchronous recipe execution engine."""

from __future__ import annotations

import asyncio
import dataclasses
import inspect
import types
import typing
from collections.abc import Awaitable, Callable, Mapping
from typing import Any, get_args, get_origin, get_type_hints

from .context import Context
from .dag import build_graph
from .errors import (
    CycleError,
    DependencyError,
    HookError,
    InputError,
    RecipeError,
    ResolutionError,
    TargetError,
    ValidationError,
)
from .model import FieldChange, ObjectSpec, Recipe, TargetRecord
from .ports import TargetPort
from .report import (
    Action,
    ExecutionMode,
    ObjectResult,
    Phase,
    RunError,
    RunReport,
    RunStatus,
)


class _NodeFailure(Exception):
    def __init__(self, kind: str, key: str, cause: BaseException) -> None:
        super().__init__(str(cause))
        self.kind = kind
        self.key = key
        self.cause = cause


def _is_typed_dict(schema: Any) -> bool:
    return (
        isinstance(schema, type)
        and issubclass(schema, dict)
        and hasattr(schema, "__required_keys__")
        and hasattr(schema, "__optional_keys__")
    )


def _matches_annotation(value: Any, annotation: Any) -> bool:
    if annotation is Any or annotation is object:
        return True
    origin = get_origin(annotation)
    if origin in (typing.Union, types.UnionType):
        return any(_matches_annotation(value, arg) for arg in get_args(annotation))
    if origin is typing.Literal:
        return value in get_args(annotation)
    if origin in (list, set, frozenset, tuple, dict):
        if not isinstance(value, origin):
            return False
        args = get_args(annotation)
        if not args:
            return True
        if origin is tuple:
            if len(args) == 2 and args[1] is Ellipsis:
                return all(_matches_annotation(item, args[0]) for item in value)
            return len(value) == len(args) and all(
                _matches_annotation(item, arg)
                for item, arg in zip(value, args)
            )
        if origin is dict:
            if len(args) != 2:
                return True
            return all(
                _matches_annotation(k, args[0])
                and _matches_annotation(v, args[1])
                for k, v in value.items()
            )
        return all(_matches_annotation(item, args[0]) for item in value)
    try:
        return isinstance(value, annotation)
    except TypeError:
        return True


def _validate_typed_dict(schema: type, raw: Mapping[str, Any]) -> dict[str, Any]:
    try:
        hints = get_type_hints(schema)
    except Exception:
        hints = dict(getattr(schema, "__annotations__", {}))
    required = set(getattr(schema, "__required_keys__", ()))
    optional = set(getattr(schema, "__optional_keys__", ()))
    missing = sorted(required - set(raw))
    if missing:
        raise InputError(
            "Missing required input(s): " + ", ".join(repr(name) for name in missing)
        )
    allowed = required | optional
    for name, value in raw.items():
        if name not in allowed:
            raise InputError(f"Unexpected input: {name!r}")
        annotation = hints.get(name)
        if annotation is not None and not _matches_annotation(value, annotation):
            raise InputError(
                f"Input {name!r} has invalid type: expected {annotation!r}"
            )
    return dict(raw)


def prepare_inputs(schema: Any, raw: Any) -> Any:
    """Validate/normalize raw inputs according to ``inputs_schema``."""
    if raw is None:
        raw = {}
    if not isinstance(raw, Mapping):
        raise InputError("Recipe inputs must be a mapping")
    data = dict(raw)
    if schema is None:
        return data
    if _is_typed_dict(schema):
        return _validate_typed_dict(schema, data)
    if isinstance(schema, type) and dataclasses.is_dataclass(schema):
        try:
            return schema(**data)
        except (TypeError, ValueError) as exc:
            raise InputError(str(exc)) from exc
    model_validate = getattr(schema, "model_validate", None)
    if callable(model_validate):
        try:
            return model_validate(data)
        except InputError:
            raise
        except Exception as exc:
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
) -> None:
    """Run nodes respecting dependencies, maximally concurrently, abort on error."""
    pending = set(deps)
    done: set[str] = set()
    running: dict[asyncio.Future[Any], str] = {}
    first_error: BaseException | None = None

    while pending or running:
        ready = sorted(
            node for node in pending if deps.get(node, set()) <= done
        )
        for node in ready:
            pending.remove(node)
            task = asyncio.ensure_future(runner(node))
            running[task] = node
        if not running:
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
        if first_error is not None:
            for task in running:
                task.cancel()
            if running:
                await asyncio.gather(*running.keys(), return_exceptions=True)
            raise first_error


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
        # Plain mapping {object_key: external_id}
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
    ignored = set(spec.ignore_fields)
    changes: dict[str, FieldChange] = {}
    for name in keys:
        if name in ignored or name not in desired_norm:
            continue
        new_value = desired_norm[name]
        present = name in current_norm
        old_value = current_norm.get(name)
        if not present or old_value != new_value:
            changes[name] = FieldChange(before=old_value, after=new_value)
    return changes, desired_norm, current_norm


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

    def _fail(
        self,
        code: str,
        message: str,
        *,
        phase: Phase | None = None,
        node: str | None = None,
        object_type: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> RunReport:
        self.report.errors.append(
            RunError(
                code=code,
                message=message,
                phase=phase or self.report.phase,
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
                phase=Phase.INPUTS,
            )
        self.ctx.inputs = validated_inputs

        self.report.phase = Phase.HOOKS
        try:
            await self._invoke_hook("before_run", self.ctx)
        except HookError as exc:
            return self._fail(
                "hook_error",
                str(exc),
                phase=Phase.HOOKS,
                details={"hook": exc.hook},
            )

        self.report.phase = Phase.COMPUTED
        try:
            graph = build_graph(self.recipe)
        except CycleError as exc:
            return self._fail(
                "cycle_detected",
                str(exc),
                phase=Phase.COMPUTED,
                details={"cycle": exc.cycle},
            )
        except DependencyError as exc:
            return self._fail(
                "dependency_error", str(exc), phase=Phase.COMPUTED
            )
        except RecipeError as exc:
            return self._fail(
                "invalid_recipe", str(exc), phase=Phase.COMPUTED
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
                phase=Phase.COMPUTED,
                node=failure.key,
                details={
                    "error_type": type(cause).__name__,
                    "cause": str(cause),
                },
            )

        self.report.phase = Phase.VALIDATIONS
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
                        phase=Phase.VALIDATIONS,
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
                "ExecutionMode.PREVALIDATE/APPLY requires a target adapter",
                phase=Phase.OBJECTS,
            )

        self.report.phase = Phase.OBJECTS
        self.ctx.allow_missing_object_ids = self.mode is ExecutionMode.PREVALIDATE
        self.specs = {spec.key: spec for spec in self.recipe.objects}

        async def run_object(key: str) -> None:
            spec = self.specs[key]
            try:
                await self._process_object(spec)
            except _NodeFailure:
                raise
            except Exception as exc:
                raise _NodeFailure("object", key, exc) from exc

        try:
            await _run_dag(graph.object_deps, run_object)
        except _NodeFailure as failure:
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
            return self._fail(
                code,
                f"Object {failure.key!r} failed: {cause}",
                phase=Phase.OBJECTS,
                node=failure.key,
                object_type=object_type,
                details=details,
            )

        return await self._finish()

    async def _finish(self) -> RunReport:
        self.report.phase = Phase.DONE
        self.report.status = RunStatus.OK
        try:
            await self._invoke_hook("after_run", self.ctx, self.report)
        except HookError as exc:
            self.report.status = RunStatus.FAILED
            self.report.phase = Phase.HOOKS
            self.report.errors.append(
                RunError(
                    code="hook_error",
                    message=str(exc),
                    phase=Phase.HOOKS,
                    details={"hook": exc.hook},
                )
            )
        return self.report

    async def _process_object(self, spec: ObjectSpec) -> None:
        resolved_fields = self.ctx.resolve(spec.fields)
        if not isinstance(resolved_fields, Mapping):
            raise ResolutionError(
                f"Fields of object {spec.key!r} must resolve to a mapping"
            )
        payload = dict(resolved_fields)

        lookup_match: dict[str, Any] | None = None
        if spec.match is not None:
            resolved_match = self.ctx.resolve(spec.match)
            if not isinstance(resolved_match, Mapping):
                raise ResolutionError(
                    f"Match of object {spec.key!r} must resolve to a mapping"
                )
            lookup_match = dict(resolved_match)
        elif spec.lookup_fields is not None:
            missing = [
                name for name in spec.lookup_fields if name not in payload
            ]
            if missing:
                raise ResolutionError(
                    f"Object {spec.key!r} lookup_fields missing from payload: "
                    + ", ".join(missing)
                )
            lookup_match = {name: payload[name] for name in spec.lookup_fields}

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
        if existing is None and lookup_match is not None:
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

        if existing is not None:
            current_data = dict(existing.data)
            changes, desired_norm, current_norm = _compute_changes(
                spec, payload, current_data
            )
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
            if self.mode is ExecutionMode.PREVALIDATE:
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

            if spec.update_payload == "changes":
                update_payload: dict[str, Any] = {
                    name: payload[name]
                    for name in changes
                    if name in payload
                }
            else:
                update_payload = dict(payload)
            changed = await self._invoke_hook(
                "before_mutation", self.ctx, spec, update_payload
            )
            if changed is not None:
                if not isinstance(changed, Mapping):
                    raise HookError(
                        "before_mutation",
                        TypeError("before_mutation must return a mapping or None"),
                    )
                update_payload = dict(changed)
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
            await self._invoke_hook("after_mutation", self.ctx, spec, result)
            return

        if self.mode is ExecutionMode.PREVALIDATE:
            _, desired_norm, _ = _compute_changes(spec, payload, {})
            ignored = set(spec.ignore_fields)
            changes = {
                name: FieldChange(before=None, after=value)
                for name, value in desired_norm.items()
                if name not in ignored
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
            return

        create_payload = dict(payload)
        changed = await self._invoke_hook(
            "before_mutation", self.ctx, spec, create_payload
        )
        if changed is not None:
            if not isinstance(changed, Mapping):
                raise HookError(
                    "before_mutation",
                    TypeError("before_mutation must return a mapping or None"),
                )
            create_payload = dict(changed)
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
        await self._invoke_hook("after_mutation", self.ctx, spec, result)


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
