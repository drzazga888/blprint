"""One recipe run: evaluates scopes, decides, and applies.

A run works on a tree of *scopes* (the root recipe and its nested recipes) and
makes two passes over it. The **preflight** pass decides what to do with every
object using reads only. The **apply** pass executes those decisions, and
re-evaluates the ones that preflight could not make (values only known after
apply) or that were invalidated by a mutation made in between.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import hashlib
import inspect
import json
from collections.abc import Callable, Collection, Iterable, Mapping
from typing import TYPE_CHECKING, Any

from .compare import same
from .context import Context, ResourceIdentity, ScopeState
from .dag import Graph, RecipeIndex, build_graph, check_key
from .errors import (
    CheckpointError,
    CycleError,
    DependencyError,
    HookError,
    InputError,
    LifecycleError,
    RecipeError,
    ResolutionError,
    ResumeError,
    SkippedDependencyError,
    TargetError,
    UncertainCreateError,
    UnresolvedObjectError,
    ValidationError,
)
from .events import EventType, RunEvent
from .model import (
    ObjectGroup,
    ObjectSpec,
    PatchSpec,
    Recipe,
    RecipeSpec,
)
from .nodes import Aborted, Node, Scope, maybe_await
from .objects import ObjectReconciler
from .redact import Redactor, json_safe
from .report import (
    Action,
    CollectionResult,
    ExecutionMode,
    KnownObject,
    ObjectResult,
    RecipeResult,
    RunError,
    RunReport,
    RunStatus,
    Stage,
)
from .scheduler import NeedsDependencies, run_dag
from .values import MISSING, Unknown, collect_unknowns, strip_unset

if TYPE_CHECKING:  # pragma: no cover
    from .engine import Engine


class RunFailure(Exception):
    """Carries already converted errors up to the run."""

    def __init__(self, errors: list[RunError]) -> None:
        super().__init__("; ".join(error.message for error in errors))
        self.errors = errors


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
    if isinstance(schema, type) and (
        dataclasses.is_dataclass(schema) or hasattr(schema, "__blprint_inputs__")
    ):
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


def _check_input_names(schema: Any, raw: Any) -> None:
    """Report wrong input names even if some values are not known yet."""
    if not isinstance(schema, type) or not isinstance(raw, Mapping):
        return
    if dataclasses.is_dataclass(schema) or hasattr(schema, "__blprint_inputs__"):
        try:
            inspect.signature(schema).bind(**raw)
        except TypeError as exc:
            raise InputError(str(exc)) from exc


def parse_previous(previous: Any) -> tuple[RunReport | None, dict[str, KnownObject]]:
    """Accept a report, its dict form, or a plain ``{address: id}`` mapping."""
    if previous is None:
        return None, {}
    if isinstance(previous, Mapping):
        if "recipe" in previous and isinstance(previous.get("objects"), Mapping):
            previous = RunReport.from_dict(previous)
        else:
            nested = previous.get("object_ids", previous.get("objects"))
            source = nested if isinstance(nested, Mapping) else previous
            ids: dict[str, KnownObject] = {}
            for key, value in source.items():
                if isinstance(value, Mapping):
                    value = value.get("external_id", value.get("id"))
                else:
                    value = getattr(value, "external_id", value)
                if value is not None:
                    ids[str(key)] = KnownObject(external_id=str(value))
            return None, ids
    if isinstance(previous, RunReport):
        return previous, previous.known_objects
    raise InputError(f"Unsupported previous_report value: {previous!r}")


class Run:
    def __init__(
        self,
        engine: "Engine",
        recipe: Recipe,
        mode: ExecutionMode,
        targets: Mapping[str, Any],
        previous: Any,
        request_id: str | None,
        services: Any,
        resume: bool,
        allow_recreate: Collection[str] = (),
    ) -> None:
        self.engine = engine
        self.recipe = recipe
        self.mode = mode
        self.targets = targets
        self.previous = previous
        self.resume = resume
        self.allow_recreate = frozenset(allow_recreate)
        self.redactor = Redactor()
        self.report = RunReport(
            recipe=recipe.name,
            mode=mode,
            request_id=request_id,
            recipe_version=recipe.version,
            _redactor=self.redactor,
        )
        self.services = services
        self.limits = engine._limits()
        self.known: dict[str, KnownObject] = {}
        self.objects = ObjectReconciler(self)
        self.scopes: list[Scope] = []
        self.applying = False
        self.abort = False
        self._save_lock = asyncio.Lock()
        self._can_save = False
        self.root: Scope | None = None

    # --- Errors and events ------------------------------------------------

    def _error(
        self,
        code: str,
        message: str,
        *,
        stage: Stage,
        node: str | None = None,
        object_type: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> RunError:
        return RunError(
            code=code,
            message=self.redactor.text(message),
            stage=stage,
            node=node,
            object_type=object_type,
            details=self.redactor.data(details or {}),
        )

    def _node_error(self, node: Node, cause: BaseException) -> RunError:
        details: dict[str, Any] = {"error_type": type(cause).__name__}
        code = "object_failed"
        if isinstance(cause, HookError):
            code = "hook_error"
            details["hook"] = cause.hook
        elif isinstance(cause, TargetError):
            code = "target_error"
            details["operation"] = cause.operation
            if cause.external_id is not None:
                details["external_id"] = cause.external_id
        else:
            for kind, name in (
                (CycleError, "cycle_detected"),
                (DependencyError, "dependency_error"),
                (RecipeError, "invalid_recipe"),
                (ResolutionError, "resolution_failed"),
                (UncertainCreateError, "create_uncertain"),
                (LifecycleError, "lifecycle_violation"),
                (ResumeError, "resume_incompatible"),
                (CheckpointError, "checkpoint_failed"),
            ):
                if isinstance(cause, kind):
                    code = name
                    break
        return self._error(
            code,
            f"Object {node.address!r} failed: {cause}",
            stage=Stage.OBJECTS,
            node=node.address,
            object_type=getattr(node.spec, "object_type", None),
            details=details,
        )

    async def emit(self, type_: EventType, **values: Any) -> None:
        if not self.engine.subscribers:
            return
        event = RunEvent(
            type=type_,
            recipe=self.recipe.name,
            request_id=self.report.request_id,
            **values,
        )
        for subscriber in self.engine.subscribers:
            try:
                await maybe_await(subscriber(event))
            except Exception as exc:
                self._warn("event_error", f"Event subscriber failed: {exc}")

    def _warn(self, code: str, message: str, **values: Any) -> None:
        values.setdefault("stage", self.report.stage)
        self.report.warnings.append(self._error(code, message, **values))

    # --- Hooks and user functions -----------------------------------------

    async def hook(self, scope: Scope, name: str, *args: Any) -> Any:
        fn = getattr(scope.recipe.hooks, name, None)
        if fn is None:
            return None
        try:
            return await maybe_await(fn(*args))
        except HookError:
            raise
        except Exception as exc:
            raise HookError(name, exc) from exc

    async def optional_hook(
        self, scope: Scope, name: str, *args: Any, **error: Any
    ) -> None:
        try:
            await self.hook(scope, name, *args)
        except HookError as exc:
            self._warn("hook_error", str(exc), details={"hook": exc.hook}, **error)

    async def call(self, fn: Callable[..., Any], ctx: Context[Any], *args: Any) -> Any:
        """Call user code; returns ``Unknown`` if it needed an unknown value.

        A failure after unknown values were handed out is attributed to them:
        libraries reject the placeholder in ways we cannot foresee, and the
        call is repeated once the real values exist.
        """
        ctx._touched.clear()
        try:
            return await maybe_await(fn(ctx, *args))
        except (SkippedDependencyError, ValidationError):
            raise
        except Exception as exc:
            if isinstance(exc, UnresolvedObjectError):
                return Unknown(exc.object_key, exc.path)
            if ctx._touched:
                return ctx._touched[0]
            raise

    def context(self, scope: Scope, node: Node | None = None) -> Context[Any]:
        if node is None:
            return Context(_state=scope.state)
        return Context(
            _state=scope.state,
            _identity=self.identity(node.key, node.address),
            _allowed=frozenset(node.deps | node.item_deps),
            _source=f"Object {node.address!r}",
        )

    def identity(self, key: str, address: str) -> ResourceIdentity:
        path = f"{self.recipe.name}.{address}"

        def uuid() -> str:
            if self.report.request_id is None:
                # Without it, runs with different inputs would share ids and
                # overwrite each other's objects.
                raise ResolutionError(
                    "resource.uuid needs a stable request_id: "
                    "engine.run(..., request_id=...)"
                )
            return self.engine.identity(self.report.request_id, path)

        return ResourceIdentity(key=key, path=path, uuid=uuid)

    # --- Run --------------------------------------------------------------

    async def execute(self, raw_inputs: Any) -> RunReport:
        await self.emit(EventType.RUN_STARTED)
        try:
            await self._execute(raw_inputs)
        except RunFailure as failure:
            self.report.errors.extend(failure.errors)
        except Aborted:
            self.report.errors.append(
                self._error(
                    "cancelled",
                    "The run was cancelled; in-flight mutations were completed",
                    stage=self.report.stage,
                )
            )
        self._sort_objects()
        if self.report.errors:
            self.report.status = RunStatus.FAILED
        else:
            self.report.stage = Stage.DONE
            # Nested recipes first, like their objects.
            for scope in reversed(self.scopes):
                await self._after_run(scope)
        self._update_carried()
        if self.mode is ExecutionMode.APPLY and self._can_save:
            try:
                await self.save_checkpoint()
            except CheckpointError as exc:
                self.report.errors.append(
                    self._error("checkpoint_failed", str(exc), stage=self.report.stage)
                )
                self.report.status = RunStatus.FAILED
        await self._call_on_error()
        await self.emit(EventType.RUN_COMPLETED)
        return self.report

    def _sort_objects(self) -> None:
        """Report objects in recipe order instead of completion order."""
        order: dict[str, int] = {}

        def visit(scope: Scope, node: Node) -> None:
            order[node.address] = len(order)
            items = scope.expansions.get(node.key, {}).values()
            if isinstance(node.spec, ObjectGroup):
                for item in items:
                    visit(scope, item)
            child = scope.children.get(node.address)
            if child is not None:
                visit_all(child)

        def visit_all(scope: Scope) -> None:
            for key in scope.index.objects:
                visit(scope, self._node(scope, key))

        if self.root is not None:
            visit_all(self.root)
        self.report.objects = dict(
            sorted(
                self.report.objects.items(),
                key=lambda entry: order.get(entry[0], len(order)),
            )
        )

    async def _after_run(self, scope: Scope) -> None:
        report = self.report
        if scope.prefix:
            report = report.scoped(scope.prefix)
            report.recipe = scope.recipe.name
            report.recipe_version = scope.recipe.version
            report.outputs, report.unresolved_outputs = self._known_outputs(
                scope.outputs
            )
        await self.optional_hook(
            scope,
            "after_run",
            self.context(scope),
            report,
            stage=Stage.HOOKS,
            node=scope.prefix or None,
        )

    async def _call_on_error(self) -> None:
        roots = self.scopes or ([self.root] if self.root else [])
        for scope in roots:
            on_error = scope.recipe.hooks.on_error
            if on_error is None:
                continue
            for error in self.report.errors:
                inside = (error.node or "").startswith(
                    (f"{scope.prefix}.", f"{scope.prefix}[")
                )
                if scope.prefix and not inside:
                    continue
                with contextlib.suppress(Exception):
                    await maybe_await(on_error(self.context(scope), error))

    async def _execute(self, raw_inputs: Any) -> None:
        report = self.report
        report.stage = Stage.COMPUTED
        try:
            graph = build_graph(self.recipe, self.engine.codecs)
        except RecipeError as exc:
            code = "invalid_recipe"
            details: dict[str, Any] = {}
            if isinstance(exc, CycleError):
                code, details = "cycle_detected", {"cycle": exc.cycle}
            elif isinstance(exc, DependencyError):
                code = "dependency_error"
            raise RunFailure(
                [self._error(code, str(exc), stage=Stage.COMPUTED, details=details)]
            ) from exc

        report.stage = Stage.INPUTS
        await self._load_previous(raw_inputs)
        root = self._new_scope(self.recipe, graph, ("",))
        self.root = root
        await self._open_scope(root, raw_inputs)

        if self.mode is ExecutionMode.VALIDATE:
            errors = await self._validate_children(root)
            if errors:
                raise RunFailure(errors)
            return

        report.stage = Stage.OBJECTS
        if not self.targets and self.recipe.objects:
            raise RunFailure(
                [
                    self._error(
                        "target_missing",
                        "ExecutionMode.PLAN/APPLY requires a target adapter",
                        stage=Stage.OBJECTS,
                    )
                ]
            )

        # Phase 1: every non-mutating check across the whole tree.
        await self._run_scope(root)
        outputs = await self._final_outputs(root)
        if self.mode is ExecutionMode.APPLY:
            # Phase 2: only mutate once preflight is completely clean.
            self.check_abort()
            self.applying = True
            root.state.report = report
            await self._run_scope(root)
            self.check_abort()
            report.stage = Stage.OUTPUTS
            outputs = await self._final_outputs(root)
        report.outputs, report.unresolved_outputs = self._known_outputs(outputs)

    async def _final_outputs(self, root: Scope) -> Any:
        try:
            return await self._outputs(root)
        except Exception as exc:
            raise RunFailure(
                [self._error("output_failed", str(exc), stage=Stage.OUTPUTS)]
            ) from exc

    @staticmethod
    def _known_outputs(outputs: Any) -> tuple[Any, tuple[str, ...]]:
        if not isinstance(outputs, dict):
            return outputs, ()
        unresolved = tuple(
            name for name, value in outputs.items() if collect_unknowns(value)
        )
        known = {k: v for k, v in outputs.items() if k not in unresolved}
        return known, unresolved

    def check_abort(self) -> None:
        if self.abort:
            raise Aborted

    # --- Resume -----------------------------------------------------------

    async def _load_previous(self, raw_inputs: Any) -> None:
        report = self.report
        report.inputs_fingerprint = self._fingerprint(raw_inputs)
        store = self.engine.checkpoint_store
        try:
            if store is not None and self.mode is not ExecutionMode.VALIDATE:
                if report.request_id is None:
                    raise InputError("A checkpoint store requires a request_id")
                if self.previous is None and self.resume:
                    try:
                        self.previous = await maybe_await(store.load(report.request_id))
                    except Exception as exc:
                        raise CheckpointError(f"Cannot load checkpoint: {exc}") from exc
            previous, self.known = parse_previous(self.previous)
            if previous is not None:
                self._check_previous(previous)
            for address in sorted(self.allow_recreate):
                known = self.known.get(address)
                if known is None or not known.uncertain:
                    self._warn(
                        "not_uncertain",
                        f"allow_recreate names {address!r}, which has no "
                        "uncertain create",
                    )
        except (InputError, ResumeError, CheckpointError) as exc:
            code = {
                InputError: "input_invalid",
                ResumeError: "resume_incompatible",
                CheckpointError: "checkpoint_failed",
            }[type(exc)]
            raise RunFailure([self._error(code, str(exc), stage=Stage.INPUTS)]) from exc
        # A deliberately fresh run keeps the old checkpoint until it has
        # something of its own to record.
        self._can_save = store is not None and self.resume

    def _check_previous(self, previous: RunReport) -> None:
        report = self.report
        if previous.recipe != report.recipe:
            raise ResumeError(
                f"The previous report belongs to recipe {previous.recipe!r}, "
                f"not {report.recipe!r}"
            )
        if report.request_id is None:
            report.request_id = previous.request_id
        elif previous.request_id not in (None, report.request_id):
            raise ResumeError(
                f"The previous report belongs to request {previous.request_id!r}, "
                f"not {report.request_id!r}"
            )
        if self.engine.resume_policy is not None:
            reason = self.engine.resume_policy(previous, report)
            if reason:
                raise ResumeError(reason)
            return
        if previous.recipe_version != report.recipe_version:
            self._warn(
                "recipe_version_changed",
                f"Recipe version changed from {previous.recipe_version!r} "
                f"to {report.recipe_version!r} since the previous run",
            )
        if previous.inputs_fingerprint not in (None, report.inputs_fingerprint):
            self._warn("inputs_changed", "Inputs changed since the previous run")

    def _fingerprint(self, raw: Any) -> str | None:
        if not isinstance(raw, Mapping):
            return None
        public = {
            str(key): json_safe(value)
            for key, value in raw.items()
            if key not in self.recipe.sensitive_inputs
        }
        text = json.dumps(public, sort_keys=True)
        return hashlib.sha256(text.encode()).hexdigest()

    def _update_carried(self) -> None:
        self.report.carried = {}
        own = self.report.known_objects
        self.report.carried = {
            address: known
            for address, known in self.known.items()
            if address not in own and self.objects.renamed.get(address) not in own
        }

    async def save_checkpoint(self) -> None:
        store = self.engine.checkpoint_store
        if store is None or self.report.request_id is None:
            return
        self._can_save = True
        async with self._save_lock:
            self._update_carried()
            try:
                await maybe_await(
                    store.save(self.report.request_id, self.report.to_dict())
                )
            except Exception as exc:
                raise CheckpointError(f"Cannot save checkpoint: {exc}") from exc

    # --- Scopes -----------------------------------------------------------

    def _new_scope(
        self, recipe: Recipe, graph: Graph, prefixes: tuple[str, ...]
    ) -> Scope:
        state = ScopeState(
            report=self.report,
            services=self.services,
            request_id=self.report.request_id,
            prefix=prefixes[0],
            objects_unknown=self.mode is ExecutionMode.VALIDATE,
        )
        return Scope(
            recipe=recipe,
            graph=graph,
            index=RecipeIndex(recipe, self.engine.codecs),
            state=state,
            prefixes=prefixes,
        )

    async def _open_scope(self, scope: Scope, raw: Any) -> Unknown | None:
        """Evaluate inputs, computed values, and validations.

        May be called again once unknown inputs became known; what was already
        evaluated is kept unless a known input changed. Returns an ``Unknown``
        if the inputs as a whole cannot be evaluated yet.
        """
        root = not scope.prefix
        node = scope.prefix or None
        recipe = scope.recipe
        report = self.report
        unknown = collect_unknowns(raw)
        if isinstance(raw, Mapping):
            self.redactor.add_paths(raw, recipe.sensitive_inputs)
        try:
            if unknown:
                _check_input_names(recipe.inputs_schema, raw)
            try:
                inputs = prepare_inputs(recipe.inputs_schema, raw)
            except Exception:
                # Recipe classes handle unknown values themselves, so their
                # errors are always about values that are known.
                if unknown and not hasattr(recipe.inputs_schema, "__blprint_inputs__"):
                    return unknown[0]
                raise
        except Exception as exc:
            raise RunFailure(
                [
                    self._error(
                        "input_invalid",
                        str(exc) or type(exc).__name__,
                        stage=Stage.INPUTS,
                        node=node,
                    )
                ]
            ) from exc
        for name in recipe.sensitive_inputs:
            value = (
                inputs.get(name)
                if isinstance(inputs, Mapping)
                else getattr(inputs, name, None)
            )
            self.redactor.add(value)

        if scope.opened:
            scope.generation += 1
            before = scope.raw_inputs
            if set(before) != set(raw) or any(
                not collect_unknowns(value) and not same(value, raw[key])
                for key, value in before.items()
            ):
                scope.state.computed.clear()
                scope.validated.clear()
        else:
            scope.opened = True
            self.scopes.append(scope)
        scope.raw_inputs = dict(raw or {})
        scope.state.inputs = inputs
        await self.emit(EventType.INPUTS_VALIDATED, address=node)

        if root:
            report.stage = Stage.HOOKS
        if not scope.before_run_done:
            ctx = self.context(scope)
            try:
                outcome = await self.call(
                    lambda c: self.hook(scope, "before_run", c), ctx
                )
            except HookError as exc:
                raise RunFailure(
                    [
                        self._error(
                            "hook_error",
                            str(exc),
                            stage=Stage.HOOKS,
                            node=node,
                            details={"hook": exc.hook},
                        )
                    ]
                ) from exc
            if isinstance(outcome, Unknown):
                return outcome
            scope.before_run_done = True

        if root:
            report.stage = Stage.COMPUTED
        await self._compute(scope)
        if root:
            report.stage = Stage.VALIDATIONS
        await self._validate(scope)
        return None

    async def _compute(self, scope: Scope) -> None:
        computed = scope.state.computed

        async def run(name: str) -> None:
            if name in computed and name not in scope.provisional:
                return
            spec = scope.index.computed[name]
            ctx = self.context(scope)
            try:
                value = await self.call(spec.fn, ctx)
            except Exception as exc:
                address = scope.state.address(name)
                raise RunFailure(
                    [
                        self._error(
                            "computed_failed",
                            f"Computed {address!r} failed: {exc}",
                            stage=Stage.COMPUTED,
                            node=address,
                            details={
                                "error_type": type(exc).__name__,
                                "cause": str(exc),
                            },
                        )
                    ]
                ) from exc
            computed[name] = value
            scope.provisional.discard(name)
            if (
                ctx._touched
                or collect_unknowns(value)
                or scope.graph.computed_deps[name] & scope.provisional
            ):
                scope.provisional.add(name)
            await self.emit(EventType.COMPUTED, address=scope.state.address(name))

        failures = await run_dag(scope.graph.computed_deps, run, on_failure="cancel")
        for failure in failures.values():
            raise failure

    async def _validate(self, scope: Scope) -> None:
        errors: list[RunError] = []
        for validation in scope.recipe.validations:
            if validation.name in scope.validated:
                continue
            fallback = validation.message or f"Validation {validation.name!r} failed"
            message: str | None = None
            ctx = self.context(scope)
            try:
                outcome = await self.call(validation.fn, ctx)
                if isinstance(outcome, Unknown):
                    if self.mode is not ExecutionMode.APPLY:
                        self._warn(
                            "validation_deferred",
                            f"Validation {validation.name!r} needs "
                            f"{outcome.path}, which is only known after apply",
                            stage=Stage.VALIDATIONS,
                            node=scope.state.address(validation.name),
                        )
                    continue
                if outcome is False:
                    message = fallback
                elif isinstance(outcome, str) and outcome:
                    message = outcome
            except ValidationError as exc:
                message = str(exc) or fallback
            except Exception as exc:
                message = f"{type(exc).__name__}: {exc}"
            if message is None:
                if not ctx._touched and not scope.provisional:
                    scope.validated.add(validation.name)
                continue
            errors.append(
                self._error(
                    "validation_failed",
                    message,
                    stage=Stage.VALIDATIONS,
                    node=scope.state.address(validation.name),
                    details={"validation": validation.name},
                )
            )
        if errors:
            raise RunFailure(errors)

    async def _outputs(self, scope: Scope) -> Any:
        """Resolve declared outputs against the final state of all objects."""
        ctx: Context[Any] = Context(
            _state=dataclasses.replace(scope.state, latest=self.objects.latest)
        )
        outputs: dict[str, Any] = {}
        for name, value in scope.recipe.outputs.items():
            if callable(value):
                outputs[name] = await self.call(value, ctx)
            else:
                outputs[name] = ctx.resolve(value)
        if scope.recipe.outputs_schema is None or collect_unknowns(outputs):
            return outputs
        try:
            return prepare_inputs(scope.recipe.outputs_schema, outputs)
        except InputError as exc:
            raise ResolutionError(
                f"Outputs of recipe {scope.recipe.name!r} are invalid: {exc}"
            ) from exc

    async def _validate_children(self, scope: Scope) -> list[RunError]:
        """VALIDATE mode: check nested recipes and collection keys."""
        errors: list[RunError] = []
        nodes = [self._node(scope, key) for key in scope.index.objects]
        while nodes:
            node = nodes.pop(0)
            try:
                if isinstance(node.spec, ObjectGroup):
                    items = await self._expand(node)
                    if isinstance(items, dict):
                        nodes[:0] = items.values()
                elif isinstance(node.spec, RecipeSpec):
                    child = await self._child(node)
                    if isinstance(child, Scope):
                        errors += await self._validate_children(child)
            except RunFailure as failure:
                errors += failure.errors
            except Exception as exc:
                errors.append(self._node_error(node, exc))
        return errors

    async def _run_scope(self, scope: Scope) -> None:
        """Run the current phase for all objects of a scope."""
        nodes = {key: self._node(scope, key) for key in scope.index.objects}

        async def run(key: str) -> None:
            node = nodes[key]
            scope.state.objects[key] = await self._run_node(node)

        failures = await run_dag(
            {key: node.deps | node.item_deps for key, node in nodes.items()},
            run,
            on_failure="drain" if self.applying else "collect",
            stopped=lambda: self.abort,
        )
        self._raise_failures(failures, nodes)

    def _raise_failures(
        self, failures: Mapping[str, BaseException], nodes: Mapping[str, Node]
    ) -> None:
        errors: list[RunError] = []
        for key in sorted(failures):
            failure = failures[key]
            if isinstance(failure, RunFailure):
                errors += failure.errors
            elif isinstance(failure, Exception) and not isinstance(failure, Aborted):
                errors.append(self._node_error(nodes[key], failure))
        if errors:
            raise RunFailure(errors)
        if failures:
            raise Aborted

    # --- Nodes ------------------------------------------------------------

    def _node(self, scope: Scope, key: str) -> Node:
        """Return the node of a sibling key; created once per run."""
        nodes = scope.nodes
        if key not in nodes:
            spec = scope.index.objects[key]
            keys = (key, *getattr(spec, "aliases", ()))
            addresses = [
                f"{prefix}.{name}" if prefix else name
                for prefix in scope.prefixes
                for name in keys
            ]
            nodes[key] = Node(
                spec=spec,
                scope=scope,
                key=key,
                address=addresses[0],
                former=tuple(addresses[1:]),
                deps=scope.graph.object_deps[key],
            )
        return nodes[key]

    def is_current(self, node: Node) -> bool:
        """True if everything the last evaluation was based on still holds."""
        objects = node.scope.state.objects
        return node.generation == node.scope.generation and all(
            node.basis.get(key, MISSING) is objects.get(key)
            for key in node.deps | node.item_deps
        )

    def set_basis(self, node: Node) -> None:
        objects = node.scope.state.objects
        node.generation = node.scope.generation
        node.basis = {key: objects.get(key) for key in node.deps | node.item_deps}

    async def _run_node(self, node: Node) -> Any:
        """Run the current phase of one node and return its outcome."""
        self.check_abort()
        try:
            if isinstance(node.spec, ObjectGroup):
                return await self._run_group(node)
            if isinstance(node.spec, RecipeSpec):
                return await self._run_recipe(node)
            if self.applying:
                return await self.objects.apply(node)
            return await self.objects.preflight(node)
        except (NeedsDependencies, Aborted):
            raise
        except RunFailure:
            self.abort = self.abort or self.applying
            raise
        except Exception as exc:
            self.abort = self.abort or self.applying
            error = self._node_error(node, exc)
            await self.emit(
                EventType.OBJECT_FAILED,
                address=node.address,
                object_type=error.object_type,
                error=error,
            )
            raise RunFailure([error]) from exc

    def result(self, node: Node, action: Action, **values: Any) -> ObjectResult:
        spec = node.spec
        kinds = {PatchSpec: "patch", ObjectGroup: "group", RecipeSpec: "recipe"}
        values.setdefault("object_type", getattr(spec, "object_type", ""))
        values.setdefault("target", getattr(spec, "target", None))
        if not isinstance(values["target"], str):
            values["target"] = None
        return ObjectResult(
            key=node.address,
            action=action,
            kind=kinds.get(type(spec), "object"),
            depends_on=tuple(
                sorted(
                    node.scope.state.address(key) for key in node.deps | node.item_deps
                )
            ),
            _sensitive=getattr(spec, "sensitive_fields", ()),
            _redactor=self.redactor,
            **values,
        )

    def blocked(
        self,
        node: Node,
        unknowns: Iterable[Unknown],
        data: dict[str, Any] | None = None,
    ) -> ObjectResult:
        unknowns = list(unknowns)
        if self.applying:
            raise ResolutionError(
                "Values are still unknown after apply: "
                + ", ".join(sorted({item.path for item in unknowns}))
            )
        return self.result(
            node,
            Action.BLOCKED,
            blocked_by=tuple(dict.fromkeys(item.address for item in unknowns)),
            unresolved=tuple(dict.fromkeys(item.path for item in unknowns)),
            _data=data,
        )

    def skipped(self, node: Node, reason: str) -> ObjectResult:
        return self.result(node, Action.SKIPPED, reason=reason)

    async def record(self, result: ObjectResult) -> ObjectResult:
        """Add a result to the report (all of PLAN; final results of APPLY)."""
        if self.applying or self.mode is ExecutionMode.PLAN:
            self.report.objects[result.key] = result
            await self.emit(
                EventType.OBJECT_COMPLETED
                if self.applying
                else EventType.OBJECT_PLANNED,
                address=result.key,
                object_type=result.object_type,
                action=result.action,
                external_id=result.external_id,
            )
        return result

    async def value(self, value: Any, ctx: Context[Any]) -> Any:
        """Resolve a constant, reference, or function."""
        if callable(value) and not isinstance(value, Mapping):
            return await self.call(value, ctx)
        return ctx.resolve(value)

    async def condition(self, node: Node, ctx: Context[Any]) -> ObjectResult | None:
        """Evaluate ``when``; returns a result if the node must not run."""
        when = node.spec.when
        if when is True:
            return None
        value = await self.value(when, ctx)
        if isinstance(value, Unknown):
            return self.blocked(node, [value])
        return None if value else self.skipped(node, "condition is false")

    def skip_or_raise(self, node: Node, exc: SkippedDependencyError) -> ObjectResult:
        if node.spec.on_skipped_dependency == "skip":
            return self.skipped(node, f"dependency {exc.object_key!r} was skipped")
        raise exc

    # --- Collections ------------------------------------------------------

    async def _run_group(self, node: Node) -> Any:
        items: Any = node.scope.expansions.get(node.key)
        static = {key: node.basis.get(key, MISSING) for key in node.deps}
        objects = node.scope.state.objects
        if (
            items is None
            or node.generation != node.scope.generation
            or any(objects.get(key) is not seen for key, seen in static.items())
        ):
            self.objects.release(lambda o: o.startswith(f"{node.address}["))
            items = await self._expand(node)
            if isinstance(items, ObjectResult):
                node.scope.expansions.pop(node.key, None)
                return await self.record(items)
            found = {dep for item in items.values() for dep in item.deps} - node.deps
            new = found - node.item_deps
            if node.key in found:
                raise CycleError([f"object:{node.key}", f"object:{node.key}"])
            node.item_deps |= new
            node.scope.expansions[node.key] = items
            self.set_basis(node)
            if new:
                raise NeedsDependencies(new)
        assert isinstance(items, dict)
        limit = asyncio.Semaphore(node.spec.max_concurrency or max(len(items), 1))
        results: dict[str, Any] = {}

        async def run(key: str) -> None:
            async with limit:
                results[key] = await self._run_node(items[key])

        failures = await run_dag(
            {key: set() for key in items},
            run,
            on_failure="drain" if self.applying else "collect",
            stopped=lambda: self.abort,
        )
        self._raise_failures(failures, items)
        return CollectionResult({key: results[key] for key in items})

    async def _expand(self, node: Node) -> dict[str, Node] | ObjectResult:
        spec = node.spec
        ctx = self.context(node.scope, node)
        try:
            stop = await self.condition(node, ctx)
            if stop is not None:
                return stop
            source = await self.value(spec.for_each, ctx)
        except SkippedDependencyError as exc:
            return self.skip_or_raise(node, exc)
        if isinstance(source, Unknown):
            return self.blocked(node, [source])
        if isinstance(source, (str, bytes)) or not hasattr(source, "__iter__"):
            raise RecipeError(
                f"for_each of group {node.key!r} must be a collection, "
                f"got {type(source).__name__}"
            )
        pairs = (
            [(key, value) for key, value in source.items()]
            if isinstance(source, Mapping)
            else [(MISSING, value) for value in source]
        )
        items: dict[str, Node] = {}
        for default_key, item in pairs:
            try:
                key = self._item_key(spec, default_key, item)
                produced = spec.factory(item)
            except UnresolvedObjectError as exc:
                return self.blocked(node, [Unknown(exc.object_key, exc.path)])
            except Exception:
                unknowns = collect_unknowns([default_key, item])
                if unknowns:
                    return self.blocked(node, unknowns)
                raise
            if not isinstance(produced, (ObjectSpec, PatchSpec, RecipeSpec)):
                raise RecipeError(
                    f"The factory of group {node.key!r} must return an "
                    f"ObjectSpec, PatchSpec, or RecipeSpec, got {produced!r}"
                )
            if key in items:
                raise RecipeError(f"Duplicate item key {key!r} in group {node.key!r}")
            produced = dataclasses.replace(produced, key=node.key)
            check_key(produced)
            address = f"{node.address}[{key}]"
            found = node.scope.index.dependencies(produced, f"Object {address!r}")
            items[key] = Node(
                spec=produced,
                scope=node.scope,
                key=key,
                address=address,
                former=tuple(f"{base}[{key}]" for base in node.former),
                deps={name for kind, name in found if kind == "object"} | node.deps,
            )
        return items

    @staticmethod
    def _item_key(spec: ObjectGroup, default: Any, item: Any) -> str:
        if spec.item_key is not None:
            key = spec.item_key(item)
        elif default is not MISSING:
            key = default
        else:
            key = item
        if isinstance(key, Unknown):
            raise key.error()
        if isinstance(key, bool) or not isinstance(key, (str, int)):
            if spec.item_key is None:
                raise RecipeError(
                    f"Group {spec.key!r} needs item_key for {type(item).__name__} items"
                )
            if key is None:
                raise RecipeError(f"item_key of group {spec.key!r} returned None")
        if not str(key):
            raise RecipeError(f"Empty item key in group {spec.key!r}")
        return str(key)

    # --- Nested recipes ---------------------------------------------------

    async def _child(self, node: Node) -> Scope | ObjectResult:
        """Evaluate a nested recipe up to (not including) its objects."""
        spec = node.spec
        ctx = self.context(node.scope, node)
        try:
            stop = await self.condition(node, ctx)
            if stop is not None:
                return stop
            raw = await self.value(spec.inputs, ctx)
        except SkippedDependencyError as exc:
            return self.skip_or_raise(node, exc)
        if isinstance(raw, Unknown):
            return self.blocked(node, [raw])
        if isinstance(raw, Mapping):
            raw = strip_unset(raw)
        scope = node.scope.children.get(node.address)
        if scope is None:
            graph = node.scope.graph.children.get(node.key)
            if graph is None or node.scope.index.objects.get(node.key) is not spec:
                graph = build_graph(spec.recipe, self.engine.codecs)
            scope = self._new_scope(spec.recipe, graph, (node.address, *node.former))
            node.scope.children[node.address] = scope
        elif scope.opened and same(scope.raw_inputs, raw):
            return scope
        unknown = await self._open_scope(scope, raw)
        return scope if unknown is None else self.blocked(node, [unknown])

    async def _run_recipe(self, node: Node) -> Any:
        scope = node.scope.children.get(node.address)
        if scope is None or not self.is_current(node):
            child = await self._child(node)
            self.set_basis(node)
            if isinstance(child, ObjectResult):
                return await self.record(child)
            scope = child
        await self._run_scope(scope)
        scope.outputs = await self._outputs(scope)
        return RecipeResult(
            scope.outputs,
            planned=any(item.planned for item in scope.state.objects.values()),
        )


__all__ = ["Run", "RunFailure", "maybe_await", "prepare_inputs", "parse_previous"]
