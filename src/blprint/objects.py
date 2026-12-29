"""Reconciliation of single objects: discover, compare, decide, apply."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Awaitable, Callable, Mapping
from typing import TYPE_CHECKING, Any

from .compare import compute_changes, create_changes, same, update_payload
from .context import Context
from .errors import (
    HookError,
    LifecycleError,
    RecipeError,
    ResolutionError,
    ResumeError,
    SkippedDependencyError,
    TargetAmbiguousMatchError,
    TargetError,
    TargetNotFoundError,
    TargetTimeoutError,
    TargetUnknownOutcomeError,
    UncertainCreateError,
    UnresolvedObjectError,
)
from .events import EventType
from .model import (
    FieldChange,
    Lifecycle,
    MultipleMatches,
    ObjectSpec,
    PatchSpec,
    TargetRecord,
)
from .nodes import Aborted, Decision, Node, ObjectKey, ObjectState, maybe_await
from .report import (
    Action,
    CollectionResult,
    ExecutionMode,
    ObjectResult,
    Stage,
)
from .resilience import PollTimeoutError, poll_until
from .resolve import parse_path
from .values import Unknown, collect_unknowns, strip_unset

if TYPE_CHECKING:  # pragma: no cover
    from .runner import Run


class ObjectReconciler:
    """Decides about and applies the objects and patches of one run.

    Keeps what is known about external objects across all scopes of the run.
    """

    def __init__(self, run: "Run") -> None:
        self.run = run
        self.states: dict[ObjectKey, ObjectState] = {}
        #: External objects and patched fields -> address of their spec.
        self.claims: dict[Any, str] = {}
        #: Object address -> fields its own spec keeps up to date.
        self.managed: dict[str, set[str]] = {}
        #: Object address -> fields that patches are going to change (preflight).
        self.patches: dict[str, dict[str, Any]] = {}
        #: Former address -> address of renamed objects that were found.
        self.renamed: dict[str, str] = {}
        self.object_locks: dict[ObjectKey, asyncio.Lock] = {}

    def release(self, is_owner: Callable[[str], bool]) -> None:
        """Drop the claims of specs that are evaluated again."""
        for claim, owner in list(self.claims.items()):
            if is_owner(owner):
                del self.claims[claim]

    # --- Deciding ----------------------------------------------------

    async def preflight(self, node: Node) -> ObjectResult:
        node.decision = await self._decide(node)
        return await self.run.record(node.decision.result)

    async def _decide(self, node: Node, reuse: Decision | None = None) -> Decision:
        """Decide what to do with an object, without mutating anything.

        ``reuse`` is an earlier decision to keep if the desired state turns out
        to be the same.
        """
        self.run.set_basis(node)
        ctx = self.run.context(node.scope, node)
        try:
            desired = await self._desired(node, ctx)
            if not isinstance(desired, ObjectResult):
                # Checked here so that a bad key fails before any mutation.
                await self.run.value(node.spec.concurrency_key, ctx)
                payload, codec = desired
                ids: tuple[Any, ...]
                if isinstance(node.spec, PatchSpec):
                    ids = self._object_key(self._patch_owner(node)[0])
                else:
                    ids = tuple(
                        None if lookup.id is None else ctx.resolve(lookup.id)
                        for lookup in node.spec.lookups
                    )
                if (
                    reuse is not None
                    and same(reuse.desired, payload)
                    and same(reuse.lookup_ids, ids)
                ):
                    return reuse
            self.release(lambda owner: owner == node.address)
            if isinstance(desired, ObjectResult):
                return Decision(desired)
            if isinstance(node.spec, PatchSpec):
                decision = await self._decide_patch(node, payload, codec)
            else:
                decision = await self._decide_object(node, payload, ids, codec)
            decision.lookup_ids = ids
            return decision
        except SkippedDependencyError as exc:
            return Decision(self.run.skip_or_raise(node, exc))
        except UnresolvedObjectError as exc:
            return Decision(self.run.blocked(node, [Unknown(exc.object_key, exc.path)]))

    async def _desired(
        self, node: Node, ctx: Context[Any]
    ) -> tuple[dict[str, Any], Any] | ObjectResult:
        """Evaluate ``when`` and ``fields`` into ``(payload, codec)``."""
        spec = node.spec
        stop = await self.run.condition(node, ctx)
        if stop is not None:
            return stop
        codecs = self.run.engine.codecs
        value = spec.fields
        codec = codecs.for_type(spec.model) if getattr(spec, "model", None) else None
        # Strings are templates only where the recipe itself contains them, not
        # in data produced by references or functions.
        templates = True
        found = codecs.for_object(value)
        if found is None and not isinstance(value, Mapping):
            templates = False
            value = await self.run.value(value, ctx)
            if value is None and callable(spec.fields):
                return self.run.skipped(node, "fields returned None")
            if isinstance(value, Unknown):
                return self.run.blocked(node, [value])
            found = codecs.for_object(value)
        if found is not None:
            codec = codec or found
            value = found.dump(value)
        if not isinstance(value, Mapping):
            raise ResolutionError(
                f"Fields of object {node.key!r} must resolve to a mapping"
            )
        payload = strip_unset(ctx.resolve(value, templates=templates))
        self.run.redactor.add_paths(payload, spec.sensitive_fields)
        missing = [
            name
            for lookup in getattr(spec, "lookups", ())
            for name in lookup.fields
            if name not in payload
        ]
        if missing:
            raise ResolutionError(
                f"Object {node.key!r} lookup_fields missing from payload: "
                + ", ".join(missing)
            )
        return payload, codec

    async def _decide_object(
        self,
        node: Node,
        payload: dict[str, Any],
        ids: tuple[Any, ...],
        codec: Any,
    ) -> Decision:
        spec: ObjectSpec = node.spec
        self._target(spec.target)
        self.managed[node.address] = _managed_fields(spec, payload)
        unknowns = collect_unknowns([payload, ids])
        if unknowns:
            blocked = self.run.blocked(node, unknowns, payload)
            blocked._codec = codec
            return Decision(blocked)

        existing, ours = await self._discover(node, payload, ids)
        life = spec.lifecycle
        if existing is None:
            pending = [
                key
                for key in sorted(node.deps | node.item_deps)
                if getattr(node.scope.state.objects.get(key), "planned", False)
            ]
            if pending and life in (Lifecycle.READ_ONLY, Lifecycle.UPDATE_ONLY):
                # It may come into existence together with a dependency.
                address = node.scope.state.address
                unknowns = [Unknown(address(k), f"objects.{k}") for k in pending]
                return Decision(self.run.blocked(node, unknowns, payload))
            if life in (Lifecycle.READ_ONLY, Lifecycle.UPDATE_ONLY):
                if spec.missing_ok:
                    return Decision(self.run.skipped(node, "not found"))
                raise LifecycleError(
                    f"No existing {spec.object_type!r} found, and "
                    f"{life.value} does not create it"
                )
            for lookup in spec.lookups:
                if lookup.fields:
                    match = repr([(n, payload[n]) for n in lookup.fields])
                    self._claim(node, ("match", spec.target, spec.object_type, match))
            mutation = await self._before_mutation(node, dict(payload))
            if isinstance(mutation, Unknown):
                return Decision(self.run.blocked(node, [mutation], payload))
            result = self.run.result(
                node,
                Action.PLANNED_CREATE,
                changes=create_changes(spec, payload),
                payload=payload,
                _codec=codec,
            )
            return Decision(result, desired=payload, mutation=mutation)

        if life is Lifecycle.CREATE_ONLY and not ours:
            raise LifecycleError(
                f"{spec.object_type!r} already exists as {existing.id!r}, and "
                "create_only does not adopt it"
            )
        state = self._state(
            (spec.target or "", spec.object_type, existing.id), existing
        )
        self.run.redactor.add_paths(state.data, spec.sensitive_fields)
        if life is Lifecycle.READ_ONLY:
            result = self._existing(
                node, Action.READ, existing.id, state, payload, codec
            )
            return Decision(result, desired=payload)
        self._claim(node, ("id", spec.target or "", spec.object_type, existing.id))
        if life is Lifecycle.UPSERT or life is Lifecycle.UPDATE_ONLY:
            return await self._decide_update(node, existing.id, state, payload, codec)
        result = self._existing(
            node, Action.UNCHANGED, existing.id, state, payload, codec
        )
        return Decision(result, desired=payload)

    async def _decide_patch(
        self, node: Node, payload: dict[str, Any], codec: Any
    ) -> Decision:
        owner, label = self._patch_owner(node)
        if owner.action is Action.SKIPPED:
            raise SkippedDependencyError(label)
        self._own_fields(node, owner, payload)
        self.patches.setdefault(owner.key, {}).update(payload)
        unknowns = collect_unknowns(payload)
        if owner.external_id is None:
            address = node.scope.state.address(label)
            unknowns = [Unknown(address, f"objects.{label}.id"), *unknowns]
        if unknowns:
            blocked = self.run.blocked(node, unknowns, payload)
            blocked.object_type, blocked.target = owner.object_type, owner.target
            blocked._patched = owner.key
            return Decision(blocked)
        assert owner.external_id is not None
        # This state includes mutations already made by this run. Changes that
        # are only planned so far cannot overlap with ours.
        state = self.states[self._object_key(owner)]
        decision = await self._decide_update(
            node, owner.external_id, state, payload, codec
        )
        decision.result.object_type = owner.object_type
        decision.result.target = owner.target
        decision.result._patched = owner.key
        decision.result._version = state.version
        return decision

    async def _decide_update(
        self,
        node: Node,
        external_id: str,
        state: ObjectState,
        payload: dict[str, Any],
        codec: Any,
    ) -> Decision:
        spec = node.spec
        changes = compute_changes(spec, payload, state.data)
        if not changes:
            result = self._existing(
                node, Action.UNCHANGED, external_id, state, payload, codec
            )
            return Decision(result, desired=payload, state_version=state.version)
        mutation = await self._before_mutation(
            node, update_payload(spec, payload, changes, state.data)
        )
        if isinstance(mutation, Unknown):
            blocked = self.run.blocked(node, [mutation], payload)
            blocked.external_id = external_id
            return Decision(blocked)
        result = self.run.result(
            node,
            Action.PLANNED_UPDATE,
            external_id=external_id,
            changes=changes,
            payload=payload,
            current=dict(state.data),
            _data={**state.data, **mutation},
            _codec=codec,
        )
        return Decision(
            result,
            desired=payload,
            mutation=mutation,
            state_version=state.version,
        )

    def _existing(
        self,
        node: Node,
        action: Action,
        external_id: str,
        state: ObjectState,
        payload: dict[str, Any],
        codec: Any,
    ) -> ObjectResult:
        result = self.run.result(
            node,
            action,
            external_id=external_id,
            payload=payload,
            current=dict(state.data),
            _codec=codec,
        )
        self._load_value(result)
        return result

    def _load_value(self, result: ObjectResult) -> None:
        if result._codec is None:
            return
        # Targets do not return write-only fields such as passwords.
        payload = result.payload or {}
        data = {**payload, "id": result.external_id, **result.data}
        try:
            result.value = result._codec.load(data)
        except Exception as exc:
            raise ResolutionError(
                f"Cannot load {result.object_type!r} {result.external_id!r} "
                f"into its model: {exc}"
            ) from exc

    async def _before_mutation(
        self, node: Node, payload: dict[str, Any]
    ) -> dict[str, Any] | Unknown:
        """Run the hook; ``Unknown`` if it needs a value known after apply."""
        if (
            self.run.mode is ExecutionMode.PLAN
            or node.scope.recipe.hooks.before_mutation is None
        ):
            return payload
        ctx = self.run.context(node.scope, node)
        changed = await self.run.call(
            lambda c: self.run.hook(
                node.scope, "before_mutation", c, node.spec, payload
            ),
            ctx,
        )
        if changed is None:
            changed = payload
        if isinstance(changed, Unknown):
            return changed
        if not isinstance(changed, Mapping):
            raise HookError(
                "before_mutation",
                TypeError("before_mutation must return a mapping or None"),
            )
        self.run.redactor.add_paths(changed, node.spec.sensitive_fields)
        unknowns = collect_unknowns(changed)
        return unknowns[0] if unknowns else dict(changed)

    # --- State and ownership -----------------------------------------

    @staticmethod
    def _object_key(result: ObjectResult) -> ObjectKey:
        return (result.target or "", result.object_type, result.external_id or "")

    def latest(self, result: ObjectResult) -> tuple[Mapping[str, Any], bool]:
        """Final attributes, and whether more may still be added."""
        data = result.data
        if not result.planned and result.external_id is not None:
            state = self.states.get(self._object_key(result))
            if state is not None:
                data = state.data
        if not self.run.applying and result.key in self.patches:
            return {**data, **self.patches[result.key]}, True
        return data, result.planned

    def _state(self, key: ObjectKey, record: TargetRecord) -> ObjectState:
        """Latest state; a mutation response beats a possibly stale read."""
        state = self.states.get(key)
        if state is None:
            state = self.states[key] = ObjectState(dict(record.data))
        elif state.version == 0:
            state.data = dict(record.data)
        return state

    def _claim(self, node: Node, claim: Any) -> None:
        """Two specs managing one external object would fight or duplicate it."""
        owner = self.claims.setdefault(claim, node.address)
        if owner != node.address:
            raise RecipeError(
                f"{owner!r} and {node.address!r} describe the same external "
                "object; use a PatchSpec for additional changes"
            )

    def _patch_owner(self, node: Node) -> tuple[ObjectResult, str]:
        """Return the current result of the object a patch applies to."""
        segments = parse_path(node.spec.target.path)
        label = segments[1]
        owner = node.scope.state.objects[label]
        if len(segments) > 2 and isinstance(owner, CollectionResult):
            label = f"{label}[{segments[2]}]"
            if segments[2] not in owner.items:
                raise ResolutionError(f"Patch target {label!r} does not exist")
            owner = owner.items[segments[2]]
        if not isinstance(owner, ObjectResult) or owner.kind == "recipe":
            raise RecipeError(f"Patch target {label!r} is not a single object")
        return owner, label

    def _own_fields(
        self, node: Node, owner: ObjectResult, payload: Mapping[str, Any]
    ) -> None:
        """Reject patches of fields that another spec manages."""
        for name in payload:
            shared = name in node.spec.merge_fields
            other = self.claims.setdefault(
                ("patch", owner.key, name), "merge" if shared else node.address
            )
            if other == ("merge" if shared else node.address):
                managed = self.managed.get(owner.key, set())
                # ``name+`` marks a field the owner only merges into.
                if name not in managed and (shared or f"{name}+" not in managed):
                    continue
                other = owner.key
            raise RecipeError(
                f"Field {name!r} of {owner.key!r} is managed by both {other!r} "
                f"and {node.address!r}; the results would never converge. List "
                "it in create_only_fields if the first value is only initial, "
                "or in merge_fields of both"
            )

    # --- Target access and discovery ---------------------------------

    def _target(self, name: str | None) -> Any:
        target = self.run.targets.get(name or "")
        if target is None:
            available = ", ".join(sorted(filter(None, self.run.targets))) or "none"
            raise RecipeError(
                f"Unknown target {name!r} (available: {available})"
                if name
                else "No default target; set ObjectSpec.target "
                f"(available: {available})"
            )
        return target

    async def _target_call(
        self,
        operation: str,
        target: str | None,
        object_type: str,
        *args: Any,
        external_id: str | None = None,
        mutates: bool = False,
    ) -> Any:
        adapter = self._target(target)
        async with self.run.limits.call(target):
            if mutates:
                # The run may have failed while we waited for a free slot.
                self.run.check_abort()
            try:
                return await maybe_await(
                    getattr(adapter, operation)(object_type, *args)
                )
            except TargetError as exc:
                exc.operation = exc.operation or operation
                exc.object_type = exc.object_type or object_type
                exc.external_id = exc.external_id or external_id
                raise
            except Exception as exc:
                timeout = isinstance(exc, (TimeoutError, asyncio.TimeoutError))
                raise (TargetTimeoutError if timeout else TargetError)(
                    f"Target {operation} failed: {exc or type(exc).__name__}",
                    operation=operation,
                    object_type=object_type,
                    external_id=external_id,
                    cause=exc,
                ) from exc

    async def _get_current(
        self, spec: ObjectSpec | ObjectResult, external_id: str
    ) -> TargetRecord | None:
        record = await self._target_call(
            "get_current",
            spec.target,
            spec.object_type,
            external_id,
            external_id=external_id,
        )
        if record is not None and not isinstance(record, TargetRecord):
            raise TargetError(
                "get_current must return a TargetRecord or None",
                operation="get_current",
                object_type=spec.object_type,
                external_id=external_id,
            )
        return record

    async def _discover(
        self, node: Node, payload: dict[str, Any], ids: tuple[Any, ...]
    ) -> tuple[TargetRecord | None, bool]:
        """Find the existing object, and tell whether we created it before."""
        spec: ObjectSpec = node.spec
        known = None
        address = node.address
        if spec.lifecycle is not Lifecycle.READ_ONLY:
            for address in (node.address, *node.former):
                known = self.run.known.get(address)
                if known is not None:
                    break
        if known is not None:
            for label, before, now in (
                ("object type", known.object_type, spec.object_type),
                ("target", known.target, spec.target),
            ):
                if known.object_type is not None and before != now:
                    raise ResumeError(
                        f"The previous run knew {address!r} with {label} "
                        f"{before!r}, but it is now {now!r}; use another key"
                    )
            if address != node.address:
                self.renamed[address] = node.address
        recorded = known.external_id if known is not None else None
        uncertain = known is not None and known.uncertain
        explicit = any(item is not None for item in ids)

        async def find() -> tuple[TargetRecord, bool] | None:
            if recorded is not None and not explicit:
                record = await self._get_current(spec, recorded)
                if record is not None:
                    return record, True
            for lookup, lookup_id in zip(spec.lookups, ids, strict=True):
                record = await self._lookup(node, lookup, lookup_id, payload)
                if record is not None:
                    return record, uncertain or recorded == record.id
            if recorded is not None and explicit:
                # The explicit id has precedence, but it does not exist.
                record = await self._get_current(spec, recorded)
                if record is not None:
                    return record, True
            record = await self._lookup_former(node, payload)
            return None if record is None else (record, True)

        expected = recorded is not None or (
            uncertain and (explicit or spec.rediscoverable)
        )
        found = await self._poll(find, spec.rediscovery_timeout if expected else 0)
        if found is not None:
            return found
        creates = spec.lifecycle not in (Lifecycle.READ_ONLY, Lifecycle.UPDATE_ONLY)
        allowed = {node.address, address} & self.run.allow_recreate
        if uncertain and creates and not allowed and not self._may_repeat(spec):
            # Not finding it proves nothing: reads may lag behind.
            raise UncertainCreateError(
                "An earlier create may have succeeded, but the object cannot be "
                "found. Run again later, or confirm that it does not exist with "
                f"allow_recreate=[{address!r}]"
            )
        return None, False

    @staticmethod
    async def _poll(read: Callable[[], Awaitable[Any]], timeout: float) -> Any:
        """Read once, or until there is a result or time is up."""
        try:
            return await poll_until(read, timeout=timeout)
        except PollTimeoutError:
            return None

    def _may_repeat(self, spec: ObjectSpec) -> bool:
        """True if a create may be sent again although it may have worked."""
        return spec.on_uncertain_create == "create" or bool(
            getattr(self._target(spec.target), "idempotent_create", False)
        )

    async def _lookup(
        self,
        node: Node,
        lookup: Any,
        lookup_id: Any,
        payload: Mapping[str, Any],
    ) -> TargetRecord | None:
        spec: ObjectSpec = node.spec
        if lookup.id is not None:
            if lookup_id is None:
                return None
            return await self._get_current(spec, str(lookup_id))
        if lookup.fn is not None:
            ctx = self.run.context(node.scope, node)
            found = await self.run.call(lookup.fn, ctx, dict(payload))
            if isinstance(found, Unknown):
                raise found.error()
            if isinstance(found, str):
                return await self._get_current(spec, found)
        else:
            found = await self._target_call(
                "lookup",
                spec.target,
                spec.object_type,
                {name: payload[name] for name in lookup.fields},
            )
        records = (
            []
            if found is None
            else list(found)
            if isinstance(found, (list, tuple))
            else [found]
        )
        if not all(isinstance(item, TargetRecord) for item in records):
            raise TargetError(
                "lookup must return a TargetRecord, a sequence of them, or None",
                operation="lookup",
                object_type=spec.object_type,
            )
        if len(records) > 1 and lookup.on_multiple is MultipleMatches.ERROR:
            raise TargetAmbiguousMatchError(
                f"{len(records)} {spec.object_type!r} objects match: "
                + ", ".join(item.id for item in records[:5]),
                operation="lookup",
                object_type=spec.object_type,
            )
        return records[0] if records else None

    async def _lookup_former(
        self, node: Node, payload: Mapping[str, Any]
    ) -> TargetRecord | None:
        """Find a renamed object by the correlation id of its former address."""
        if self.run.report.request_id is None:
            return None
        for address in node.former:
            ctx = self.run.context(node.scope, node)
            object.__setattr__(ctx, "_identity", self.run.identity(node.key, address))
            former = await self._desired(node, ctx)
            if isinstance(former, ObjectResult):
                continue
            for lookup in node.spec.lookups:
                if any(
                    not same(former[0][name], payload[name]) for name in lookup.fields
                ):
                    record = await self._lookup(node, lookup, None, former[0])
                    if record is not None:
                        return record
        return None

    # --- Applying ----------------------------------------------------

    async def apply(self, node: Node) -> ObjectResult:
        ctx = self.run.context(node.scope, node)
        try:
            key = await self.run.value(node.spec.concurrency_key, ctx)
        except ResolutionError:
            key = None  # The decision below reports it, unless it is a skip.
        async with contextlib.AsyncExitStack() as stack:
            if key is not None:
                await stack.enter_async_context(self.run.limits.exclusive(repr(key)))
            if isinstance(node.spec, PatchSpec):
                # Patches of one object are diffed and applied one at a time.
                owner = self._object_key(self._patch_owner(node)[0])
                lock = self.object_locks.setdefault(owner, asyncio.Lock())
                await stack.enter_async_context(lock)
            self.run.check_abort()
            node.decision = decision = await self._current_decision(
                node, recheck=key is not None
            )
            if decision.mutation is None:
                return await self.run.record(decision.result)
            if decision.result.action is Action.PLANNED_CREATE:
                return await self._create(node, decision)
            return await self._update(node, decision)

    async def _current_decision(self, node: Node, *, recheck: bool) -> Decision:
        """Return the preflight decision, re-evaluated if it is outdated.

        ``recheck`` re-evaluates planned writes in any case, because another run
        may have held the concurrency key since preflight.
        """
        decision = node.decision
        if recheck and isinstance(node.spec, PatchSpec):
            await self._reread(self._patch_owner(node)[0])
        if decision is None or decision.result.action is Action.BLOCKED:
            return await self._decide(node)
        if recheck and decision.mutation is not None:
            return await self._decide(node)
        state = self.states.get(self._object_key(decision.result))
        if state is not None and state.version != decision.state_version:
            return await self._decide(node)
        if self.run.is_current(node):
            return decision
        # A dependency may have created this object as a side effect, or changed
        # what a hook reads, so these decisions are made again in any case.
        reusable = decision.mutation is None or (
            decision.result.action is Action.PLANNED_UPDATE
            and node.scope.recipe.hooks.before_mutation is None
        )
        return await self._decide(node, reuse=decision if reusable else None)

    async def _reread(self, owner: ObjectResult) -> None:
        """Refresh the state a patch is compared with."""
        state = self.states.get(self._object_key(owner))
        # The response to our own write is more recent than a lagging read.
        if state is None or state.version or owner.external_id is None:
            return
        record = await self._get_current(owner, owner.external_id)
        if record is not None:
            state.data = dict(record.data)

    async def _update(self, node: Node, decision: Decision) -> ObjectResult:
        planned = decision.result
        assert planned.external_id is not None and decision.mutation is not None
        await self.run.emit(
            EventType.OBJECT_UPDATING,
            address=node.address,
            object_type=planned.object_type,
            external_id=planned.external_id,
        )
        record = await self._target_call(
            "update",
            planned.target,
            planned.object_type,
            planned.external_id,
            decision.mutation,
            external_id=planned.external_id,
            mutates=True,
        )
        if not isinstance(record, TargetRecord) or not record.id:
            raise TargetError(
                "update must return a TargetRecord with an id",
                operation="update",
                object_type=planned.object_type,
                external_id=planned.external_id,
            )
        before = self.states[self._object_key(planned)].data
        return await self._completed(
            node, decision, Action.UPDATED, record, planned.changes, before
        )

    async def _create(self, node: Node, decision: Decision) -> ObjectResult:
        spec: ObjectSpec = node.spec
        mutation = decision.mutation
        assert mutation is not None
        await self.run.emit(
            EventType.OBJECT_CREATING,
            address=node.address,
            object_type=spec.object_type,
        )
        uncertain = self.run.result(
            node,
            Action.UNCERTAIN,
            reason="create was sent, but its outcome is unknown",
        )
        results = self.run.report.objects
        if self.run.engine.checkpoint_store is not None and not self._may_repeat(spec):
            # If we crash right after the target created the object, the next
            # run has to know, so record the attempt first.
            self.run.check_abort()
            results[node.address] = uncertain
            try:
                await self.run.save_checkpoint()
            except BaseException:
                results.pop(node.address, None)  # Nothing was sent.
                raise
        try:
            record = await self._target_call(
                "create", spec.target, spec.object_type, mutation, mutates=True
            )
        except TargetUnknownOutcomeError:
            results[node.address] = uncertain
            record = await self._rediscover(node, decision)
            if record is None:
                raise
        except (Exception, Aborted):
            results.pop(node.address, None)
            raise
        except asyncio.CancelledError:
            results[node.address] = uncertain
            raise
        if not isinstance(record, TargetRecord) or not record.id:
            results[node.address] = uncertain
            raise TargetError(
                "create must return a TargetRecord with an id",
                operation="create",
                object_type=spec.object_type,
            )
        changes = {
            name: FieldChange(before=None, after=value)
            for name, value in mutation.items()
        }
        return await self._completed(
            node, decision, Action.CREATED, record, changes, {}
        )

    async def _rediscover(self, node: Node, decision: Decision) -> TargetRecord | None:
        """Look for an object whose create did not return a clear result."""
        spec: ObjectSpec = node.spec

        async def find() -> TargetRecord | None:
            for lookup in spec.lookups:
                if lookup.id is not None:
                    continue
                # A failing lookup must not hide the original error.
                with contextlib.suppress(Exception):
                    record = await self._lookup(
                        node, lookup, None, decision.desired or {}
                    )
                    if record is not None:
                        return record
            return None

        timeout = spec.rediscovery_timeout if spec.rediscoverable else 0
        return await self._poll(find, timeout)

    async def _completed(
        self,
        node: Node,
        decision: Decision,
        action: Action,
        record: TargetRecord,
        changes: dict[str, FieldChange],
        before: Mapping[str, Any],
    ) -> ObjectResult:
        """Record a successful mutation before anything else can fail."""
        spec = node.spec
        planned = decision.result
        assert decision.mutation is not None
        result = self.run.result(
            node,
            action,
            object_type=planned.object_type,
            target=planned.target,
            external_id=record.id,
            changes=changes,
            payload=decision.mutation,
            _codec=planned._codec,
        )
        key = self._object_key(result)
        state = self.states.setdefault(key, ObjectState({}))
        state.version += 1
        # Targets may answer with a partial record or none at all.
        state.data = {**before, **decision.mutation, **record.data}
        self.run.redactor.add_paths(state.data, spec.sensitive_fields)
        result.current = dict(state.data)
        result._patched, result._version = planned._patched, state.version
        self.run.report.objects[node.address] = result
        await self.run.save_checkpoint()
        if action is Action.CREATED:
            self._claim(node, ("id", *key))

        flag = "create" if action is Action.CREATED else "update"
        if getattr(spec, f"refresh_after_{flag}", False):
            state.data = dict((await self._refresh(spec, result)).data)
            self.run.redactor.add_paths(state.data, spec.sensitive_fields)
            result.current = dict(state.data)
        self._load_value(result)
        await self.run.optional_hook(
            node.scope,
            "after_mutation",
            self.run.context(node.scope, node),
            spec,
            result,
            stage=Stage.OBJECTS,
            node=node.address,
            object_type=result.object_type,
        )
        return await self.run.record(result)

    async def _refresh(self, spec: Any, result: ObjectResult) -> TargetRecord:
        async def read() -> Any:
            return await self._target_call(
                "get_current",
                result.target,
                result.object_type,
                result.external_id,
                external_id=result.external_id,
            )

        try:
            return await poll_until(read, timeout=spec.refresh_timeout)
        except TimeoutError as exc:
            raise TargetNotFoundError(
                f"{result.object_type!r} {result.external_id!r} is not readable "
                f"after it was {result.action.value}",
                operation="get_current",
                object_type=result.object_type,
                external_id=result.external_id,
            ) from exc


def _managed_fields(spec: ObjectSpec, payload: Mapping[str, Any]) -> set[str]:
    """Fields an object spec enforces on every run."""
    if spec.lifecycle not in (Lifecycle.UPSERT, Lifecycle.UPDATE_ONLY):
        return set()
    names = set(payload) - set(spec.create_only_fields)
    if spec.update_payload == "changes" and spec.compare_fields is not None:
        names &= set(spec.compare_fields)
    return {f"{n}+" if n in spec.merge_fields else n for n in names}


__all__ = ["ObjectReconciler"]
