"""Durable task scheduler: reservation, phases, abort, ownership, and finalization.

Port of v1.4.0 ``src/harness/scheduler.ts``. Every task transition is decided and written by one
callback serialized on the Session line: reservation, abort marks, runtime commits, finalization,
and the synchronous step before each phase. Handlers and joins run off the line.
"""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import Awaitable, Callable, Coroutine, Iterator, Mapping, Sequence
from typing import Any, Literal, TypedDict, cast

from ..context import (
    AbortController,
    Context,
    await_with_context,
    with_abort_signal,
    without_abort_signal,
)
from ..errors import ReadOnlySession, error_message, is_failure
from ..ids import ConversationId, TaskId
from ..json import JsonValue, copy_json
from ..session.keys import INTENT_KEY, ROOTS_KEY, owned_key, task_key
from ..session.session import SessionImpl
from ..session.transaction import Transaction
from ..timers import Timers
from ..types import (
    CommitOptions,
    EntryRecord,
    NextTaskState,
    ObservedCommit,
    RunningTask,
    Storage,
    StorageWrite,
    TaskOutcome,
    TaskRecord,
)
from .agent import DEFAULT_RESTART_LIMIT, agent_hooks, last_extension
from .context import (
    ContextRange,
    advance_range,
    demote_missed,
    range_entry,
    read_context_from,
)
from .types import (
    LISTENER,
    Agent,
    AnyTask,
    ConversationHandle,
    RegistryReader,
    RegistrySnapshot,
    ReportFrom,
    ReportInfo,
    ReportReason,
    ReportTask,
    Settings,
    SettledTask,
    TaskInspection,
    Wake,
    host_error,
)
from .util import (
    Waiters,
    closed_error,
    conversation_entries,
    optional_extension,
    rejected,
    resolved,
    scan_all,
)

_SCAN_PAGE_SIZE = 256
LIVE_STATUSES = ("pending", "running", "waiting", "sleeping", "completing")

BlockedReason = Literal["missing_task", "task_too_old", "migration_failed"]
"""Why a task cannot be reserved: no registered definition can take it."""


class _KeptContext(TypedDict):
    """One conversation's kept context range and the idle period that will drop it."""

    range: ContextRange
    #: The Harness time it was first seen idle, ``None`` while the conversation is busy.
    idle_since: int | None
    #: When that idle period ends: fixed when it started, so reading settings again cannot move it.
    expires_at: int | None

AnyTaskRecord = TaskRecord
RunnableTaskRecord = TaskRecord
Checkpoint = dict[str, Any]
ErasedDefinition = Any
ErasedRuntime = Any
ErasedRunningTask = RunningTask

Node = int | str
Up = dict[str, Any]
Scope = dict[str, Any]

#: Report infos of the host callbacks the scheduler reads itself.
REGISTRY = host_error("registry")
SETTINGS = host_error("settings")
ON_WAKE = host_error("onWake")


def conversation_node(conversation_id: ConversationId) -> str:
    return f"c{conversation_id}"


def conversation_of(node: str) -> ConversationId:
    return cast(ConversationId, int(node[1:]))


def parent_node(node: Mapping[str, Any]) -> Node:
    owner = node.get("owner")
    return owner if owner is not None else conversation_node(node["conversationId"])


def node_of(record: Mapping[str, Any]) -> dict[str, Any]:
    node = {"conversationId": record["conversationId"], "background": record["background"]}
    if record.get("owner") is not None:
        node["owner"] = record["owner"]
    return node


def parent_of(node: Mapping[str, Any]) -> Up:
    owner = node.get("owner")
    return {"task": owner} if owner is not None else {"conversation": node["conversationId"]}


def with_abort_mark(record: Mapping[str, Any], reason: str | None = None) -> AnyTaskRecord:
    """The record with an abort mark; the restart count starts over: it now counts the abort handler."""

    result = dict(record)
    result.pop("abortReason", None)
    result.pop("restarts", None)
    result["abortRequested"] = True
    if reason is not None:
        result["abortReason"] = reason
    return cast(AnyTaskRecord, result)


def progressed(record: Mapping[str, Any]) -> AnyTaskRecord:
    """The record without its restart count, as after a state the task committed."""

    if record.get("restarts") is None:
        return cast(AnyTaskRecord, record)
    result = dict(record)
    result.pop("restarts", None)
    return cast(AnyTaskRecord, result)


def blocked_subject(record: Mapping[str, Any]) -> dict[str, Any]:
    """What ``blocked_reason()`` reads of a task; the task graph keeps only this of each record."""

    subject: dict[str, Any] = {
        "id": record["id"],
        "kind": record["kind"],
        "version": record["version"],
        "abortRequested": record["abortRequested"],
        "status": record["state"]["status"],
    }
    if record.get("abortReason") is not None:
        subject["abortReason"] = record["abortReason"]
    if record.get("restarts") is not None:
        subject["restarts"] = record["restarts"]
    return subject


def report_task(task: Any) -> ReportTask:
    """The report info of a task, from a record or an invocation."""

    if isinstance(task, Mapping):
        return {
            "id": cast(TaskId, task.get("id", task.get("taskId"))),
            "kind": cast(str, task["kind"]),
            "conversationId": cast(ConversationId, task.get("conversationId", task.get("conversation_id"))),
        }
    return {
        "id": cast(TaskId, task.task_id),
        "kind": cast(str, task.kind),
        "conversationId": cast(ConversationId, task.conversation_id),
    }


def installer_of(snapshot: RegistrySnapshot, task: AnyTask | None) -> str | None:
    """The extension that installed ``task`` in ``snapshot``, the last one that lists it."""

    if task is None:
        return None
    return last_extension(
        list(snapshot.installed()), lambda installed: any(item is task for item in installed.tasks)
    )


def failed_outcome(record: Mapping[str, Any]) -> bool:
    state = record["state"]
    return state["status"] in ("completing", "terminal") and state["outcome"]["status"] != "completed"


def cancellation_intent(record: Mapping[str, Any]) -> bool:
    return record["state"]["status"] != "terminal" and (
        record.get("abortRequested") is True or failed_outcome(record)
    )


def intent_changes(previous: Mapping[str, Any] | None, next: Mapping[str, Any]) -> bool:
    """Whether a staged record starts, changes, or clears cancellation intent, so a commit that writes
    one also writes the intent set a decision region reads."""

    return (
        bool((previous or {}).get("abortRequested")) is not bool(next.get("abortRequested"))
        or (previous or {}).get("abortReason") != next.get("abortReason")
        or (previous is not None and failed_outcome(previous)) != failed_outcome(next)
        or (previous is not None and cancellation_intent(previous)) != cancellation_intent(next)
    )


def with_state(record: Mapping[str, Any], state: Mapping[str, Any]) -> AnyTaskRecord:
    result = dict(record)
    if state["status"] in ("terminal", "completing"):
        result.pop("memos", None)
        result.pop("restarts", None)
    result["state"] = copy_json(state)
    return cast(AnyTaskRecord, result)


def can_reserve(task: AnyTask, record: Mapping[str, Any]) -> bool:
    definition = task.definition
    return definition.version == record["version"] or (
        definition.version > record["version"] and definition.migrate is not None
    )


_MISSING_MEMO = object()


def memo_of(record: Mapping[str, Any] | None, name: str) -> Any:
    memos = (record or {}).get("memos")
    if not isinstance(memos, Mapping) or name not in memos:
        return _MISSING_MEMO
    return memos[name]


def json_equal(left: Any, right: Any) -> bool:
    if left is right:
        return True
    if isinstance(left, bool) or isinstance(right, bool):
        return type(left) is type(right) and left is right
    if isinstance(left, (int, float)) and isinstance(right, (int, float)):
        return left == right
    if isinstance(left, list) or isinstance(right, list):
        return (
            isinstance(left, list)
            and isinstance(right, list)
            and len(left) == len(right)
            and all(json_equal(a, b) for a, b in zip(left, right, strict=True))
        )
    if not isinstance(left, Mapping) or not isinstance(right, Mapping):
        return type(left) is type(right) and left == right
    return left.keys() == right.keys() and all(json_equal(left[key], right[key]) for key in left)


def _add_to(mapping: dict[Any, set[Any]], key: Any, value: Any) -> None:
    mapping.setdefault(key, set()).add(value)


def _delete_from(mapping: dict[Any, set[Any]], key: Any, value: Any) -> None:
    values = mapping.get(key)
    if values is None:
        return
    values.discard(value)
    if not values:
        del mapping[key]


class _Invocation:
    """One in-memory execution of a task in run or abort mode."""

    __slots__ = (
        "task_id",
        "kind",
        "extension",
        "conversation_id",
        "mode",
        "controller",
        "context",
        "watches",
        "timers",
        "commits",
        "ended",
        "done",
        "finish",
    )

    def __init__(
        self,
        record: Mapping[str, Any],
        mode: Literal["run", "abort"],
        context: Context,
        extension: str | None = None,
    ) -> None:
        self.task_id = cast(TaskId, record["id"])
        self.kind = cast(str, record["kind"])
        self.extension = extension
        self.conversation_id = cast(ConversationId, record["conversationId"])
        self.mode = mode
        self.controller = AbortController()
        self.context = with_abort_signal(self.controller.signal, context)
        self.watches: set[Any] = set()
        self.timers: set[Callable[[], None]] = set()
        self.commits: set[asyncio.Future[Any]] = set()
        self.ended = False
        self.done: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self.done.add_done_callback(lambda future: future.exception() if not future.cancelled() else None)
        self.finish = self._finish

    def _finish(self) -> None:
        if not self.done.done():
            self.done.set_result(None)


def _ended_error(invocation: _Invocation) -> Exception:
    return RuntimeError(f"Task {invocation.task_id} invocation has ended")


def _missing_migration(record: Mapping[str, Any], definition: Any) -> Exception:
    return RuntimeError(
        f"Task {record['kind']} version {definition.version} has no migration from {record['version']}"
    )


#: Terminal states a built-in task commits because it was cut off ``settings.restart_limit`` times, when
#: their outcome does not say so (a failure with ``detail`` ``{reason: restart_limit}`` does), with the
#: message the scheduler reports them ``task_interrupted`` with. Keyed by the identity of the state the
#: phase returns, which is held so no later state can answer to the key: nothing is added to what is
#: stored (``scheduler.ts:3008`` keeps this in a ``WeakMap``, which a dict cannot key).
_ended_by_crashes: dict[int, tuple[str, dict[str, Any]]] = {}


def ended_by_crashes(state: dict[str, Any], message: str) -> dict[str, Any]:
    """``state``, marked as ending its task for crashes (spec §5.4).

    The scheduler reports such a terminal state ``task_interrupted`` with ``message`` whatever its
    outcome: a run that already answered ends ``completed``, without a failure, and still says crashes
    ended it. The mark rides the object the phase returns, never what it stores.
    """

    _ended_by_crashes[id(state)] = (message, state)
    return state


def ended_by_crashes_message(state: Mapping[str, Any]) -> str | None:
    """The message ``state`` was marked with, if it was: a state is read once, so the mark goes with it."""

    marked = _ended_by_crashes.pop(id(state), None)
    if marked is None or marked[1] is not state:
        return None
    return marked[0]


def interruption_of(error: Mapping[str, Any]) -> Literal["restart_limit", "interrupted"] | None:
    """Why a failed outcome's error says crashes ended the task (``detail.reason``), if it does."""

    detail = error.get("detail")
    if not isinstance(detail, Mapping):
        return None
    reason = detail.get("reason")
    return reason if reason in ("restart_limit", "interrupted") else None


def interrupted_report(state: Mapping[str, Any], record: Mapping[str, Any]) -> dict[str, Any] | None:
    """What a terminal state says crashes ended the task for, if anything: its message, reason, and
    the task's restart count; ``None`` when the state says nothing of crashes.
    """

    if state["status"] != "terminal":
        return None
    restarts = int(record.get("restarts") or 0)
    outcome = cast(Mapping[str, Any], state["outcome"])
    if outcome["status"] == "failed":
        error = cast(Mapping[str, Any], outcome["error"])
        reason = interruption_of(error)
        if reason is not None:
            return {"message": str(error["message"]), "reason": reason, "restarts": restarts}
    marked = ended_by_crashes_message(state)
    if marked is not None:
        return {"message": marked, "reason": "restart_limit", "restarts": restarts}
    return None


def _outdated_reason(task: AnyTask | None, record: Mapping[str, Any]) -> ReportReason:
    """Why the replacement definition cannot take a running task: it is gone, older than the task,
    or newer without a migration (spec §10.1, the reason of a ``task_outdated`` report).
    """

    if task is None:
        return "missing_task"
    return "task_too_old" if task.definition.version < record["version"] else "migration_failed"


class _OldDefinitionError(RuntimeError):
    """A task that keeps running under its old definition; ``cause`` names why it could not hand over."""

    def __init__(self, task_id: TaskId, kind: str, cause: ReportReason) -> None:
        super().__init__(f"Task {task_id} keeps running under its old {kind} definition")
        self.cause = cause


def _overlay_of(tx: Transaction) -> dict[str, Any]:
    tasks = {record["id"]: record for record in tx.staged_tasks()}
    edges = {
        record["id"]: (record["owner"]["taskId"] if "owner" in record else None)
        for record in tx.staged_conversations()
    }
    return {"tasks": tasks, "edges": edges}


def _validate_sleep(invocation: _Invocation, task: TaskId, until: Any) -> None:
    """A sleep's ``until`` is a time on the Harness clock; an abort handler cannot sleep."""

    if invocation.mode == "abort":
        raise RuntimeError(f"Abort handler of task {task} cannot sleep")
    if (
        isinstance(until, bool)
        or not isinstance(until, (int, float))
        or until != until
        or until in (float("inf"), float("-inf"))
        or until < 0
    ):
        raise ValueError(f"Task {task} cannot sleep until {until}: not a time in milliseconds")


class TaskScheduler:
    """Durable task scheduler of one Harness."""

    def __init__(
        self,
        *,
        session: SessionImpl,
        storage: Storage,
        registry: RegistryReader,
        models: Callable[[], Any],
        agent: Callable[[ConversationId, RegistrySnapshot, Context], Awaitable[Agent]],
        settings: Callable[[], Settings],
        env: Callable[[ConversationId, Context], Awaitable[Any]],
        now: Callable[[], int],
        report: Callable[[BaseException, ReportInfo], None],
        on_wake: Callable[[Wake], Any] | None,
        timers: Timers,
        write_at_close: Callable[[Callable[[], Sequence[StorageWrite]]], Awaitable[None]],
        limits_restarts: Callable[[str], bool],
        settle_outcome: Callable[[Transaction, AnyTaskRecord, Mapping[str, Any]], Awaitable[None]],
        withdraw_inputs: Callable[[Transaction, ConversationId, str], Awaitable[None]],
        conversation: Callable[[ConversationId, Any, Context], Awaitable[ConversationHandle | None]],
        context: Context,
        read_only: bool = False,
    ) -> None:
        self._read_only = read_only
        self._session = session
        self._storage = storage
        self._registry = registry
        self._models = models
        self._agent = agent
        self._settings = settings
        self._env = env
        self._now = now
        self._on_wake = on_wake
        self._timers = timers
        self._write_at_close = write_at_close
        self._limits_restarts = limits_restarts
        self._report = report
        self._settle_outcome = settle_outcome
        self._withdraw_inputs = withdraw_inputs
        self._conversation = conversation
        self._context = context
        self._live: dict[TaskId, AnyTaskRecord] = {}
        # Context range last read through a task runtime, per conversation: a later read, by any of
        # its tasks, scans only newer entries. ``idle_since`` is the Harness time it was first seen
        # idle and ``expires_at`` when that idleness ends. Derived and never persisted; dropped at
        # the first idle check after ``settings.context_retention_ms`` of idleness, and at close.
        self._contexts: dict[ConversationId, _KeptContext] = {}
        # The idle kept contexts by ``idle_since``, oldest first: the expiry order, so neither an
        # expiry nor finding the next one scans ``_contexts``. Kept sorted also when the Harness
        # clock goes back (see :meth:`_mark_idle`).
        self._idle_order: dict[ConversationId, int] = {}
        # At least the newest ``idle_since`` in ``_idle_order`` (drops do not lower it): an older one
        # added means the clock went back.
        self._idle_newest: float = float("-inf")
        #: A chain load resolved what :meth:`_idle` treats as unknown for a live task whose chain is
        #: not loaded, which can make a scope idle without a task change below it; the next idle
        #: check then covers every scope.
        self._unknowns_changed = False
        #: Idle checks that covered every scope (``idle_state``, a test diagnostic).
        self._full_idle_checks = 0
        self._expiry: dict[str, Any] | None = None
        self._invocations: dict[TaskId, _Invocation] = {}
        self._task_waiters: Waiters[TaskId, SettledTask] = Waiters()
        self._idle_waiters: Waiters[ConversationId | None, None] = Waiters()
        self._failed_migrations: dict[TaskId, dict[str, Any]] = {}
        self._edges: dict[ConversationId, TaskId | None] = {}
        self._settled: dict[TaskId, dict[str, Any]] = {}
        self._drop_queue: set[Node] = set()
        # Nodes chain loads installed for jobs whose commits are not published yet, with how many such
        # jobs: the sweep keeps them, as work a pending commit creates below them needs them.
        self._pins: dict[Node, int] = {}
        self._below: dict[Node, set[Node]] = {}
        self._roots: set[ConversationId] = set()
        self._unloaded: set[TaskId] = set()
        self._intent: set[TaskId] = set()
        self._runnable: set[TaskId] = set()
        self._finalize_checks: set[TaskId] = set()
        self._waiters: dict[TaskId, set[TaskId]] = {}
        self._fail_fast_checks: set[TaskId] = set()
        self._abandoned: set[TaskId] = set()
        # Sleeping live tasks, due or not: the candidates of _wake_due().
        self._sleeping: set[TaskId] = set()
        # Timer for the earliest sleep, without on_wake while scheduling runs.
        self._timer: dict[str, Any] | None = None
        # Last value given to on_wake, so an unchanged one is not repeated.
        self._last_wake: Wake | None = None
        self._wake_scheduled = False
        self._blocked_listeners: set[Callable[[], None]] = set()
        # A registry snapshot that threw for the task graph was reported; it is read per record.
        self._snapshot_reported = False
        self._reconcile_scheduled = False
        # Reconcile passes underway with work; their commits finalize held outcomes and mark cascades.
        self._reconciling_work = 0
        self._sweep_scheduled = False
        self._cascade_pending = False
        self._unsubscribe_registry: Callable[[], None] = lambda: None
        self._enabled = False
        self._closing = False
        self._dirty = False
        self._draining = False
        # The keys the decision region underway reads (``_region``); set only while one runs.
        self._reading: set[str] | None = None
        self._expiry_handle: asyncio.TimerHandle | None = None
        self._detached: set[asyncio.Task[Any]] = set()

    # ── Decision regions ───────────────────────────────────────────────────

    async def _region(
        self,
        decide: Callable[[], Any],
        refresh: Callable[[], Awaitable[Any]] | None = None,
    ) -> Any:
        """Run ``decide``, a decision region (group-commit document §6).

        ``decide`` is synchronous: it reads scheduler memory, records the keys it reads through
        :meth:`_record`, and stages nothing. When one of them has an unpublished writer its result,
        or its error, is dropped: once that writer publishes, ``refresh`` reloads the chains the
        region walks and it runs again. Only a region that read nothing unpublished is applied. A
        job that waits holds the line, so the unpublished writes only shrink and the runs converge.
        """

        while True:
            keys: set[str] = set()
            self._reading = keys
            value: Any = None
            failure: BaseException | None = None
            try:
                value = decide()
            except BaseException as error:
                if not is_failure(error):
                    raise
                failure = error
            finally:
                self._reading = None
            gates = [gate for gate in (self._session.touch(key) for key in keys) if gate is not None]
            if not gates:
                if failure is not None:
                    raise failure
                return value
            await asyncio.gather(*gates)
            if refresh is not None:
                await refresh()

    def _record(self, key: str) -> None:
        """In a decision region, note that it reads ``key``; anywhere else, nothing."""

        if self._reading is not None:
            self._reading.add(key)

    def _live_record(self, id: TaskId) -> AnyTaskRecord | None:
        """A live task's committed record, read by a decision region."""

        self._record(task_key(id))
        return self._live.get(id)

    async def _reload_scopes(self) -> None:
        """Load the chains a region walks, again after it waited: what was published may list new work."""

        await self._load_scopes(False)

    # ── Lifecycle ──────────────────────────────────────────────────────────

    async def open(self, context: Context) -> None:
        """Load live tasks and change surviving ``running`` tasks back to ``pending``, counting the restart.

        Dispatches nothing: a task cut off ``settings.restart_limit`` times ends when it is next
        reserved, by its own kind or by the scheduler. Read-only, it only loads them: a ``running``
        task stays as committed, running in another process.
        """

        self._session.observe_stored_commits(self._observe)
        self._session.subscribe_close(self._seal)

        def registry_changed() -> None:
            self._notify_blocked()
            self._kick()

        self._unsubscribe_registry = self._registry.subscribe(registry_changed)

        async def load(tx: Transaction) -> None:
            scans: list[list[AnyTaskRecord]] = []
            for status in LIVE_STATUSES:
                scans.append(
                    await scan_all(
                        lambda cursor, status=status: tx.scan_tasks(
                            {"status": status}, _SCAN_PAGE_SIZE, cursor
                        )
                    )
                )
            for records in scans:
                for record in records:
                    self._track(None, record)
                    if self._read_only:
                        continue
                    if record.get("abandonOnRestart") is True:
                        self._abandoned.add(record["id"])
                    if record["state"]["status"] == "running":
                        restarts = int(record.get("restarts") or 0) + 1
                        pending = with_state(
                            record,
                            {"status": "pending", "checkpoint": record["state"]["checkpoint"]},
                        )
                        # The count survives the write: with_state drops it only for an outcome.
                        tx.set_task(cast(AnyTaskRecord, {**pending, "restarts": restarts}))
                    if record["state"]["status"] == "waiting" and record["state"]["policy"] == "failFast":
                        self._fail_fast_checks.add(record["id"])

        await self._session.commit_with(load, context)
        if self._read_only:
            return
        # Derive abort marks a crash left unapplied below cancelled owners, and finalize held outcomes.
        self._cascade_pending = True
        self._schedule_reconcile()
        self._schedule_wake()

    def resume(self) -> None:
        """Enable scheduling, and make sleeping tasks that are due runnable.

        A host wakeup, such as an alarm, calls this. Idempotent; the kick does nothing once closing.
        """

        if self._read_only:
            raise ReadOnlySession("running tasks")
        self._enabled = True
        self._wake_due()
        self._kick()

    def blocked_reason(self, record: Mapping[str, Any]) -> BlockedReason | None:
        """Why a live task cannot run here, if it cannot: its definition is missing, too old, or failed
        to migrate.

        A running task, an abort-marked one, and one holding its outcome are never blocked.
        """

        status = record["state"]["status"] if "state" in record else record["status"]
        if status in ("running", "completing", "terminal"):
            return None
        # An abort request runs its handler or orphans the task; a `restart` mark waits for the definition.
        if record.get("abortRequested") and record.get("abortReason") is None:
            return None
        try:
            snapshot = self._registry.snapshot()
        except Exception as error:
            if not self._snapshot_reported:
                self._report(error, REGISTRY)
            self._snapshot_reported = True
            return None
        fit = self._fit(record, snapshot.task(record["kind"]))
        if "reason" in fit:
            return cast(BlockedReason, fit["reason"])
        if fit["migrates"] and fit["task"].definition.migrate is None:
            return "migration_failed"
        return None

    def subscribe_blocked(self, listener: Callable[[], None]) -> Callable[[], None]:
        """Call ``listener`` when blocked reasons may have changed without a commit."""

        self._blocked_listeners.add(listener)
        return lambda: self._blocked_listeners.discard(listener)

    def wake(self) -> Wake:
        """When the Session next needs a process: ``active`` now, and ``at`` for the earliest sleep."""

        # A read-only Harness runs nothing, so it never needs a process.
        if self._read_only:
            return {"active": False}
        now = self._now()
        # A reconcile pass with work to do is work too: it finalizes held outcomes and marks cascades,
        # at open as recovery. A process that dies before it lands must be woken again.
        active = bool(self._invocations) or bool(self._reconciling_work) or self._reconcile_work()
        # Only a sleep not yet due sets `at`, so the sleeping index answers it without walking every
        # live task; the walk below is only needed to find out whether something can run now.
        at = self._earliest_sleep(now)
        if active:
            return {"active": True} if at is None else {"active": True, "at": at}
        snapshot: RegistrySnapshot | None = None
        snapshot_failed = False
        for record in self._live.values():
            state = record["state"]
            status = state["status"]
            if status == "completing":
                continue
            if (
                status == "waiting"
                and not record.get("abortRequested")
                and any(id in self._live for id in state["on"])
            ):
                continue
            # A sleep not yet due is not active; a due one may run, so it falls through.
            if status == "sleeping" and not record.get("abortRequested") and state["until"] > now:
                continue
            # An abort invocation waits for the live work below it, which counts itself.
            if record.get("abortRequested") and self._waiting_on(record, True):
                continue
            # A task no definition can take waits for a registry change, except an abort-marked one.
            if not record.get("abortRequested") or record.get("abortReason") is not None:
                if snapshot is None and not snapshot_failed:
                    try:
                        snapshot = self._registry.snapshot()
                    except Exception as error:
                        snapshot_failed = True
                        self._report(error, REGISTRY)
                if snapshot is not None and "reason" in self._fit(record, snapshot.task(record["kind"])):
                    continue
            return {"active": True} if at is None else {"active": True, "at": at}
        return {"active": False} if at is None else {"active": False, "at": at}

    def _earliest_sleep(self, now: int | float) -> int | float | None:
        """The earliest sleep deadline the clock has not reached, over the sleeping index."""

        at: int | float | None = None
        for id in self._sleeping:
            record = self._live.get(id)
            if record is None or record.get("abortRequested"):
                continue
            until = record["state"]["until"]
            if until > now and (at is None or until < at):
                at = until
        return at

    async def join(self) -> None:
        """Signal every invocation and wait for them, then write the tasks they ran back as ``pending``.

        A close is not a crash, so the next open counts no restart for them; close calls this after every
        close listener has run.
        """

        stopped = list(self._invocations.values())
        for invocation in stopped:
            invocation.controller.abort()
        if stopped:
            await asyncio.gather(
                *[invocation.done for invocation in stopped],
                return_exceptions=True,
            )

        def writes() -> list[StorageWrite]:
            batch: list[StorageWrite] = []
            for invocation in stopped:
                record = self._live.get(invocation.task_id)
                if record is None or record["state"]["status"] != "running":
                    continue
                value = with_state(record, {"status": "pending", "checkpoint": record["state"]["checkpoint"]})
                batch.append({"type": "task", "value": value})
            return batch

        if not stopped:
            return
        try:
            await self._write_at_close(writes)
        except Exception:
            # A failed Storage fails the Session and reports it; the task records keep `running`.
            pass

    async def abort(
        self, id: TaskId, context: Context, keep_restart: bool = False
    ) -> Literal["marked", "terminal"]:
        """Commit the abort mark, or settle a task no definition can take as ``orphaned``."""

        async def mark(tx: Transaction) -> dict[str, Any]:
            current = await tx.task(id)
            if current is None:
                raise ValueError(f"Task {id} does not exist")
            if current["state"]["status"] == "terminal":
                return {"result": "terminal"}
            invocation = self._invocations.get(id)
            if keep_restart and current.get("abortReason") == "restart":
                return {"result": "marked"}
            if invocation is None and current["state"]["status"] != "completing":
                await self._load_scopes(False)
                if not await self._region(lambda: self._has_owned_live(id), self._reload_scopes):
                    resolution = self._resolve(cast(RunnableTaskRecord, current), self._registry.snapshot())
                    if resolution["kind"] == "blocked":
                        await self._terminate(
                            tx,
                            current,
                            {"status": "orphaned", "reason": resolution["reason"]},
                        )
                        return {"result": "marked"}
            if not current.get("abortRequested") or current.get("abortReason") is not None:
                tx.set_task(with_abort_mark(current))
            return {
                "result": "marked",
                "run": invocation if invocation is not None and invocation.mode == "run" else None,
            }

        marked = await self._session.commit_with(mark, context)
        invocation = marked.get("run")
        if invocation is not None:
            await await_with_context(_race(invocation.done, self._session.failed), context)
        return cast(Literal["marked", "terminal"], marked["result"])

    async def wait_for_task(self, id: TaskId, context: Context) -> SettledTask:
        """Resolve with the terminal receipt; cancelling ``context`` cancels only this wait."""

        async def find(line: Storage) -> Any:
            if self._closing:
                raise closed_error(self._session)
            # Checked and registered on the line, so no terminal publication falls between them.
            if await self._region(lambda: self._live_record(id) is not None):
                return {"promise": self._task_waiters.add(id, context)}
            record = await line.task(id, context)
            if record is None:
                raise ValueError(f"Task {id} does not exist")
            return {"promise": resolved(cast(SettledTask, record))}

        found = await self._session.read_on_line(find)
        return cast(SettledTask, await found["promise"])

    def wait_for_idle(self, conversation_id: ConversationId | None, context: Context) -> Awaitable[None]:
        """Resolve when ordinary traversal reaches no live non-background task."""

        if self._closing:
            return rejected(closed_error(self._session))
        if self._idle(conversation_id):
            return resolved(None)
        self._schedule_reconcile()
        return self._idle_waiters.add(conversation_id, context)

    async def abort_conversation(
        self, conversation_id: ConversationId, background: bool, context: Context
    ) -> None:
        """Withdraw queued inputs, mark the ordinary scope, and wait until it is idle."""

        async def mark(tx: Transaction) -> list[TaskId]:
            queued = await self._load_scopes(True)
            scope = {"conversation": conversation_id}
            reached: list[TaskId] = []
            for step in self._walk_down(conversation_node(conversation_id), cross_background=background):
                node = step["node"]
                live = step["live"]
                if live is None or (node["background"] and not background):
                    continue
                reached.append(live["id"])
                if not live.get("abortRequested") or live.get("abortReason") is not None:
                    tx.set_task(with_abort_mark(live))
            for id in queued:
                if self._in_scope({"conversation": id}, scope, background) is True:
                    await self._withdraw_inputs(tx, id, "aborted")
            return reached

        reached = await self._session.commit_with(mark, context)
        if background:
            for id in reached:
                await self.wait_for_task(id, context)
        await self.wait_for_idle(conversation_id, context)

    # ── Scheduling ─────────────────────────────────────────────────────────

    def _advance_contexts(self, publication: ObservedCommit) -> None:
        """Extend each kept context range with the entries a stored commit appended to its conversation.

        Entries are published in ID order, so a later read of that conversation needs no Storage scan.
        """

        if not self._contexts:
            return
        appended: dict[ConversationId, list[Any]] = {}
        for change in publication["changes"]:
            if change["type"] != "entry":
                continue
            conversation_id = change["value"]["conversationId"]
            if conversation_id not in self._contexts:
                continue
            appended.setdefault(conversation_id, []).append(change["value"])
        for conversation_id, entries in appended.items():
            kept = self._contexts[conversation_id]
            # An idle range past its retention is dropped here too: entry-only commits do not run
            # ``_settle_idle()``, and a host may decline the expiry timer. ``expires_at`` was fixed when
            # it went idle, so no settings are read here.
            if (
                kept["idle_since"] is not None
                and kept["expires_at"] is not None
                and kept["expires_at"] <= self._now()
            ):
                self._drop_context(conversation_id)
                continue
            extended = advance_range(kept["range"], entries)
            if extended is None:
                self._drop_context(conversation_id)
            else:
                kept["range"] = extended

    def _add_scopes_above(self, record: AnyTaskRecord, scopes: set[ConversationId]) -> bool:
        """Add the conversations above ``record`` to ``scopes``: those whose idleness a change of it can
        change. False when a node on the way up is not known; a conversation already in ``scopes`` has
        everything above it there too.
        """

        for step in self._above(parent_of(record)):
            if "unknown" in step:
                return False
            if "conversation" not in step:
                continue
            conversation = step["conversation"]
            if conversation in scopes:
                return True
            scopes.add(conversation)
        return True

    def _observe(self, publication: ObservedCommit, context: Context) -> None:
        self._advance_contexts(publication)
        updated: list[AnyTaskRecord] = []
        failed: list[TaskId] = []
        changed = False
        # The conversations whose idleness the commit's task changes can change; None when a chain is
        # not known.
        dirty: set[ConversationId] | None = set()
        for change in publication["changes"]:
            if change["type"] == "conversation" and change["value"]["id"] not in self._edges:
                owner = change["value"].get("owner")
                self._set_edge(change["value"]["id"], owner["taskId"] if owner is not None else None)
        for change in publication["changes"]:
            if change["type"] != "task":
                continue
            changed = True
            record = change["value"]
            previous = self._live.get(record["id"])
            if failed_outcome(record) and (previous is None or not failed_outcome(previous)):
                failed.append(record["id"])
            self._track(previous, record)
            # Idleness counts live tasks, so only a task that became live or ended can change it.
            # Collected before ``_sweep()``, which may forget the chain of a task that ended.
            liveness = previous is None or record["state"]["status"] == "terminal"
            if liveness and dirty is not None and not self._add_scopes_above(record, dirty):
                dirty = None
            if record["state"]["status"] == "terminal":
                self._failed_migrations.pop(record["id"], None)
                self._fail_fast_checks.discard(record["id"])
                self._task_waiters.resolve(record["id"], cast(SettledTask, record))
                self._schedule_reconcile()
                continue
            if record.get("abortRequested") and not (previous or {}).get("abortRequested"):
                self._cascade_pending = True
                invocation = self._invocations.get(record["id"])
                if invocation is not None and invocation.mode == "run":
                    invocation.controller.abort()
            if (previous or {}).get("abortReason") is not None and record.get("abortReason") is None:
                self._cascade_pending = True
            status = record["state"]["status"]
            if status == "completing" and (previous or {}).get("state", {}).get("status") != "completing":
                if cancellation_intent(record):
                    self._cascade_pending = True
                self._schedule_reconcile()
            if (
                status == "waiting"
                and record["state"]["policy"] == "failFast"
                and (previous or {}).get("state", {}).get("status") != "waiting"
            ):
                self._fail_fast_checks.add(record["id"])
                self._schedule_reconcile()
            if previous is None:
                updated.append(record)
        for id in failed:
            for waiter in self._waiters.get(id, ()):
                state = (self._live.get(waiter) or {}).get("state")
                if state is not None and state["status"] == "waiting" and state["policy"] == "failFast":
                    self._fail_fast_checks.add(waiter)
                    self._schedule_reconcile()
        for change in publication["changes"]:
            if change["type"] != "submission":
                continue
            value = change["value"]
            if value["status"] != "queued" or value["type"] != "input":
                continue
            if not self._intent:
                continue
            conversation = value["conversationId"]
            if not self._known(conversation_node(conversation)) or self._below_cancelled(
                {"conversation": conversation}
            ):
                self._cascade_pending = True
        for record in updated:
            if record["id"] in self._unloaded:
                self._schedule_reconcile()
            elif (
                not record["background"]
                and not record.get("abortRequested")
                and self._below_cancelled(parent_of(record))
            ):
                self._cascade_pending = True
        if self._cascade_pending:
            self._schedule_reconcile()
        self._sweep()
        if not changed:
            return
        self._settle_idle(dirty)
        self._kick()

    def _context_retention_ms(self) -> int:
        try:
            return self._settings().context_retention_ms
        except Exception as error:
            self._report(error, SETTINGS)
            return 0

    def _settle_idle(self, scopes: set[ConversationId] | None) -> None:
        """After task changes below the conversations in ``scopes`` (every conversation when None).

        Resolve their idle waiters and the Harness-wide ones, drop the kept contexts whose idle period
        passed the retention, then start or end the idle periods of the kept contexts in ``scopes``. A
        task change can change the idleness only of the conversations above it, so no check visits every
        conversation.
        """

        all_scopes = scopes is None or self._unknowns_changed
        self._unknowns_changed = False
        if all_scopes:
            self._full_idle_checks += 1
        self._resolve_idle_waiters(None if all_scopes else scopes)
        now = self._now()
        retention = self._context_retention_ms()
        # Expired first: a context past its retention is dropped even when this commit makes it busy again.
        self._expire_contexts(now, retention)
        visited = list(self._contexts) if all_scopes else list(scopes or ())
        for conversation_id in visited:
            kept = self._contexts.get(conversation_id)
            if kept is None:
                continue
            if not self._idle(conversation_id):
                if kept["idle_since"] is None:
                    continue
                kept["idle_since"] = None
                self._idle_order.pop(conversation_id, None)
            elif retention <= 0:
                self._drop_context(conversation_id)
            elif kept["idle_since"] is None:
                kept["idle_since"] = now
                kept["expires_at"] = now + retention
                self._mark_idle(conversation_id, now)
        self._schedule_expiry()

    def _resolve_idle_waiters(self, scopes: set[ConversationId] | None) -> None:
        """Resolve the idle waiters of the conversations in ``scopes`` (all when None) and the
        Harness-wide ones.
        """

        for conversation_id in self._idle_waiters.keys():
            if conversation_id is not None and scopes is not None and conversation_id not in scopes:
                continue
            if self._idle(conversation_id):
                self._idle_waiters.resolve(conversation_id, None)

    def _expire_contexts(self, now: int, retention: int) -> None:
        """Drop the kept contexts idle for at least ``retention``, oldest first, with the retention
        setting of now; with no retention, every idle one, also those whose idle period a clock that went
        back makes start after now.
        """

        for conversation_id, idle_since in list(self._idle_order.items()):
            if retention > 0 and now - idle_since < retention:
                return
            self._drop_context(conversation_id)

    def _mark_idle(self, conversation_id: ConversationId, idle_since: int) -> None:
        """Start the idle period of a kept context in the expiry order.

        An idle period older than the newest one kept, which a clock that went back starts, sorts the
        order again, and the newest is taken from what is kept then.
        """

        self._idle_order.pop(conversation_id, None)
        self._idle_order[conversation_id] = idle_since
        if len(self._idle_order) == 1 or idle_since >= self._idle_newest:
            self._idle_newest = idle_since
            return
        ordered = sorted(self._idle_order.items(), key=lambda item: item[1])
        self._idle_order.clear()
        for conversation, since in ordered:
            self._idle_order[conversation] = since
        self._idle_newest = ordered[-1][1]

    def _drop_context(self, conversation_id: ConversationId) -> None:
        """Forget a kept context, idle or not, and its place in the expiry order."""

        self._contexts.pop(conversation_id, None)
        self._idle_order.pop(conversation_id, None)

    def _live_unloaded(self) -> bool:
        """Whether a live task's chain is not loaded yet: one :meth:`_idle` counts as inside every scope
        it may be in.
        """

        return any(id in self._live for id in self._unloaded)

    def _schedule_expiry(self) -> None:
        """Drop the expired contexts when the earliest idle context expires, on a background timer.

        Where the host declines one, as the default does in Cloudflare Workers, none is kept: a pending
        timer could keep a Durable Object from being evicted, and eviction frees the contexts. There,
        task changes alone check expiry.
        """

        oldest = next(iter(self._idle_order.values()), None)
        at = None if oldest is None else oldest + self._context_retention_ms()
        if self._expiry is not None and self._expiry["at"] == at:
            return
        if self._expiry is not None:
            cast(Callable[[], None], self._expiry["disarm"])()
        self._expiry = None
        self._expiry_handle = None
        if at is None or self._closing:
            return
        disarm = self._timers.background(self._expire, at - self._now())
        if disarm is not None:
            self._expiry = {"at": at, "disarm": disarm}

    def _expire(self) -> None:
        """The earliest idle context's expiry, on the background timer: drop what passed the retention
        and arm the next.
        """

        self._expiry = None
        self._expiry_handle = None
        self._expire_contexts(self._now(), self._context_retention_ms())
        self._schedule_expiry()

    def _schedule_reconcile(self) -> None:
        # A read-only reconcile could only fail: what it writes is refused, and its own commits
        # fail the Session.
        if self._reconcile_scheduled or self._closing or self._read_only:
            return
        self._reconcile_scheduled = True
        asyncio.get_running_loop().call_soon(lambda: self._spawn(self._reconcile()))

    async def _reconcile(self) -> None:
        self._reconcile_scheduled = False
        work = self._reconcile_work()
        if work:
            self._reconciling_work += 1
        cascade = self._cascade_pending
        self._cascade_pending = False
        checks = list(self._fail_fast_checks)
        self._fail_fast_checks.clear()

        async def apply(tx: Transaction) -> None:
            if self._closing:
                return
            queued = await self._load_scopes(cascade)
            marks = await self._marks(checks)
            for mark_value in marks.values():
                tx.set_task(with_abort_mark(mark_value["record"], mark_value["reason"]))
            for id in queued:
                if self._below_cancelled({"conversation": id}):
                    await self._withdraw_inputs(tx, id, "aborted")
            await self._finalize(tx)

        try:
            await self._session.commit_internal(apply, self._context)
        except Exception as error:
            self._fail_session(error)
        if work:
            self._reconciling_work -= 1
        self._schedule_wake()
        # Its commit's task changes were settled at their publication; a waiter that asked for this
        # pass checks again, and what its chain loads resolved can make any scope idle.
        if self._unknowns_changed:
            self._settle_idle(None)
            return
        self._resolve_idle_waiters(None)
        # A pass checks expiry too, for hosts that decline the expiry timer.
        self._expire_contexts(self._now(), self._context_retention_ms())
        self._schedule_expiry()

    async def _marks(self, checks: Sequence[TaskId]) -> dict[TaskId, dict[str, Any]]:
        """The abort marks one reconcile pass stages, planned in a decision region.

        A mark rewrites the whole record, so the record it copies is read as a task record, keyed:
        a commit of the task that is not published yet makes the region wait and run again, rather
        than stage a mark over a stale checkpoint.
        """

        ended: dict[TaskId, AnyTaskRecord | None] = {}
        while True:
            plan = await self._region(lambda: self._plan_marks(checks, ended), self._reload_scopes)
            if "missing" in plan:
                for id in plan["missing"]:
                    ended[id] = await self._storage.task(id, self._context)
                continue
            return cast(dict[TaskId, dict[str, Any]], plan["marks"])

    def _plan_marks(
        self, checks: Sequence[TaskId], ended: Mapping[TaskId, AnyTaskRecord | None]
    ) -> dict[str, Any]:
        """``_marks``' decision region; the ``failFast`` members it needs from Storage first, when
        ``ended`` lacks them.
        """

        marks: dict[TaskId, dict[str, Any]] = {}

        def mark(found: Mapping[str, Any], reason: str | None) -> None:
            record = self._live_record(found["id"])
            if record is None:
                return
            staged = marks.get(record["id"])
            if staged is not None and staged["reason"] is None:
                return
            if record.get("abortRequested") and (record.get("abortReason") is None or reason is not None):
                return
            marks[record["id"]] = {"record": record, "reason": reason}

        self._record(INTENT_KEY)
        for id in list(self._intent):
            owner = self._live_record(id)
            if owner is None:
                continue
            # Only an owner abandoned after a restart, and nothing else, passes its reason on.
            restart = owner.get("abortReason") == "restart" and not failed_outcome(owner)
            for step in self._walk_down(id, enter=lambda below: below not in self._intent):
                live = step["live"]
                if live is not None and not step["node"]["background"]:
                    mark(live, "restart" if restart else None)
        missing: list[TaskId] = []
        for id in checks:
            waiter = self._live_record(id)
            if waiter is None or waiter["state"]["status"] != "waiting":
                continue
            failed = False
            for member in waiter["state"]["on"]:
                record = self._live_record(member)
                if record is None:
                    if member not in ended:
                        missing.append(member)
                        continue
                    record = ended[member]
                if record is not None and failed_outcome(record):
                    failed = True
            if not failed:
                continue
            # Every other live task: the failed one keeps its own outcome.
            for member in waiter["state"]["on"]:
                record = self._live_record(member)
                if record is not None and not failed_outcome(record):
                    mark(record, None)
        if missing:
            return {"missing": missing}
        return {"marks": marks}

    def _reconcile_work(self) -> bool:
        """Whether a reconcile pass would have work: a cascade, held outcomes, or ``failFast`` waits."""

        return bool(self._cascade_pending or self._finalize_checks or self._fail_fast_checks)

    async def _finalize(self, tx: Transaction) -> None:
        round_ids = list(self._finalize_checks)
        self._finalize_checks.clear()
        done: set[TaskId] = set()
        overlay = _overlay_of(tx)
        while round_ids:
            following: set[TaskId] = set()
            for id in round_ids:
                record = overlay["tasks"].get(id) or self._live.get(id)
                if record is None or record["state"]["status"] != "completing" or id in done:
                    continue
                if self._has_owned_live(id, overlay, done):
                    continue
                outcome = record["state"]["outcome"]
                terminal = with_state(record, {"status": "terminal", "outcome": outcome})
                tx.set_task(terminal)
                overlay["tasks"][id] = terminal
                done.add(id)
                if outcome["status"] in ("faulted", "orphaned"):
                    await self._settle_outcome(tx, record, outcome)
                above = self._nearest_live_above(record, overlay)
                if above is not None and above["state"]["status"] == "completing":
                    following.add(above["id"])
            round_ids = list(following)

    async def _load_scopes(self, queued: bool) -> list[ConversationId]:
        for id in list(self._unloaded):
            if id in self._unloaded:
                await self._load_chain({"task": id})
        if not queued:
            return []
        submissions = await scan_all(
            lambda cursor: self._storage.scan_submissions(
                {"status": "queued"}, _SCAN_PAGE_SIZE, cursor, self._context
            )
        )
        inputs = [submission for submission in submissions if submission["type"] == "input"]
        conversations = list({submission["conversationId"] for submission in inputs})
        for id in conversations:
            await self._load_chain({"conversation": id})
        return conversations

    async def _load_chain(self, start: Up, overlay: dict[str, Any] | None = None) -> None:
        passed: list[TaskId] = []
        installed = False
        at: Up | None = start
        try:
            while at is not None:
                if "task" in at:
                    id = at["task"]
                    node = self._live.get(id) or self._settled.get(id)
                    if node is None and overlay is not None and id in overlay["tasks"]:
                        break
                    if node is not None and id not in self._unloaded:
                        break
                    if node is None:
                        record = await self._storage.task(id, self._context)
                        if record is None:
                            return
                        node = node_of(record)
                        if record["state"]["status"] == "terminal":
                            self._settle(id, node)
                            self._pin(id)
                            installed = True
                        # A loaded node can reveal a cancelling owner: the next reconcile derives marks again.
                        self._schedule_reconcile()
                    passed.append(id)
                    at = parent_of(node)
                else:
                    conversation = at["conversation"]
                    if overlay is not None and conversation in overlay["edges"]:
                        edge = overlay["edges"][conversation]
                    elif conversation in self._edges:
                        edge = self._edges[conversation]
                    else:
                        record = await self._storage.conversation(conversation, self._context)
                        edge = (
                            record["owner"]["taskId"] if record is not None and "owner" in record else None
                        )
                        self._set_edge(conversation, edge)
                        self._pin(conversation_node(conversation))
                        installed = True
                        # A loaded node can reveal a cancelling owner: the next reconcile derives marks again.
                        self._schedule_reconcile()
                    at = None if edge is None else {"task": edge}
        finally:
            # ``_idle()`` counts a live task whose chain is not loaded as inside every scope it may be
            # in: what this load resolved, also when it stopped early, can make such a scope idle without
            # a task change below it.
            if any(id in self._live for id in passed) or (installed and self._live_unloaded()):
                self._unknowns_changed = True
                # A waiter such a task held is checked again at the pass's end, also when this load was
                # not a reconcile's.
                self._schedule_reconcile()
        for id in passed:
            self._unloaded.discard(id)

    def _set_edge(self, conversation_id: ConversationId, owner: TaskId | None) -> None:
        self._edges[conversation_id] = owner
        self._relist(conversation_node(conversation_id))
        self._drop_if_unneeded(conversation_node(conversation_id))

    def _settle(self, id: TaskId, node: dict[str, Any]) -> None:
        self._settled[id] = node
        self._unloaded.add(id)
        self._relist(id)
        self._drop_if_unneeded(id)

    def _drop_if_unneeded(self, node: Node) -> None:
        if not isinstance(node, str) and node in self._live:
            return
        if node in self._below:
            return
        self._drop_queue.add(node)
        self._schedule_sweep()

    def _schedule_sweep(self) -> None:
        if self._sweep_scheduled or self._closing:
            return
        self._sweep_scheduled = True
        loop = asyncio.get_running_loop()

        async def sweep(_line: Storage) -> None:
            self._sweep_scheduled = False
            self._sweep()

        async def queued() -> None:
            try:
                await self._session.read_on_line(sweep)
            except Exception:
                pass

        loop.call_soon(lambda: self._spawn(queued()))

    def _pin(self, node: Node) -> None:
        """Keep ``node``, which a chain load of the job on the line installed, until that job's commit
        is published or fails: work it creates below the node needs it, and the sweep would drop it as
        unneeded before then.
        """

        self._pins[node] = self._pins.get(node, 0) + 1

        def release() -> None:
            count = self._pins[node] - 1
            if count > 0:
                self._pins[node] = count
                return
            del self._pins[node]
            self._drop_if_unneeded(node)

        self._session.on_job_end(release)

    def _sweep(self) -> None:
        for node in list(self._drop_queue):
            # Queued again once its pins go.
            if node in self._below or node in self._pins:
                continue
            if isinstance(node, str):
                conversation = conversation_of(node)
                self._edges.pop(conversation, None)
                self._roots.discard(conversation)
            elif node not in self._live:
                self._settled.pop(node, None)
                self._unloaded.discard(node)
        self._drop_queue.clear()

    def _track(self, previous: AnyTaskRecord | None, record: AnyTaskRecord) -> None:
        id = record["id"]
        if previous is not None and previous["state"]["status"] == "waiting":
            for on in previous["state"]["on"]:
                _delete_from(self._waiters, on, id)
        if record["state"]["status"] == "terminal":
            node = node_of(record)
            self._live.pop(id, None)
            self._sleeping.discard(id)
            self._intent.discard(id)
            self._runnable.discard(id)
            self._finalize_checks.discard(id)
            self._settled[id] = node
            self._release(node)
            for waiter in self._waiters.get(id, ()):
                self._runnable.add(waiter)
            self._relist(id)
            self._drop_if_unneeded(id)
            return
        self._live[id] = record
        if previous is None:
            if not self._known(parent_node(record)):
                self._unloaded.add(id)
            self._relist(id)
        if cancellation_intent(record):
            self._intent.add(id)
        else:
            self._intent.discard(id)
        if record["state"]["status"] == "completing":
            self._runnable.discard(id)
            self._finalize_checks.add(id)
        else:
            self._runnable.add(id)
        if record["state"]["status"] == "waiting":
            for on in record["state"]["on"]:
                _add_to(self._waiters, on, id)
        if record["state"]["status"] == "sleeping":
            self._sleeping.add(id)
        else:
            self._sleeping.discard(id)

    def _release(self, node: dict[str, Any], overlay: dict[str, Any] | None = None) -> AnyTaskRecord | None:
        above = self._nearest_live_above(node, overlay)
        if above is not None and above["state"]["status"] == "completing":
            self._finalize_checks.add(above["id"])
        elif above is not None and above.get("abortRequested") is True:
            self._runnable.add(above["id"])
        return above

    def _relist(self, start: Node) -> None:
        node = start
        while True:
            needed = (not isinstance(node, str) and node in self._live) or node in self._below
            parent: Node | None
            if isinstance(node, str):
                conversation = conversation_of(node)
                # An owner edge not loaded yet: the chain load relists once it knows it.
                if conversation not in self._edges:
                    return
                parent = self._edges[conversation]
            else:
                known = self._live.get(node) or self._settled.get(node)
                if known is None:
                    return
                parent = parent_node(known)
            if parent is None:
                root = conversation_of(cast(str, node))
                if needed:
                    self._roots.add(root)
                else:
                    self._roots.discard(root)
                return
            current = self._below.get(parent)
            has = current is not None and node in current
            if has == needed:
                return
            if needed:
                first = parent not in self._below
                _add_to(self._below, parent, node)
                if not first:
                    return
            else:
                _delete_from(self._below, parent, node)
                if parent in self._below:
                    return
                self._drop_if_unneeded(parent)
            node = parent

    def _nearest_live_above(
        self, node: dict[str, Any], overlay: dict[str, Any] | None = None
    ) -> AnyTaskRecord | None:
        current = node
        self._record(INTENT_KEY)
        while not current["background"]:
            owner = current.get("owner")
            if owner is None:
                owner = self._edge(current["conversationId"], overlay)
            if owner is None:
                return None
            record = (overlay or {}).get("tasks", {}).get(owner) or self._live.get(owner)
            if record is not None and record["state"]["status"] != "terminal":
                return record
            above = record or self._settled.get(owner)
            if above is None:
                return None
            current = above
        return None

    def _known(self, node: Node) -> bool:
        if not isinstance(node, str):
            return (node in self._live or node in self._settled) and node not in self._unloaded
        conversation = conversation_of(node)
        if conversation not in self._edges:
            return False
        owner = self._edges[conversation]
        return owner is None or self._known(owner)

    def _edge(self, id: ConversationId, overlay: dict[str, Any] | None = None) -> TaskId | None | Any:
        edges = (overlay or {}).get("edges")
        if edges is not None and id in edges:
            return edges[id]
        return self._edges.get(id)

    def _node(self, id: TaskId, overlay: dict[str, Any] | None = None) -> dict[str, Any] | None:
        return ((overlay or {}).get("tasks", {}).get(id)) or self._live.get(id) or self._settled.get(id)

    def _above(self, start: Up, overlay: dict[str, Any] | None = None) -> Iterator[dict[str, Any]]:
        at: Up | None = start
        while at is not None:
            if "task" in at:
                node = self._node(at["task"], overlay)
                if node is None:
                    yield {"unknown": True}
                    return
                yield {"task": at["task"], "node": node}
                at = parent_of(node)
            else:
                yield {"conversation": at["conversation"]}
                conversation = at["conversation"]
                if overlay is not None and conversation in overlay["edges"]:
                    edge = overlay["edges"][conversation]
                elif conversation in self._edges:
                    edge = self._edges[conversation]
                else:
                    yield {"unknown": True}
                    return
                at = None if edge is None else {"task": edge}

    def _links(self, overlay: dict[str, Any]) -> dict[Node, set[Node]]:
        if "links" in overlay:
            return cast(dict[Node, set[Node]], overlay["links"])
        links: dict[Node, set[Node]] = {}
        for record in overlay["tasks"].values():
            if record["id"] in self._live or record["id"] in self._settled:
                continue
            child: Node = record["id"]
            parent: Node | None = parent_node(record)
            while parent is not None and child not in links.get(parent, set()):
                _add_to(links, parent, child)
                if not isinstance(parent, str) and (parent in self._live or parent in overlay["tasks"]):
                    break
                above: Node | None
                if isinstance(parent, str):
                    above = self._edge(conversation_of(parent), overlay)
                else:
                    fields = self._settled.get(parent)
                    above = None if fields is None else parent_node(fields)
                if above is not None and parent in self._below.get(above, set()):
                    break
                child = parent
                parent = above
        overlay["links"] = links
        return links

    def _walk_down(
        self,
        start: Node,
        *,
        overlay: dict[str, Any] | None = None,
        cross_background: bool = False,
        enter: Callable[[TaskId], bool] | None = None,
    ) -> Iterator[dict[str, Any]]:
        links = None if overlay is None else self._links(overlay)
        pending: list[Node] = [start]
        while pending:
            at = pending.pop()
            self._record(owned_key(at))
            children_sets = (self._below.get(at), None if links is None else links.get(at))
            for children in children_sets:
                for child in children or ():
                    if isinstance(child, str):
                        pending.append(child)
                        continue
                    record = (overlay or {}).get("tasks", {}).get(child) or self._live.get(child)
                    node = record or self._settled.get(child)
                    if node is None:
                        continue
                    live = record if record is not None and record["state"]["status"] != "terminal" else None
                    yield {"id": child, "node": node, "live": live}
                    if (cross_background or not node["background"]) and (enter is None or enter(child)):
                        pending.append(child)

    def _owned_live(
        self,
        owner: TaskId,
        *,
        overlay: dict[str, Any] | None = None,
        first: bool = False,
        done: set[TaskId] | None = None,
    ) -> list[TaskId]:
        found: list[TaskId] = []
        walk = self._walk_down(
            owner,
            overlay=overlay,
            enter=(lambda id: id not in done) if done is not None else None,
        )
        for step in walk:
            if step["live"] is None or step["node"]["background"]:
                continue
            found.append(step["id"])
            if first:
                break
        return found

    def _has_owned_live(
        self,
        owner: TaskId,
        overlay: dict[str, Any] | None = None,
        done: set[TaskId] | None = None,
    ) -> bool:
        return bool(self._owned_live(owner, overlay=overlay, first=True, done=done))

    def _in_scope(self, start: Up, scope: Scope, cross_background: bool = False) -> bool | None:
        self._record(INTENT_KEY)
        for step in self._above(start):
            if "unknown" in step:
                return None
            if "conversation" in step:
                if "conversation" in scope and step["conversation"] == scope["conversation"]:
                    return True
            elif step["node"]["background"] and not cross_background:
                return False
        return "roots" in scope

    def _below_cancelled(self, start: Up) -> bool:
        return self._cancelling_owner(start) is not None

    def _cancelling_owner(self, start: Up) -> AnyTaskRecord | None:
        self._record(INTENT_KEY)
        if not self._intent:
            return None
        for step in self._above(start):
            if "unknown" in step:
                return None
            if "task" not in step:
                continue
            live = self._live.get(step["task"])
            if live is not None and cancellation_intent(live):
                return live
            if step["node"]["background"]:
                return None
        return None

    def _fail_session(self, error: BaseException) -> None:
        if not self._closing:
            self._session.fail(error)

    def _seal(self) -> None:
        self._closing = True
        try:
            self._unsubscribe_registry()
        except Exception as error:
            self._report(error, REGISTRY)
        error = closed_error(self._session)
        self._task_waiters.reject_all(error)
        self._idle_waiters.reject_all(error)
        self._contexts.clear()
        self._idle_order.clear()
        self._idle_newest = float("-inf")
        self._unknowns_changed = False
        if self._expiry_handle is not None:
            self._expiry_handle.cancel()
            self._expiry_handle = None
        if self._expiry is not None:
            cast(Callable[[], None], self._expiry["disarm"])()
        self._expiry = None
        if self._timer is not None:
            cast(Callable[[], None], self._timer["disarm"])()
        self._timer = None

    def _schedule_wake(self) -> None:
        """Recompute the wake off the Session line: arm the built-in timer, or tell ``on_wake``."""

        if self._wake_scheduled or self._closing or self._read_only:
            return
        self._wake_scheduled = True

        def run() -> None:
            self._wake_scheduled = False
            if self._closing:
                return
            wake = self.wake()
            if self._on_wake is None:
                self._arm_timer(wake.get("at") if self._enabled else None)
                return
            last = self._last_wake
            if last is not None and last["active"] == wake["active"] and last.get("at") == wake.get("at"):
                return
            try:
                self._on_wake(wake)
                # Only a delivered wake counts: after a throw, the next change offers it again.
                self._last_wake = wake
            except Exception as error:
                self._report(error, ON_WAKE)

        try:
            asyncio.get_running_loop().call_soon(run)
        except RuntimeError:
            self._wake_scheduled = False

    def _arm_timer(self, at: int | None) -> None:
        """Keep the timer for the earliest sleep; it fires a wake, so a process with work stays alive."""

        if self._timer is not None and self._timer["at"] == at:
            return
        if self._timer is not None:
            cast(Callable[[], None], self._timer["disarm"])()
        self._timer = None
        if at is None or self._closing:
            return

        def fire() -> None:
            self._timer = None
            self._wake_due()
            self._kick()

        disarm = self._timers.foreground(fire, at - self._now())
        self._timer = {"at": at, "disarm": disarm}

    def _wake_due(self) -> None:
        """Make every sleeping task whose time has come a reservation candidate."""

        for id in self._sleeping:
            record = self._live.get(id)
            if record is not None and not self._not_due(record):
                self._runnable.add(id)

    def _about_task(self, task: Any) -> dict[str, Any]:
        """What a report about a task's own code says of it: the task, and the extension that installed
        the definition whose code ran (the current one's when the task does not name one)."""

        report = report_task(task)
        extension: str | None
        if isinstance(task, _Invocation):
            extension = task.extension
        elif "extension" in task:
            extension = cast(str | None, task["extension"])
        else:
            try:
                snapshot = self._registry.snapshot()
                extension = installer_of(snapshot, snapshot.task(report["kind"]))
            except Exception:
                # A registry that throws is reported where it is read for scheduling.
                extension = None
        return {"task": report, **optional_extension(extension)}

    def _restart_limit(self) -> int | float:
        """``settings.restart_limit``, or the default when the host's settings throw."""

        try:
            return self._settings().restart_limit
        except Exception as error:
            self._report(error, SETTINGS)
            return DEFAULT_RESTART_LIMIT

    def _notify_blocked(self) -> None:
        for listener in list(self._blocked_listeners):
            try:
                listener()
            except Exception as error:
                self._report(error, LISTENER)

    def _not_due(self, record: Mapping[str, Any]) -> bool:
        """A sleep whose ``until`` the clock has not reached; an abort mark ends a sleep."""

        state = record["state"]
        return bool(
            state["status"] == "sleeping"
            and not record.get("abortRequested")
            and state["until"] > self._now()
        )

    def _kick(self) -> None:
        self._schedule_wake()
        self._dirty = True
        if self._draining or not self._enabled or self._closing:
            return
        self._draining = True
        asyncio.get_running_loop().call_soon(lambda: self._spawn(self._drain()))

    def _spawn(self, work: Coroutine[Any, Any, Any]) -> None:
        """Run detached scheduler work, keeping it referenced until it finishes.

        A teardown signal means the Harness is being collected, not that its work failed:
        nothing owns the coroutine anymore, so scheduling anything else would resurrect it.
        """

        async def guarded() -> None:
            try:
                await work
            except BaseException as error:
                if not is_failure(error):
                    self._seal()
                raise

        task = asyncio.ensure_future(guarded())
        self._detached.add(task)
        task.add_done_callback(self._detached.discard)

    async def _drain(self) -> None:
        try:
            while self._dirty and self._enabled and not self._closing:
                self._dirty = False
                for reservation in await self._reserve():
                    self._start(reservation)
        except Exception as error:
            self._fail_session(error)
        finally:
            self._draining = False
            if self._dirty:
                self._kick()

    async def _reserve(self) -> list[dict[str, Any]]:
        reservations: list[dict[str, Any]] = []
        abandoned: list[TaskId] = []
        faulted: list[dict[str, Any]] = []

        async def reserve(tx: Transaction) -> None:
            if not self._enabled or self._closing:
                return
            for id in list(self._abandoned):
                record = self._live.get(id)
                if record is not None and not record.get("abortRequested"):
                    tx.set_task(with_abort_mark(record, "restart"))
            if self._abandoned:
                abandoned.extend(self._abandoned)
                return
            await self._load_scopes(False)
            # Every pass picks up sleeps whose time has come: a pass started by any change may be
            # the first to run after a deadline.
            self._wake_due()
            # The candidates are chosen in a decision region: a record an earlier admitted commit
            # replaced is reread once that commit publishes, so nothing is reserved on a stale one.
            # The pass takes the candidates out of the set while it plans, so a task made a candidate
            # meanwhile is not dropped by the pass's stale decision.
            plan = await self._plan_candidates()
            if plan["cascade"]:
                self._cascade_pending = True
                self._schedule_reconcile()
            snapshot: RegistrySnapshot | None = None
            for record in plan["ready"]:
                id = record["id"]
                mode: Literal["run", "abort"] = "abort" if record.get("abortRequested") else "run"
                # Work cut off restart_limit times in a row would run forever: an abort handler, or a
                # phase of a kind that does not end itself at the limit, ends the task ``faulted``
                # instead. The settings are read only for a task that was cut off at all.
                restarts = record.get("restarts")
                cut_off = restarts is not None and restarts >= self._restart_limit()
                if cut_off and (mode == "abort" or not self._limits_restarts(record["kind"])):
                    message = (
                        f"Abort handler of task {id} ({record['kind']}) was cut off {restarts} times"
                        if mode == "abort"
                        else f"Task {id} ({record['kind']}) was cut off {restarts} times without progress"
                    )
                    await self._terminate(
                        tx,
                        record,
                        {
                            "status": "faulted",
                            "error": {"message": message, "detail": {"reason": "restart_limit"}},
                        },
                    )
                    faulted.append({"record": record, "message": message})
                    continue
                if snapshot is None:
                    snapshot = self._registry.snapshot()
                resolution = self._resolve(cast(RunnableTaskRecord, record), snapshot)
                if resolution["kind"] == "blocked":
                    if mode == "abort" and record.get("abortReason") is None:
                        await self._terminate(
                            tx,
                            record,
                            {"status": "orphaned", "reason": resolution["reason"]},
                        )
                    continue
                if resolution["record"] is not record or record["state"]["status"] != "running":
                    tx.set_task(
                        with_state(
                            resolution["record"],
                            {"status": "running", "checkpoint": resolution["record"]["state"]["checkpoint"]},
                        )
                    )
                self._runnable.discard(id)
                invocation = self._create_invocation(record, mode, installer_of(snapshot, resolution["task"]))
                reservations.append(
                    {"invocation": invocation, "task": resolution["task"], "snapshot": snapshot}
                )

        try:
            await self._session.commit_internal(reserve, self._context)
        except Exception:
            for reservation in reservations:
                self._invocations.pop(reservation["invocation"].task_id, None)
                self._runnable.add(reservation["invocation"].task_id)
                reservation["invocation"].finish()
            raise
        for entry in faulted:
            self._report(
                RuntimeError(entry["message"]),
                {
                    "kind": "task_faulted",
                    **self._about_task(entry["record"]),
                    "reason": "restart_limit",
                },
            )
        for id in abandoned:
            self._abandoned.discard(id)
        if abandoned:
            self._dirty = True
        return reservations

    def membership_keys(self, tx: Transaction) -> Any:
        """The ownership memberships a commit's task and conversation changes write (group-commit
        document §4.2), asked at its admission on the line, so a walk a pending commit would change waits.

        For each task created or made terminal: every node from its parent up to and including the
        nearest live task, or the root conversation, and the roots too when the walk reached one, as a
        pending end may unlist the root a creation finds listed. For each conversation created under a
        task: that task. And the intent set when a change sets, upgrades, or clears a mark or a held or
        ended outcome other than ``completed``. Loads the chains it walks; the nodes it installs stay
        until the commit is published.
        """

        tasks = tx.staged_tasks()
        conversations = tx.staged_conversations()
        if not tasks and all(record.get("owner") is None for record in conversations):
            return []
        return self._membership_keys(tx, tasks, conversations)

    async def _membership_keys(
        self,
        tx: Transaction,
        tasks: list[AnyTaskRecord],
        conversations: list[dict[str, Any]],
    ) -> list[str]:
        keys: set[str] = set()
        overlay = _overlay_of(tx)
        created = set(tx.created_task_ids())
        reached: dict[str, ConversationId | None] = {}
        for record in tasks:
            if intent_changes(self._live.get(record["id"]), record):
                keys.add(INTENT_KEY)
            if record["id"] not in created and record["state"]["status"] != "terminal":
                continue
            await self._load_chain(parent_of(record), overlay)
            if await self._chain_keys(parent_node(record), overlay, keys, reached) is not None:
                keys.add(ROOTS_KEY)
        for conversation in conversations:
            owner = (conversation.get("owner") or {}).get("taskId")
            if owner is None:
                continue
            await self._load_chain({"task": owner}, overlay)
            await self._chain_keys(owner, overlay, keys, reached)
        return list(keys)

    async def _chain_keys(
        self,
        start: Node,
        overlay: dict[str, Any],
        keys: set[str],
        reached: dict[str, ConversationId | None],
    ) -> ConversationId | None:
        """Add the memberships from ``start`` up to and including the nearest live task, or the root
        conversation, which it returns.

        ``reached`` keeps, per node walked, where its walk ended, so a chain several tasks of a commit
        share is walked once. Whether an ancestor is live can change under a pending commit, so it is
        read after a touch of the ancestor's record: a pending end must not stop the chain early.
        Ownership fields are immutable, so they are not keyed.
        """

        walked: list[str] = []
        root: ConversationId | None = None
        node: Node | None = start
        while node is not None:
            key = owned_key(node)
            if key in reached:
                # Walked up from here already, for another task of the commit.
                root = reached[key]
                break
            keys.add(key)
            walked.append(key)
            if isinstance(node, str):
                conversation = conversation_of(node)
                edges = overlay.get("edges")
                if edges is not None and conversation in edges:
                    node = edges[conversation]
                elif conversation in self._edges:
                    node = self._edges[conversation]
                else:
                    break
                if node is None:
                    root = conversation
                continue
            staged = overlay["tasks"].get(cast(TaskId, node))
            record = staged if staged is not None else self._live.get(cast(TaskId, node))
            if staged is None:
                gate = self._session.touch(task_key(cast(TaskId, node)))
                if gate is not None:
                    await gate
                    # It may have ended meanwhile, and its node been swept: load the chain above it again.
                    await self._load_chain({"task": cast(TaskId, node)}, overlay)
                    record = self._live.get(cast(TaskId, node))
            if record is not None and record["state"]["status"] != "terminal":
                break
            above: dict[str, Any] | None = record or self._settled.get(cast(TaskId, node))
            node = None if above is None else parent_node(above)
        for walked_key in walked:
            reached[walked_key] = root
        return root

    async def _plan_candidates(self) -> dict[str, Any]:
        """Plan a reservation pass over the candidates, taken out of ``_runnable`` while it plans: a
        task made a candidate meanwhile, such as a waiter whose last task ended, lands in the fresh
        set, so the pass's decision to drop it cannot erase that. The candidates not dropped go back
        in front of the fresh set, unless they ended or hold meanwhile.
        """

        candidates = self._runnable
        self._runnable = set()
        dropped: set[TaskId] = set()
        try:
            plan = await self._region(
                lambda: self._plan_reservation(candidates), self._reload_scopes
            )
            dropped = set(plan["dropped"])
            return plan
        finally:
            merged: set[TaskId] = set()
            for id in candidates:
                record = self._live.get(id)
                status = None if record is None else record["state"]["status"]
                if id not in dropped and status is not None and status != "completing":
                    merged.add(id)
            merged.update(self._runnable)
            self._runnable = merged

    def _plan_reservation(self, candidates: set[TaskId]) -> dict[str, Any]:
        """A reservation pass's decision region over the taken candidates: the candidates it drops,
        and the records to reserve.

        Iterating the candidates is not keyed: a pass that misses a task a pending commit makes
        runnable only delays it. A record it does read is keyed, so a reservation never stands on a
        record an admitted commit has replaced.
        """

        dropped: list[TaskId] = []
        ready: list[AnyTaskRecord] = []
        cascade = False
        for id in candidates:
            if id in self._invocations:
                dropped.append(id)
                continue
            record = self._live_record(id)
            if record is None or record["state"]["status"] == "completing":
                dropped.append(id)
                continue
            # It returns once what it waits for ends, its record changes, or the work below it ends.
            if self._waiting_on(record, True) or self._not_due(record):
                dropped.append(id)
                continue
            if not record.get("abortRequested") and not record["background"]:
                if self._below_cancelled(parent_of(record)):
                    cascade = True
                    continue
            ready.append(record)
        return {"dropped": dropped, "cascade": cascade, "ready": ready}

    def _waiting_on(self, record: Mapping[str, Any], first: bool = False) -> list[TaskId]:
        if record.get("abortRequested"):
            return self._owned_live(record["id"], first=first)
        if record["state"]["status"] != "waiting":
            return []
        on = record["state"]["on"]
        if not first:
            return [id for id in on if id in self._live]
        live = next((id for id in on if id in self._live), None)
        return [] if live is None else [live]

    def _resolve(self, record: RunnableTaskRecord, snapshot: RegistrySnapshot) -> dict[str, Any]:
        fit = self._fit(record, snapshot.task(record["kind"]))
        if "reason" in fit:
            return {"kind": "blocked", "reason": fit["reason"]}
        if not fit["migrates"]:
            return {"kind": "ready", "task": fit["task"], "record": record}
        definition = fit["task"].definition
        try:
            if definition.migrate is None:
                raise _missing_migration(record, definition)
            migrated = definition.migrate(record["input"], record["state"]["checkpoint"], record["version"])
            state = dict(record["state"])
            state["checkpoint"] = copy_json(migrated["checkpoint"])
            migrated_record = dict(record)
            migrated_record["version"] = definition.version
            migrated_record["input"] = copy_json(migrated["input"])
            migrated_record["state"] = state
            return {"kind": "ready", "task": fit["task"], "record": migrated_record}
        except Exception as error:
            self._failed_migrations[record["id"]] = {"task": fit["task"], "error": error}
            # Blocked now without a commit: the graph and the host's wake must hear it.
            asyncio.get_running_loop().call_soon(self._notify_blocked)
            self._schedule_wake()
            extension = installer_of(snapshot, fit["task"])
            self._report(
                error,
                {
                    "kind": "migration_failed",
                    **self._about_task({**record, "extension": extension}),
                },
            )
            return {"kind": "blocked", "reason": "migration_failed"}

    def _fit(self, record: Mapping[str, Any], task: AnyTask | None) -> dict[str, Any]:
        if task is None:
            return {"reason": "missing_task"}
        version = task.definition.version
        if version == record["version"]:
            return {"task": task, "migrates": False}
        if version < record["version"]:
            return {"reason": "task_too_old"}
        failed = self._failed_migrations.get(record["id"])
        if failed is not None and failed["task"] is task:
            return {"reason": "migration_failed", "error": failed["error"]}
        return {"task": task, "migrates": True}

    @property
    def index_sizes(self) -> dict[str, int]:
        """Sizes of the ownership indexes, for tests that bound the scheduler's memory."""

        return {
            "live": len(self._live),
            "settled": len(self._settled),
            "edges": len(self._edges),
            "below": sum(len(children) for children in self._below.values()),
            "roots": len(self._roots),
            "unloaded": len(self._unloaded),
            "drop_queue": len(self._drop_queue),
            "pins": len(self._pins),
        }

    @property
    def idle_state(self) -> dict[str, int]:
        """The kept contexts' idle state, for tests (a diagnostic, computed on demand).

        How many are kept and how many are idle, how many disagree with a full recompute (an idle
        period without :meth:`_idle`, or :meth:`_idle` without one; an expiry order that differs from
        the idle periods, or is not sorted), and how many idle checks covered every scope.
        """

        mismatches = 0
        idle = 0
        for conversation_id, kept in self._contexts.items():
            idle_since = kept["idle_since"]
            if idle_since is not None:
                idle += 1
            if (idle_since is not None) != self._idle(conversation_id):
                mismatches += 1
            if self._idle_order.get(conversation_id) != idle_since:
                mismatches += 1
        previous: float = float("-inf")
        for conversation_id, idle_since in self._idle_order.items():
            kept_since = self._contexts.get(conversation_id, {}).get("idle_since")
            if idle_since < previous or kept_since != idle_since:
                mismatches += 1
            previous = idle_since
        return {
            "contexts": len(self._contexts),
            "idleContexts": idle,
            "idleMismatches": mismatches,
            "fullIdleChecks": self._full_idle_checks,
        }

    async def inspect(self, snapshot: RegistrySnapshot) -> tuple[str, list[TaskInspection]]:
        await self._load_scopes(False)
        tasks: list[TaskInspection] = [
            {
                "record": cast(AnyTaskRecord, copy_json(record)),
                "state": self._inspect_task(record, snapshot),
            }
            for record in self._live.values()
        ]
        scheduling = "closing" if self._closing else ("running" if self._enabled else "paused")
        return scheduling, tasks

    def _inspect_task(self, record: AnyTaskRecord, snapshot: RegistrySnapshot) -> dict[str, Any]:
        if record["id"] in self._invocations:
            return {"kind": "running"}
        if record["state"]["status"] == "completing":
            return {"kind": "completing"}
        on = self._waiting_on(record)
        if on:
            return {"kind": "waiting", "on": on}
        if self._not_due(record):
            return {"kind": "sleeping", "until": record["state"]["until"]}
        fit = self._fit(record, snapshot.task(record["kind"]))
        if "reason" in fit:
            return {"kind": "blocked", **fit}
        if fit["migrates"] and fit["task"].definition.migrate is None:
            return {
                "kind": "blocked",
                "reason": "migration_failed",
                "error": _missing_migration(record, fit["task"].definition),
            }
        return {"kind": "pending", "migrates": fit["migrates"]}

    def _create_invocation(
        self, record: Mapping[str, Any], mode: Literal["run", "abort"], extension: str | None = None
    ) -> _Invocation:
        invocation = _Invocation(record, mode, self._context, extension)
        self._invocations[invocation.task_id] = invocation
        return invocation

    def _start(self, reservation: dict[str, Any]) -> None:
        invocation: _Invocation = reservation["invocation"]

        async def run() -> None:
            try:
                if invocation.mode == "run":
                    await self._run(reservation)
                else:
                    await self._run_abort(reservation)
            except BaseException as error:
                if not is_failure(error):
                    raise
                self._report(error, {"kind": "task_error", **self._about_task(invocation)})
            finally:
                self._end(invocation)
                invocation.finish()
                self._kick()

        self._spawn(run())

    async def _run(self, reservation: dict[str, Any]) -> None:
        invocation: _Invocation = reservation["invocation"]
        state = {
            "task": reservation["task"],
            "snapshot": reservation["snapshot"],
            "reported": None,
        }
        phase: dict[str, Any] = {
            "snapshot": lambda: state["snapshot"],
            "task": lambda: state["task"],
            "agent": None,
        }
        runtime = _Runtime(self, invocation, phase)
        previous: dict[str, Any] | None = None
        while True:
            current = await self._step(
                invocation,
                lambda current, previous=previous: self._rules(current, previous),
                lambda tx, current: self._progress(tx, current, state, invocation.context),
            )
            if current is None or self._closing:
                return
            checkpoint = current["state"]["checkpoint"]
            phase["agent"] = None
            try:
                handler = state["task"].definition.phases[checkpoint["phase"]]
                await _invoke_handler(handler, current, runtime, invocation.context)
                previous = {"checkpoint": checkpoint}
            except BaseException as error:
                if not is_failure(error):
                    raise
                previous = {"checkpoint": checkpoint, "failure": {"error": error}}
            # Detached commits the handler started land before the step, as upstream promises.
            for commit in list(invocation.commits):
                try:
                    await commit
                except BaseException as error:
                    if not is_failure(error):
                        raise

    def _rules(self, current: ErasedRunningTask, previous: dict[str, Any] | None) -> dict[str, Any]:
        """Precedence rules for a run invocation, the decision region of its step (spec section 5.4).

        Rules 1 (no longer running) and 2 (a closing Harness) are applied by :meth:`_step`; progress
        (rule 5) is applied there too, as it takes a registry snapshot and writes a handover.
        """

        # 3. an abort mark ends it; a fresh abort invocation starts once its owned work is gone.
        if current.get("abortRequested"):
            return {"plan": "end"}
        # An owner's cancellation intent ends it too, before its cascade marks it.
        if not current["background"] and self._below_cancelled(parent_of(current)):
            return {"plan": "cascade"}
        if previous is None:
            return {"plan": "continue"}
        # 4. an uncaught error.
        failure = previous.get("failure")
        if failure is not None:
            return {"plan": "fault", "error": failure["error"]}
        # 6. no durable progress.
        if json_equal(current["state"]["checkpoint"], previous["checkpoint"]):
            message = (
                f"Task {current['kind']} phase {previous['checkpoint']['phase']} "
                "returned without durable progress"
            )
            return {"plan": "fault", "error": RuntimeError(message)}
        return {"plan": "progress"}

    def _progress(
        self,
        tx: Transaction,
        current: ErasedRunningTask,
        state: dict[str, Any],
        context: Context | None = None,
    ) -> bool:
        """Rule 5, progress: whether the invocation continues under the phase's definition."""

        state["snapshot"] = self._registry.snapshot()
        following = state["snapshot"].task(current["kind"])
        if following is state["task"]:
            return True
        if following is not None and can_reserve(following, current):
            tx.set_task(
                with_state(current, {"status": "pending", "checkpoint": current["state"]["checkpoint"]})
            )
            return False
        if state["reported"] is None or state["reported"]["task"] is not following:
            state["reported"] = {"task": following}
            self._report(
                _OldDefinitionError(current["id"], current["kind"], _outdated_reason(following, current)),
                {
                    "kind": "task_outdated",
                    **self._about_task(current),
                    "reason": _outdated_reason(following, current),
                },
            )
        return True

    async def _run_abort(self, reservation: dict[str, Any]) -> None:
        invocation: _Invocation = reservation["invocation"]
        current = self._live.get(invocation.task_id)
        if current is None or current["state"]["status"] != "running" or self._closing:
            return
        failure: BaseException | None = None
        try:
            phase = {
                "snapshot": lambda: reservation["snapshot"],
                "task": lambda: reservation["task"],
                "agent": None,
            }
            runtime = _Runtime(self, invocation, phase)
            await _invoke_handler(reservation["task"].definition.abort, current, runtime, invocation.context)
        except BaseException as error:
            if not is_failure(error):
                raise
            failure = error
        message = f"Abort handler of task {invocation.task_id} returned without a terminal outcome"
        await self._step(
            invocation,
            lambda _current: {
                "plan": "fault",
                "error": failure if failure is not None else RuntimeError(message),
            },
        )

    async def _step(
        self,
        invocation: _Invocation,
        rules: Callable[[ErasedRunningTask], dict[str, Any]],
        progress: Callable[[Transaction, ErasedRunningTask], bool] | None = None,
    ) -> ErasedRunningTask | None:
        """One decision on the Session line before a phase, in a recorded region.

        The rules and the running record are read in :meth:`_region`, so a decision never stands on
        a record an earlier admitted commit has replaced; what it decided is then applied, once.
        """

        fault: dict[str, Any] = {}

        def plan() -> tuple[ErasedRunningTask | None, dict[str, Any]]:
            found = self._live_record(invocation.task_id)
            if found is None or found["state"]["status"] != "running" or self._closing:
                return None, {"plan": "end"}
            current = cast(ErasedRunningTask, found)
            return current, rules(current)

        async def step(tx: Transaction) -> ErasedRunningTask | None:
            current, step_plan = await self._region(plan)
            kind = step_plan["plan"]
            if kind == "continue":
                return current
            if kind == "progress" and progress is not None and progress(tx, cast(ErasedRunningTask, current)):
                return current
            # Ending happens inside the step, before a fault's Harness cleanup.
            self._end(invocation)
            if kind == "cascade":
                self._cascade_pending = True
                self._schedule_reconcile()
            if kind == "fault":
                fault["error"] = step_plan["error"]
                message = error_message(step_plan["error"])
                await self._terminate(
                    tx,
                    cast(AnyTaskRecord, current),
                    {"status": "faulted", "error": {"message": message}},
                )
            return None

        try:
            # The step writes the scheduler's own decision; the invocation's signal must not cancel it,
            # since the fault or the terminal record has to land.
            continued = await self._session.commit_internal(step, without_abort_signal(invocation.context))
        except BaseException as error:
            self._end(invocation)
            if not is_failure(error):
                raise
            self._fail_session(error)
            return None
        # Reported once the fault is durable: a host may count it, for example toward a breaker.
        if "error" in fault:
            self._report(
                fault["error"],
                {"kind": "task_faulted", **self._about_task(invocation), "reason": "threw"},
            )
        return continued

    async def _terminate(self, tx: Transaction, record: AnyTaskRecord, outcome: Mapping[str, Any]) -> None:
        await self._load_scopes(False)
        if await self._region(
            lambda: self._has_owned_live(record["id"], _overlay_of(tx)), self._reload_scopes
        ):
            tx.set_task(with_state(record, {"status": "completing", "outcome": outcome}))
            return
        tx.set_task(with_state(record, {"status": "terminal", "outcome": outcome}))
        await self._settle_outcome(tx, record, outcome)

    async def _commit_state(
        self,
        tx: Transaction,
        invocation: _Invocation,
        current: ErasedRunningTask,
        following: NextTaskState,
    ) -> None:
        if following["status"] == "waiting":
            await self._validate_wait(tx, invocation, current, following["on"], following["policy"])
        if following["status"] == "sleeping":
            _validate_sleep(invocation, current["id"], following["until"])
        if following["status"] == "terminal":
            overlay = _overlay_of(tx)
            await self._load_scopes(False)
            for record in overlay["tasks"].values():
                await self._load_chain(parent_of(record), overlay)
            if await self._region(
                lambda: self._has_owned_live(current["id"], overlay), self._reload_scopes
            ):
                tx.set_task(
                    with_state(progressed(current), {"status": "completing", "outcome": following["outcome"]})
                )
                return
        # A state the task committed that differs from its current one is progress: its restart count
        # starts over. The same checkpoint committed again, as intent before an effect, is not.
        same = json_equal(dict(current["state"]), dict(following))
        tx.set_task(with_state(current if same else progressed(current), following))

    async def _validate_wait(
        self,
        tx: Transaction,
        invocation: _Invocation,
        current: ErasedRunningTask,
        on: Sequence[TaskId],
        policy: str,
    ) -> None:
        if invocation.mode == "abort":
            raise RuntimeError(f"Abort handler of task {current['id']} cannot wait")
        # Owned work is found by walks down, which need the chains of every live task loaded.
        await self._load_scopes(False)
        # Tasks in ``on`` that are not live, read from Storage: terminal, or missing.
        ended: dict[TaskId, AnyTaskRecord | None] = {}
        while True:
            checked = await self._region(
                lambda: self._check_wait(current, on, policy, _overlay_of(tx), ended),
                self._reload_scopes,
            )
            if checked is None:
                return
            if "missing" in checked:
                for id in checked["missing"]:
                    ended[id] = await self._storage.task(id, self._context)
                continue
            raise checked["error"]

    def _check_wait(
        self,
        current: ErasedRunningTask,
        on: Sequence[TaskId],
        policy: str,
        overlay: dict[str, Any],
        ended: Mapping[TaskId, AnyTaskRecord | None],
    ) -> dict[str, Any] | None:
        """``_validate_wait``'s decision region: why the wait is refused, ``None`` when it may be
        stored, or the tasks in ``on`` it needs from Storage first, when ``ended`` lacks them.

        Each record it reads is read through :meth:`_live_record`, so a wait admitted behind another
        task's unpublished wait waits for that publication and decides again: the second of two
        opposite waits is refused rather than stored, which is what keeps the wait-for graph acyclic.
        """

        targets: list[TaskId] = []
        missing: list[TaskId] = []
        for id in on:
            member = overlay["tasks"].get(id) or self._live_record(id)
            if member is None:
                if id not in ended:
                    missing.append(id)
                    continue
                stored = ended[id]
                if stored is None:
                    return {"error": ValueError(f"Task {id} does not exist")}
                member = stored
            if policy == "failFast" and member.get("owner") != current["id"]:
                return {
                    "error": ValueError(
                        f"Task {current['id']} can wait failFast only on tasks it owns; {id} is not one"
                    )
                }
            # A live child already holds the waiter (task-owned tasks are never background): waiting
            # on it adds no edge. A terminal task has no edges.
            if member["state"]["status"] != "terminal" and member.get("owner") != current["id"]:
                targets.append(id)
        if missing:
            return {"missing": missing}
        if not targets:
            return None
        cycle = self._wait_cycle(current["id"], targets, overlay)
        if cycle is None:
            return None
        path = " -> ".join(str(id) for id in [current["id"], *cycle])
        return {
            "error": ValueError(
                f"Task {current['id']} cannot wait on {cycle[0]}: {path} is a wait cycle"
            )
        }

    def _wait_cycle(self, task: TaskId, on: Sequence[TaskId], overlay: dict[str, Any]) -> list[TaskId] | None:
        """The path from a member of ``on`` back to ``task``, if the wait would close a cycle (spec
        section 5.1). Part of a decision region: every record it reads is read keyed.
        """

        from_map: dict[TaskId, TaskId | None] = {}
        walked: set[TaskId] = set()
        pending: list[TaskId] = []

        def reach(id: TaskId, via: TaskId | None) -> None:
            if id in from_map:
                return
            from_map[id] = via
            pending.append(id)

        def path(end: TaskId) -> list[TaskId]:
            steps: list[TaskId] = []
            at: TaskId | None = end
            while at is not None:
                steps.insert(0, at)
                at = from_map[at]
            return steps

        for id in on:
            reach(id, None)
        while pending:
            id = pending.pop()
            if id == task:
                return path(id)
            record = overlay["tasks"].get(id) or self._live_record(id)
            if record is None or record["state"]["status"] == "terminal":
                continue
            if record["state"]["status"] == "waiting" and not record.get("abortRequested"):
                for member in record["state"]["on"]:
                    reach(member, id)
            if id in walked:
                continue
            walked.add(id)
            found: list[TaskId] = []
            for step in self._walk_down(id, overlay=overlay, enter=lambda below: below not in walked):
                if step["live"] is None or step["node"]["background"]:
                    continue
                found.append(step["id"])
                reach(step["id"], id)
            walked.update(found)
        return None

    def _end(self, invocation: _Invocation) -> None:
        if invocation.ended:
            return
        invocation.ended = True
        if self._invocations.get(invocation.task_id) is invocation:
            del self._invocations[invocation.task_id]
            if invocation.task_id in self._live:
                self._runnable.add(invocation.task_id)
        for watch in list(invocation.watches):
            watch.stop()
        for disarm in list(invocation.timers):
            disarm()
        invocation.timers.clear()
        invocation.controller.abort(_ended_error(invocation))

    def _idle(self, conversation_id: ConversationId | None) -> bool:
        scope: Scope = {"roots": True} if conversation_id is None else {"conversation": conversation_id}
        # In a decision region, global idle reads the roots it starts from.
        if conversation_id is None:
            self._record(ROOTS_KEY)
        for id in self._unloaded:
            record = self._live.get(id)
            if (
                record is not None
                and not record["background"]
                and self._in_scope(parent_of(record), scope) is not False
            ):
                return False
        starts = self._roots if conversation_id is None else [conversation_id]
        for start in starts:
            for step in self._walk_down(conversation_node(start)):
                if step["live"] is not None and not step["node"]["background"]:
                    return False
        return True

    # ── Invocation runtime ──────────────────────────────────────────────────


class _HookRunner:
    def __init__(self, scheduler: TaskScheduler, invocation: _Invocation, phase: dict[str, Any]) -> None:
        self._scheduler = scheduler
        self._invocation = invocation
        self._phase = phase

    async def each(self, name: str, invoke: Callable[[Any], Any]) -> None:
        agent = await self._agent()
        for entry in agent_hooks(agent, self._phase["task"]().definition.name):
            handler = entry["handlers"].get(name)
            if not callable(handler):
                continue
            try:
                result = invoke(handler)
                if hasattr(result, "__await__"):
                    await cast(Awaitable[Any], result)
            except BaseException as error:
                if not is_failure(error) or self._invocation.controller.signal.aborted:
                    raise
                self._scheduler._report(
                    error,
                    {
                        "kind": "extension_error",
                        "extension": entry["extension"],
                        "task": report_task(self._invocation),
                    },
                )

    async def _agent(self) -> Agent:
        runtime = _Runtime(self._scheduler, self._invocation, self._phase)
        return await runtime.agent(self._invocation.context)


class _Runtime:
    """What a phase handler may do: committed reads, gated commits, waits, and the Harness clock."""

    def __init__(self, scheduler: TaskScheduler, invocation: _Invocation, phase: dict[str, Any]) -> None:
        self._scheduler = scheduler
        self._invocation = invocation
        self._phase = phase
        self.task_id = invocation.task_id
        self.conversation_id = invocation.conversation_id
        self.signal = invocation.controller.signal

    @property
    def models(self) -> Any:
        """``HarnessOptions.models``, read at each access."""

        return self._scheduler._models()

    @property
    def registry(self) -> RegistrySnapshot:
        self._check()
        return self._phase["snapshot"]()

    @property
    def settings(self) -> Settings:
        return self._scheduler._settings()

    async def agent(self, context: Context) -> Agent:
        self._check()
        if self._phase["agent"] is None:
            future = asyncio.ensure_future(
                self._scheduler._agent(
                    self._invocation.conversation_id, self._phase["snapshot"](), self._invocation.context
                )
            )
            future.add_done_callback(lambda f: f.exception() if not f.cancelled() else None)
            self._phase["agent"] = future
        return await await_with_context(self._phase["agent"], context)

    async def env(self, context: Context) -> Any:
        self._check()
        return await self._scheduler._env(self._invocation.conversation_id, context)

    @property
    def hooks(self) -> _HookRunner:
        return _HookRunner(self._scheduler, self._invocation, self._phase)

    def commit(
        self,
        change: Callable[..., Any],
        context: Context,
        options: CommitOptions | None = None,
    ) -> asyncio.Future[None]:
        async def run() -> None:
            interrupted: dict[str, Any] | None = None

            async def apply(tx: Transaction, current: ErasedRunningTask) -> None:
                nonlocal interrupted
                result = _invoke_change(change, tx, current)
                if hasattr(result, "__await__"):
                    following = await cast(Awaitable[Any], result)
                else:
                    following = result
                if following is None:
                    return
                # A task that ends for crashes says so (`task_interrupted`), so a host keeps a
                # crash-loop signal; what it says is read before the state is written.
                interrupted = interrupted_report(following, current)
                await self._scheduler._commit_state(tx, self._invocation, current, following)

            await self._gated(apply, context, options)
            if interrupted is not None:
                self._scheduler._report(
                    RuntimeError(interrupted["message"]),
                    {
                        "kind": "task_interrupted",
                        **self._scheduler._about_task(self._invocation),
                        "reason": interrupted["reason"],
                        "restarts": interrupted["restarts"],
                    },
                )

        commit = asyncio.ensure_future(run())
        self._invocation.commits.add(commit)
        commit.add_done_callback(lambda done: self._invocation.commits.discard(done))
        return commit

    async def memo(self, name: str, *args: Any) -> JsonValue | None:
        if len(args) == 1:
            context = args[0]

            def read() -> JsonValue | None:
                winner = memo_of(self._scheduler._live.get(self._invocation.task_id), name)
                return None if winner is _MISSING_MEMO else cast(JsonValue, winner)

            return await self._read(lambda: resolved(read()), context)
        candidate, context = args

        def write(tx: Transaction, current: ErasedRunningTask) -> JsonValue | None:
            winner = memo_of(current, name)
            if winner is not _MISSING_MEMO:
                return cast(JsonValue, winner)
            record = dict(current)
            record["memos"] = {**(current.get("memos") or {}), name: candidate}
            tx.set_task(cast(AnyTaskRecord, record))
            return cast(JsonValue, candidate)

        return await self._gated(write, context)

    async def sleep_until(self, until: int, checkpoint: Any, context: Context) -> None:
        """Commit a sleep: the task holds no invocation until the clock reaches ``until``."""

        async def apply(tx: Transaction, current: ErasedRunningTask) -> None:
            await self._scheduler._commit_state(
                tx,
                self._invocation,
                current,
                {"status": "sleeping", "checkpoint": checkpoint, "until": until},
            )

        await self._gated(apply, context)

    def set_timer(self, callback: Callable[[], None], delay_ms: float) -> Callable[[], None]:
        """A non-durable timer for pacing work inside a phase; the invocation's end disarms it."""

        # An ended invocation's timers never fire.
        if self._invocation.ended:
            return lambda: None
        disarm: Callable[[], None]

        def fire() -> None:
            self._invocation.timers.discard(disarm)
            if not self._invocation.ended:
                callback()

        disarm = self._scheduler._timers.foreground(fire, delay_ms)
        self._invocation.timers.add(disarm)

        def cancel() -> None:
            self._invocation.timers.discard(disarm)
            disarm()

        return cancel

    async def watch_doc(self, *args: Any) -> Any:
        self._check()
        watch = await self._scheduler._session.watch_doc(*args)
        if watch is None:
            return None
        if self._invocation.ended:
            watch.stop()
            raise _ended_error(self._invocation)
        self._invocation.watches.add(watch)

        def remove(_: Any) -> None:
            self._invocation.watches.discard(watch)

        watch.closed.add_done_callback(remove)
        return watch

    async def snapshot(self, *args: Any) -> Any:
        self._check()
        return await self._scheduler._session.snapshot(*args)

    async def snapshot_as_of(self, *args: Any) -> Any:
        self._check()
        return await self._scheduler._session.snapshot_as_of(*args)

    async def get_task(self, id: TaskId, context: Context) -> TaskRecord | None:
        self._check()
        return await self._read(
            lambda: self._scheduler._session.read_on_line(lambda line: line.task(id, context)),
            context,
        )

    async def wait_for_task(self, id: TaskId, context: Context) -> SettledTask:
        self._check()
        bound = with_abort_signal(self._invocation.controller.signal, context)
        return await self._read(
            lambda: self._scheduler.wait_for_task(id, bound),
            context,
        )

    async def owned_tasks(self, context: Context) -> list[TaskRecord]:
        self._check()

        async def read(_line: Storage) -> list[TaskRecord]:
            if self._invocation.ended:
                raise _ended_error(self._invocation)
            if context.abort_signal is not None:
                context.abort_signal.raise_if_aborted()
            owned: list[TaskRecord] = []
            for node in self._scheduler._below.get(self._invocation.task_id, set()):
                if isinstance(node, str):
                    continue
                record = self._scheduler._live.get(node)
                if record is not None and record.get("owner") == self._invocation.task_id:
                    owned.append(record)
            return sorted(
                (cast(TaskRecord, copy_json(record)) for record in owned),
                key=lambda record: record["id"],
            )

        return await self._read(
            lambda: self._scheduler._session.read_on_line(read),
            context,
        )

    async def abort_owned(self, id: TaskId, context: Context) -> None:
        self._check()
        bound = with_abort_signal(self._invocation.controller.signal, context)

        async def abort() -> None:
            record = await self._scheduler._session.read_on_line(lambda line: line.task(id, bound))
            if record is None or record.get("owner") != self._invocation.task_id:
                raise ValueError(f"Task {id} is not owned by task {self._invocation.task_id}")
            if record["state"]["status"] == "terminal":
                return
            await self._scheduler.abort(id, bound, True)
            await self._scheduler.wait_for_task(id, bound)

        await self._read(abort, context)

    async def outcomes(self, ids: Sequence[TaskId], context: Context) -> list[TaskOutcome]:
        self._check()

        async def read(line: Storage) -> list[TaskOutcome]:
            outcomes: list[TaskOutcome] = []
            for id in ids:
                record = await line.task(id, context)
                state = None if record is None else record["state"]
                if state is None or state["status"] != "terminal":
                    raise ValueError(f"Task {id} is not terminal")
                outcomes.append(state["outcome"])
            return outcomes

        return await self._read(
            lambda: self._scheduler._session.read_on_line(read),
            context,
        )

    async def conversation(self, id: ConversationId, context: Context) -> ConversationHandle | None:
        self._check()

        async def read() -> Any:
            binding = {
                "signal": self._invocation.controller.signal,
                "check": lambda: self._check(),
            }
            return await self._scheduler._conversation(id, binding, context)

        return await self._read(read, context)

    async def entry(self, *args: Any) -> Any:
        self._check()
        if len(args) == 2:
            token, id, context = None, args[0], args[1]
        else:
            token, id, context = args[0], args[1], args[2]

        async def read() -> Any:
            # An entry of the conversation's kept context range is committed and visible: no Storage read.
            kept = self._scheduler._contexts.get(self._invocation.conversation_id)
            entry: EntryRecord | None = None if kept is None else range_entry(kept["range"], id)
            if entry is None:
                lookup = await self._scheduler._session.read_on_line(
                    lambda line: line.entry(self._invocation.conversation_id, id, context)
                )
                entry = None if lookup is None else lookup["entry"]
            if token is None or entry is None or entry.get("kind") == token.kind:
                return entry
            return None

        return await self._read(read, context)

    async def entries(
        self, query: Mapping[str, Any], limit: int, cursor: Any, context: Context
    ) -> Any:
        # The task's conversation's committed raw history, fork-aware. The scan is the one
        # ``Conversation.entries()`` builds, and the read takes the Session line like every other
        # runtime read, so it settles on committed state only (upstream ``scheduler.ts:2828-2834``).
        scan = conversation_entries(self._invocation.conversation_id, query)

        async def read() -> Any:
            return await self._scheduler._session.read_on_line(
                lambda line: line.scan_entries(scan, limit, cursor, context)
            )

        return await self._read(read, context)

    async def context(self, conversation_id: ConversationId, context: Context, *args: Any) -> Any:
        self._check()
        options = args[0] if args else None
        at = options.get("at") if isinstance(options, Mapping) else None
        kept = self._scheduler._contexts.get(conversation_id)

        async def read() -> Any:
            view, context_range = await read_context_from(
                self._scheduler._session,
                self._scheduler._storage,
                conversation_id,
                context,
                at,
                None if kept is None else kept["range"],
            )
            # Checked again here, before the install below: a commit published since the read returned
            # was not seen by ``_advance_contexts()``, so a range that missed it must not be advanced.
            if context_range is not None:
                context_range = demote_missed(
                    context_range,
                    self._scheduler._session.known_latest_entry_id(conversation_id),
                )
            current = self._scheduler._contexts.get(conversation_id)
            if (
                context_range is not None
                and not self._scheduler._closing
                and not self._invocation.ended
                and (current is None or current["range"]["bounds"]["tail"] <= context_range["bounds"]["tail"])
            ):
                # A read of another, idle conversation starts or continues its retention period.
                if not self._scheduler._idle(conversation_id):
                    self._scheduler._contexts[conversation_id] = {
                        "range": context_range,
                        "idle_since": None,
                        "expires_at": None,
                    }
                    self._scheduler._idle_order.pop(conversation_id, None)
                elif self._scheduler._context_retention_ms() > 0:
                    # An idle period already started keeps its expiry and its place; a new one starts now.
                    idle_since = (
                        current["idle_since"]
                        if current is not None and current["idle_since"] is not None
                        else self._scheduler._now()
                    )
                    continues = (
                        current is not None
                        and current["idle_since"] is not None
                        and current.get("expires_at") is not None
                    )
                    expires_at = (
                        current["expires_at"]
                        if continues and current is not None
                        else idle_since + self._scheduler._context_retention_ms()
                    )
                    self._scheduler._contexts[conversation_id] = {
                        "range": context_range,
                        "idle_since": idle_since,
                        "expires_at": expires_at,
                    }
                    if current is None or current["idle_since"] is None:
                        self._scheduler._mark_idle(conversation_id, idle_since)
                    self._scheduler._schedule_expiry()
            return view

        return await self._read(read, context)

    def now(self) -> int:
        self._check()
        return self._scheduler._now()

    def report(self, error: BaseException, from_: ReportFrom | None = None) -> None:
        self._check()
        # The task's own failure names the task's extension; any other names whose code failed.
        # The tag decides which, and ``kind`` is the only tag a source carries.
        task = report_task(self._invocation)
        if from_ is None:
            info: ReportInfo = {"kind": "task_error", **self._scheduler._about_task(self._invocation)}
        elif from_["kind"] == "extension":
            info = {
                "kind": "extension_error",
                "task": task,
                **optional_extension(from_.get("extension")),
            }
        else:
            info = {
                "kind": "host_error",
                "callback": cast(Any, from_.get("callback")),
                "task": task,
            }
        self._scheduler._report(error, info)

    async def _read(self, read: Callable[[], Awaitable[Any]], context: Context) -> Any:
        self._check()
        result = await read()
        return await await_with_context(resolved(result), context)

    async def _gated(
        self,
        change: Callable[[Transaction, ErasedRunningTask], Awaitable[Any] | Any],
        context: Context,
        options: CommitOptions | None = None,
    ) -> Any:
        if self._invocation.ended:
            raise _ended_error(self._invocation)

        async def apply(tx: Transaction) -> Any:
            if self._invocation.ended:
                raise _ended_error(self._invocation)
            if self._scheduler._closing:
                raise closed_error(self._scheduler._session)

            def current_record() -> ErasedRunningTask:
                found = self._scheduler._live_record(self._invocation.task_id)
                if found is None:
                    raise ValueError(f"Task {self._invocation.task_id} is terminal")
                if found["state"]["status"] != "running":
                    raise ValueError(f"Task {self._invocation.task_id} is {found['state']['status']}")
                if self._invocation.mode == "run" and found.get("abortRequested"):
                    raise ValueError(f"Task {self._invocation.task_id} has a durable abort mark")
                return cast(ErasedRunningTask, found)

            current = await self._scheduler._region(current_record)
            # The step that ends the invocation may have run while the region waited.
            if self._invocation.ended:
                raise _ended_error(self._invocation)
            result = change(tx, current)
            if hasattr(result, "__await__"):
                result = await cast(Awaitable[Any], result)
            return result

        from ..session.transaction import TransactionScope

        try:
            return await self._scheduler._session.commit_with(
                apply,
                context,
                options=options,
                scope=TransactionScope(
                    conversation_id=self._invocation.conversation_id,
                    task_id=self._invocation.task_id,
                ),
            )
        except BaseException:
            # Close seals admission, then signals handlers. A commit that was queued on the
            # line rejects as closed, not with its handler's cancellation reason.
            if self._scheduler._closing:
                raise closed_error(self._scheduler._session) from None
            raise

    def _check(self) -> None:
        if self._invocation.ended:
            raise _ended_error(self._invocation)


def _invoke_change(change: Callable[..., Any], tx: Transaction, current: ErasedRunningTask) -> Any:
    """Call a commit callback with the arguments it declares, as JavaScript ignores extras."""

    try:
        parameters = list(inspect.signature(change).parameters.values())
    except (TypeError, ValueError):
        return change(tx, current)
    positional = [
        parameter
        for parameter in parameters
        if parameter.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
    ]
    if (
        any(parameter.kind is inspect.Parameter.VAR_POSITIONAL for parameter in parameters)
        or len(positional) >= 2
    ):
        return change(tx, current)
    if len(positional) == 1:
        return change(tx)
    return change()


async def _invoke_handler(handler: Any, task: Any, runtime: Any, context: Context) -> Any:
    result = handler(task, runtime, context)
    if hasattr(result, "__await__"):
        return await cast(Awaitable[Any], result)
    return result


async def _race(first: Awaitable[Any], second: Awaitable[Any]) -> Any:
    tasks = [asyncio.ensure_future(first), asyncio.ensure_future(second)]
    done, _pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    for task in done:
        return task.result()
    raise AssertionError("unreachable")


__all__ = [
    "LIVE_STATUSES",
    "BlockedReason",
    "TaskScheduler",
    "blocked_subject",
    "can_reserve",
    "cancellation_intent",
    "conversation_node",
    "conversation_of",
    "ended_by_crashes",
    "failed_outcome",
    "json_equal",
    "memo_of",
    "node_of",
    "parent_node",
    "parent_of",
    "with_abort_mark",
    "with_state",
]
