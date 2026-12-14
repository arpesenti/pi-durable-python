"""Built-in ``pi.generation`` task: prepare, request, retry, poll, and classify a model response.

Port of v1.3.0 ``src/harness/generation.ts``. The run's inputs live in ``pi.live.run``. Text answers
stream through the model protocol; partials are throttled durable commits into ``pi.live`` and are
converted to aborted assistant entries when an attempt is interrupted. A tool-calling answer starts
a tool round: one ``pi.tool`` task per call, owned by the generation, which the ``tools`` phase
waits on and then ends with the round's controls. Preparation starts a threshold compaction when the
context estimate crosses a policy threshold, and classification starts an overflow compaction, both
owned by the generation so the run waits for the summary.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from typing import Any, NotRequired, TypedDict, cast

from ..context import Context
from ..entries import AssistantEntry, ResetEntry, SystemEntry, UserEntry
from ..errors import is_failure
from ..ids import ConversationId, EntryId, SubmissionId, TaskId
from ..json import JsonObject, JsonValue, copy_json
from ..providers import (
    is_context_overflow,
    is_retryable_assistant_error,
    retry_delay_ms,
)
from ..session.drafts import DraftList, DraftObject
from ..session.transaction import Transaction
from ..tasks import Task, define_task
from ..types import EntryDraft, MessageRecord, TaskRecord
from .agent import add_tools, agent_hooks, section_extension
from .compaction import compaction_policy, create_compaction, estimate_context, select_cut
from .inbox import (
    Boundary,
    QueueModes,
    apply_boundary,
    has_queued_reset,
    prepare_boundary,
    withdraw_queued_inputs,
)
from .live import (
    GENERATION_TASK_NAME,
    PROGRESS_COMMIT,
    LiveDoc,
    RunEndUnanswered,
    cut_off_count,
    cut_off_too_often,
    end_run,
    salvageable,
    start_run,
)
from .prompt import current_tools, plan_system_entries, render_sections, replay_sections
from .provider import ensure_provider_session_id
from .scheduler import ended_by_crashes
from .tool import ToolTask, append_tool_result, entry_tool_calls, harness_error
from .types import AfterFailedRun, ContextView, ModelRef, PromptInput, RunSummary
from .usage import record_usage
from .util import (
    assign_json,
    call_hook,
    optional_extension,
    request_stream_options,
    task_checkpoint,
)

DEFAULT_POLL_AFTER_MS = 5_000


class GenerationInput(TypedDict):
    """The run's inputs live in ``pi.live.run``, so the task input is empty."""


class PrepareCheckpoint(TypedDict):
    phase: str
    attempt: int
    compacted: NotRequired[TaskId]
    overflow: NotRequired[str]
    threshold: NotRequired[bool]


class RequestCheckpoint(TypedDict):
    phase: str
    attempt: int
    compacted: NotRequired[TaskId]
    model: ModelRef
    thinkingLevel: str
    streamOptions: dict[str, Any]
    cutoff: EntryId


class RetryCheckpoint(TypedDict):
    phase: str
    attempt: int
    compacted: NotRequired[TaskId]
    until: int
    poll: NotRequired[dict[str, Any]]
    """The deferred response an interrupted poll will be polled again for."""


class PollCheckpoint(TypedDict):
    phase: str
    attempt: int
    compacted: NotRequired[TaskId]
    model: ModelRef
    cutoff: EntryId
    handle: JsonObject
    pollAt: int


class ToolsCheckpoint(TypedDict):
    phase: str
    assistant: EntryId
    tools: list[TaskId]
    pending: list[str]


class FinishCheckpoint(TypedDict):
    """A run that answered, waiting for what its ``afterRun`` hooks ask for."""

    phase: str
    run: RunSummary


class DrainCheckpoint(TypedDict):
    """The run's after-run tasks are running; their outcomes do not decide the run's."""

    phase: str
    answer: EntryId
    tasks: list[TaskId]


GenerationCheckpoint = (
    PrepareCheckpoint
    | RequestCheckpoint
    | RetryCheckpoint
    | PollCheckpoint
    | ToolsCheckpoint
    | FinishCheckpoint
    | DrainCheckpoint
)
"""Checkpoint shapes the generation phases read and write."""


class GenerationResult(TypedDict):
    entryId: EntryId


def _prepare(attempt: int, **extra: Any) -> dict[str, Any]:
    return {"phase": "prepare", "attempt": attempt, **extra}


def _compact_fields(compacted: Any) -> dict[str, Any]:
    return {} if compacted is None else {"compacted": compacted}


async def _prepare_phase(task: TaskRecord, runtime: Any, context: Context) -> None:
    if cut_off_too_often(task, runtime):
        await _end_cut_off(runtime, task, context)
        return
    conversation_id = runtime.conversation_id
    agent = await runtime.agent(context)
    settings = runtime.settings
    ref = agent.model
    model = None if ref is None else runtime.models.get_model(ref["provider"], ref["modelId"])
    if ref is None or model is None:
        await fail_no_model(runtime, ref, context)
        return
    checkpoint = task_checkpoint(task)
    attempt = int(checkpoint["attempt"])
    compacted = checkpoint.get("compacted")
    overflow = checkpoint.get("overflow")
    threshold_blocked = checkpoint.get("threshold") is True
    if compacted is not None and overflow is not None:
        outcome = (await runtime.outcomes([compacted], context))[0]
        if outcome.get("status") != "completed" or (
            cast(Mapping[str, Any], outcome.get("result") or {}).get("entryId") is None
        ):
            await fail_model_error(runtime, str(overflow), context)
            return
    if compacted is not None and threshold_blocked:
        outcome = (await runtime.outcomes([compacted], context))[0]
        if outcome.get("status") != "completed":
            await fail_model_error(runtime, compaction_failure(outcome), context)
            return
    view = await runtime.context(conversation_id, context)
    # The model owes an answer only to a context ending in a user message or tool results; system
    # messages say nothing it answers. Otherwise, as for a continue after an answer or in an empty
    # conversation, the run ends before any request.
    last = next((message for message in reversed(view["messages"]) if message["role"] != "system"), None)
    if last is None or last["role"] not in ("user", "toolResult"):
        await fail_nothing_to_answer(runtime, context)
        return
    shown = replay_sections(view["messages"])
    env: Any = None
    try:
        env = await runtime.env(context)
    except BaseException as error:
        if context.abort_signal is not None and context.abort_signal.aborted:
            raise
        runtime.report(error, {"kind": "host", "callback": "env"})
    prompt_input = PromptInput(
        conversation_id=conversation_id,
        agent=agent,
        env=env,
        shown=shown,
        read=runtime,
    )

    def report(error: BaseException, failed_section: Any) -> None:
        runtime.report(
            error,
            {
                "kind": "extension",
                **optional_extension(section_extension(agent, failed_section.key)),
            },
        )

    desired = await render_sections(agent.sections, prompt_input, shown, report, context)
    entries = plan_system_entries(view, desired, agent.tools, runtime.now())
    threshold = (
        None
        if compacted is not None
        else threshold_compaction(
            view, entries, model.context_window, compaction_policy(settings, ref, agent.compaction)
        )
    )
    if threshold == "blocking":
        # Compact first and prepare again; the transcript is unchanged until the compaction appends.

        async def compact(tx: Transaction) -> dict[str, Any]:
            child = await create_compaction(tx, conversation_id, {"reason": "threshold"}, runtime.task_id)
            checkpoint_value: dict[str, Any] = {
                "phase": "prepare",
                "attempt": attempt,
                **_compact_fields(compacted),
                "compacted": child,
                "threshold": True,
            }
            return {
                "status": "waiting",
                "checkpoint": checkpoint_value,
                "on": [child],
                "policy": "allSettled",
            }

        await runtime.commit(compact, context)
        return

    async def request_commit(tx: Transaction) -> dict[str, Any]:
        page = await tx.scan_entries({"conversationId": conversation_id}, 1)
        cutoff: EntryId | None = page["items"][0]["id"] if page["items"] else None
        for entry in entries:
            cutoff = (
                await tx.append_entry(
                    SystemEntry, conversation_id, cast(EntryDraft, entry)
                )
            )["id"]
        if cutoff is None:
            raise RuntimeError(f"Conversation {conversation_id} has no entries to send")
        # Checked in this commit, so a compaction admitted during preparation counts.
        live = await tx.doc(LiveDoc, conversation_id)
        if threshold == "background" and live.get("compactions") is None:
            await create_compaction(tx, conversation_id, {"reason": "threshold"})
        checkpoint_value: dict[str, Any] = {
            "phase": "request",
            "attempt": attempt,
            **_compact_fields(compacted),
            "model": ref,
            "thinkingLevel": agent.thinking_level,
            "streamOptions": request_stream_options(settings.stream),
            "cutoff": cutoff,
        }
        return {"status": "running", "checkpoint": checkpoint_value}

    await runtime.commit(request_commit, context)


async def _request_phase(task: TaskRecord, runtime: Any, context: Context) -> None:
    checkpoint = task_checkpoint(task)
    # Charging the attempt may itself be what keeps failing, such as converting a huge partial: the
    # limit ends it.
    if cut_off_too_often(task, runtime):
        await _end_cut_off(runtime, task, context)
        return
    # The host stopped while this request was in flight: a failed attempt under the retry policy, not
    # a resend (spec section 8.3).
    if task.get("restarts") is not None:
        await interrupted(runtime, checkpoint, context)
        return
    attempt = int(checkpoint["attempt"])
    compacted = checkpoint.get("compacted")
    ref = cast(ModelRef, checkpoint["model"])
    thinking_level = cast(str, checkpoint["thinkingLevel"])
    stream_options = cast(dict[str, Any], checkpoint["streamOptions"])
    cutoff = cast(EntryId, checkpoint["cutoff"])
    conversation_id = runtime.conversation_id

    async def start(tx: Transaction) -> None:
        live = await tx.doc(LiveDoc, conversation_id)
        await convert_partial(tx, live, conversation_id)
        live["generation"] = {"attempt": attempt}

    # The attempt shown is presentation, stored like progress (`PROGRESS_COMMIT`); converting a
    # partial left by an interrupted attempt appends an entry, which makes the commit immediate
    # (`generation.ts:269-283`).
    await runtime.commit(start, context, PROGRESS_COMMIT)
    model = runtime.models.get_model(ref["provider"], ref["modelId"])
    if model is None:
        await fail_no_model(runtime, ref, context)
        return
    view = await runtime.context(conversation_id, context, {"at": cutoff})
    messages = list(view["messages"])

    async def before_request(handler: Callable[..., Any]) -> None:
        nonlocal messages
        replaced = await call_hook(handler, {"messages": messages}, runtime, context)
        if replaced is not None:
            value = replaced.get("messages") if isinstance(replaced, Mapping) else None
            if value is not None:
                messages = list(value)

    await runtime.hooks.each("beforeRequest", before_request)
    options: dict[str, Any] = {
        **stream_options,
        "signal": runtime.signal,
        "sessionId": await ensure_provider_session_id(runtime, context),
    }
    if thinking_level != "off":
        options["reasoning"] = thinking_level
    message = await stream_response(runtime, model, messages, options, attempt, context)
    request = {
        "attempt": attempt,
        "compacted": compacted,
        "model": ref,
        "cutoff": cutoff,
        "messages": list(view["messages"]),
    }
    await classify(runtime, request, message, context)


async def _retry_phase(task: TaskRecord, runtime: Any, context: Context) -> None:
    """After the backoff's sleep; a run before ``until`` sleeps again (spec section 8.3)."""

    checkpoint = task_checkpoint(task)
    attempt = int(checkpoint["attempt"])
    compacted = checkpoint.get("compacted")
    until = int(checkpoint["until"])
    if cut_off_too_often(task, runtime):
        await _end_cut_off(runtime, task, context)
        return
    if until > runtime.now():
        await runtime.sleep_until(until, checkpoint, context)
        return
    poll = checkpoint.get("poll")
    conversation_id = runtime.conversation_id

    async def retry(tx: Transaction) -> dict[str, Any]:
        live = await tx.doc(LiveDoc, conversation_id)
        # A poll the host died during polls its response again, as the next attempt.
        if poll is not None:
            poll_at = runtime.now()
            live["generation"] = {"attempt": attempt + 1, "deferred": {"pollAt": poll_at}}
            return {
                "status": "running",
                "checkpoint": {
                    "phase": "poll",
                    "attempt": attempt + 1,
                    **_compact_fields(compacted),
                    **cast(dict[str, Any], poll),
                    "pollAt": poll_at,
                },
            }
        live["generation"] = {"attempt": attempt + 1}
        return {
            "status": "running",
            "checkpoint": _prepare(attempt + 1, **_compact_fields(compacted)),
        }

    await runtime.commit(retry, context)


async def _poll_phase(task: TaskRecord, runtime: Any, context: Context) -> None:
    """After the sleep until ``pollAt``; a run before it sleeps again (spec section 8.3)."""

    checkpoint = task_checkpoint(task)
    # Cut off the limit in a row, the poll ends the run rather than fetching again.
    if cut_off_too_often(task, runtime):
        await _end_cut_off(runtime, task, context)
        return
    # The host stopped while the poll's fetch was in flight: a failed attempt, as for a request. Checked
    # before the time, which may have moved backwards on a replacement host; a sleeping poll is not cut
    # off.
    if task.get("restarts") is not None:
        await interrupted(runtime, checkpoint, context)
        return
    poll_at = int(checkpoint["pollAt"])
    if poll_at > runtime.now():
        await runtime.sleep_until(poll_at, checkpoint, context)
        return
    ref = cast(ModelRef, checkpoint["model"])
    model = runtime.models.get_model(ref["provider"], ref["modelId"])
    if model is None:
        await fail_no_model(runtime, ref, context)
        return
    message = await runtime.models.fetch_deferred(
        model, cast(JsonObject, checkpoint["handle"]), {"signal": runtime.signal}
    )
    await classify(
        runtime,
        {
            "attempt": int(checkpoint["attempt"]),
            "compacted": checkpoint.get("compacted"),
            "model": ref,
            "cutoff": checkpoint["cutoff"],
            "pollAt": int(checkpoint["pollAt"]),
        },
        message,
        context,
    )


async def _tools_phase(task: TaskRecord, runtime: Any, context: Context) -> None:
    if cut_off_too_often(task, runtime):
        await _end_cut_off(runtime, task, context)
        return
    checkpoint = cast(ToolsCheckpoint, task_checkpoint(task))
    assistant = checkpoint["assistant"]
    started = list(checkpoint["tools"])
    pending = list(checkpoint["pending"])
    if not pending:
        await finish_tool_round(runtime, assistant, started, context)
        return
    # Sequential round: start the next call and wait for it.
    call_id, rest = pending[0], pending[1:]

    async def start(tx: Transaction) -> dict[str, Any]:
        live = await tx.doc(LiveDoc, runtime.conversation_id)
        unoffered = next(
            (
                True
                for slot in live.get("tools") or ()
                if slot.get("callId") == call_id
                and slot.get("taskId") is None
                and slot.get("unoffered") is True
            ),
            None,
        )
        task_id = await create_tool_task(tx, runtime, assistant, call_id, unoffered)
        for slot in live.get("tools") or ():
            if slot.get("callId") == call_id and slot.get("taskId") is None:
                slot["taskId"] = task_id
                break
        checkpoint_value: dict[str, Any] = {
            "phase": "tools",
            "assistant": assistant,
            "tools": [*started, task_id],
            "pending": rest,
        }
        return {"status": "waiting", "checkpoint": checkpoint_value, "on": [task_id], "policy": "allSettled"}

    await runtime.commit(start, context)


async def _finish_phase(task: TaskRecord, runtime: Any, context: Context) -> None:
    """Ask the ``afterRun`` hooks for tasks and create them as the generation's children (spec §8.3).

    The run answered, settled its inputs, and kept ``pi.live.run`` in commit A; this phase asks once,
    creates what passed the checks in the commit that moves to ``drain``, and ends the run now when the
    hooks asked for nothing.
    """

    run = cast(RunSummary, task_checkpoint(task)["run"])
    if cut_off_too_often(task, runtime):
        await _end_answered_cut_off(runtime, task, run["answer"], context)
        return
    prepared: list[dict[str, Any]] = []

    async def ask(handler: Callable[..., Any]) -> None:
        asked = await call_hook(handler, dict(run), runtime, context)
        if isinstance(asked, Mapping):
            requests = asked.get("tasks")
            if requests is not None:
                prepare_run_end_tasks(runtime, cast(Sequence[Mapping[str, Any]], requests), prepared)

    await runtime.hooks.each("afterRun", ask)
    if not prepared:
        await end_answered_run(runtime, run["answer"], context)
        return
    conversation_id = runtime.conversation_id

    async def create(tx: Transaction) -> dict[str, Any]:
        created: list[TaskId] = []
        for ready in prepared:
            created.append(
                await tx.create_task(
                    ready["task"],
                    ready["input"],
                    {"ownership": {"kind": "task", "taskId": runtime.task_id}},
                )
            )
        live = await tx.doc(LiveDoc, conversation_id)
        held = live.get("run")
        if held is not None and held["taskId"] == runtime.task_id and held.get("afterRun") is not None:
            held["afterRun"]["tasks"] = created
        return {
            "status": "waiting",
            "checkpoint": {"phase": "drain", "answer": run["answer"], "tasks": created},
            "on": created,
            "policy": "allSettled",
        }

    await runtime.commit(create, context)


async def _drain_phase(task: TaskRecord, runtime: Any, context: Context) -> None:
    """The after-run tasks are terminal, whatever their outcomes: end the run."""

    answer = task_checkpoint(task)["answer"]
    if cut_off_too_often(task, runtime):
        await _end_answered_cut_off(runtime, task, cast(EntryId, answer), context)
        return
    await end_answered_run(runtime, answer, context)


async def _abort(task: TaskRecord, runtime: Any, context: Context) -> None:
    checkpoint = task_checkpoint(task)
    polled = _deferred_of(checkpoint)
    if polled is not None:
        await _cancel_deferred(runtime, polled, context)
    conversation_id = runtime.conversation_id
    # Runs after the round's tool tasks are terminal; calls never started get ``aborted`` results,
    # unoffered ones ``tool_unavailable``.
    unstarted = (
        await read_calls(runtime, checkpoint["assistant"], checkpoint["pending"], context)
        if checkpoint["phase"] == "tools"
        else []
    )

    async def stop(tx: Transaction) -> dict[str, Any]:
        live = await tx.doc(LiveDoc, conversation_id)
        await convert_partial(tx, live, conversation_id)
        for call in unstarted:
            # A call its request did not offer could not have run either way.
            unoffered = next(
                (
                    slot.get("unoffered") is True
                    for slot in live.get("tools") or ()
                    if slot.get("callId") == call["id"]
                ),
                False,
            )
            if unoffered:
                error = harness_error("tool_unavailable", f"Tool {call['name']} is not available")
            else:
                error = harness_error("aborted", f"Tool {call['name']} was aborted")
            await append_tool_result(
                tx,
                conversation_id,
                call,
                error,
                {"timestamp": runtime.now()},
            )
        end_run(tx, live, runtime.task_id, {"status": "unanswered", "reason": "aborted"})
        return {"status": "terminal", "outcome": {"status": "aborted"}}

    await runtime.commit(stop, context)


def _migrate(input: Any, checkpoint: Any, _version: int) -> dict[str, Any]:
    """Carry a stored ``pi.generation`` task forward to version 2.

    Version 2 leaves calls to tools the request did not offer in a sequential round's ``pending``,
    flagged ``unoffered`` in their slots; a version 1 checkpoint has no such calls, so it is kept as
    it is.
    """

    return {"input": input, "checkpoint": checkpoint}


GenerationTask = define_task(
    {
        "name": "pi.generation",
        "version": 2,
        "initial": lambda _input: {"phase": "prepare", "attempt": 1},
        "migrate": _migrate,
        "phases": {
            "prepare": _prepare_phase,
            "request": _request_phase,
            "retry": _retry_phase,
            "poll": _poll_phase,
            "tools": _tools_phase,
            "finish": _finish_phase,
            "drain": _drain_phase,
        },
        "abort": _abort,
    }
)


class _Flusher:
    """One throttled partial publisher: at most one commit in flight and one commit per interval."""

    def __init__(self, runtime: Any, interval_ms: int, attempt: int, context: Context) -> None:
        self._runtime = runtime
        self._interval = max(0, interval_ms) / 1000.0
        self._attempt = attempt
        self._context = context
        self._pending: dict[str, Any] | None = None
        self._stopped = False
        self._wake = asyncio.Event()
        self._stop = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    def start(self) -> None:
        self._task = asyncio.ensure_future(self._run())
        self._task.add_done_callback(
            lambda done: done.exception() if not done.cancelled() else None
        )

    def push(self, partial: dict[str, Any]) -> None:
        self._pending = partial
        self._wake.set()

    async def stop(self) -> None:
        self._stopped = True
        self._stop.set()
        self._wake.set()
        if self._task is not None:
            await self._task

    async def _run(self) -> None:
        while True:
            await self._wake.wait()
            self._wake.clear()
            if self._stopped:
                return
            if self._interval > 0:
                # A stop interrupts the throttle instead of waiting it out before classification.
                try:
                    await asyncio.wait_for(self._stop.wait(), self._interval)
                except TimeoutError:
                    pass
            if self._stopped:
                return
            partial = self._pending
            self._pending = None
            if partial is None:
                continue
            try:
                message = copy_json(partial)
                await self._commit(message)
            except BaseException as error:
                if not self._runtime.signal.aborted:
                    self._runtime.report(error)

    async def _commit(self, message: JsonValue) -> None:
        conversation_id = self._runtime.conversation_id
        attempt = self._attempt

        async def flush(tx: Transaction) -> None:
            live = await tx.doc(LiveDoc, conversation_id)
            if "generation" not in live:
                live["generation"] = {"attempt": attempt}
            generation = live["generation"]
            assign_json(generation, "message", message)

        # The partial answer is presentation, not state: deferred, so watches see each revision at once and
        # Storage gets them together (`generation.ts:715-724`).
        await self._runtime.commit(flush, self._context, PROGRESS_COMMIT)


async def stream_response(
    runtime: Any,
    model: Any,
    messages: Sequence[Mapping[str, Any]],
    options: dict[str, Any],
    attempt: int,
    context: Context,
) -> dict[str, Any]:
    """Stream one request and return the terminal message, publishing throttled partials.

    The ``beforeProviderRequest`` chain runs over the payload as it is built, before the provider call,
    and its replacement holds for this request only: the body is rebuilt from the committed messages on
    every run of the request phase, and the chain runs each time (spec section 7.2). A request a close
    resends is the same attempt, so the rebuilt body the chain sees is the committed one, not the
    replacement an earlier send of the same attempt took.
    """

    payload: dict[str, Any] = {"messages": list(messages)}

    async def before_provider_request(handler: Callable[..., Any]) -> None:
        nonlocal payload
        replaced = await call_hook(handler, {"model": model, "payload": payload}, runtime, context)
        if replaced is not None:
            value = replaced.get("payload") if isinstance(replaced, Mapping) else None
            if value is not None:
                payload = value

    await runtime.hooks.each("beforeProviderRequest", before_provider_request)
    interval = int(runtime.settings.progress.get("partial_interval_ms", 100))
    flusher = _Flusher(runtime, interval, attempt, context)
    flusher.start()
    try:
        stream = runtime.models.stream_simple(model, payload, options)
        async for event in stream:
            kind = event.get("type")
            if kind in ("done", "error"):
                continue
            partial = event.get("partial")
            if not isinstance(partial, Mapping):
                continue
            content = partial.get("content")
            if not content:
                continue
            flusher.push(cast(dict[str, Any], dict(partial)))
        return await stream.result()
    finally:
        await flusher.stop()


async def classify(
    runtime: Any,
    request: Mapping[str, Any],
    message: Mapping[str, Any],
    context: Context,
) -> None:
    """Classify a terminal provider message in one commit that also clears the partial."""

    runtime.signal.raise_if_aborted()
    conversation_id = runtime.conversation_id
    attempt = int(request["attempt"])
    compacted = request.get("compacted")
    ref = cast(ModelRef, request["model"])
    cutoff = cast(EntryId, request["cutoff"])
    if message.get("stopReason") == "deferred" and message.get("deferred") is not None:
        handle = cast(dict[str, Any], copy_json(message["deferred"]))
        previous = request.get("pollAt")
        poll_at = runtime.now() + int(handle.get("pollAfterMs", DEFAULT_POLL_AFTER_MS))
        if previous is not None:
            poll_at = max(poll_at, int(previous) + 1)

        async def poll(tx: Transaction) -> dict[str, Any]:
            live = await tx.doc(LiveDoc, conversation_id)
            live["generation"] = {"attempt": attempt, "deferred": {"pollAt": poll_at}}
            return {
                "status": "sleeping",
                "until": poll_at,
                "checkpoint": {
                    "phase": "poll",
                    "attempt": attempt,
                    **_compact_fields(compacted),
                    "model": ref,
                    "cutoff": cutoff,
                    "handle": handle,
                    "pollAt": poll_at,
                },
            }

        await runtime.commit(poll, context)
        return

    async def after_response(handler: Callable[..., Any]) -> None:
        await call_hook(handler, message, runtime, context)

    await runtime.hooks.each("afterResponse", after_response)
    calls = [
        content
        for content in cast(Sequence[Mapping[str, Any]], message.get("content") or ())
        if content.get("type") == "toolCall"
    ]
    if message.get("stopReason") == "toolUse" and calls:
        await start_tool_round(runtime, request, message, calls, context)
        return
    if message.get("stopReason") in ("stop", "length", "toolUse"):
        await answer(runtime, message, context)
        return

    settings = runtime.settings
    overflow = message.get("stopReason") == "error" and is_context_overflow(message)
    # The compaction policy governs the overflow decision, so it is read from the conversation's agent
    # only when an overflow with no compaction yet could act on it.
    compaction = (
        compaction_policy(settings, ref, (await runtime.agent(context)).compaction)
        if overflow and compacted is None
        else None
    )
    if compaction is not None and compaction.enabled:
        view = await runtime.context(conversation_id, context, {"at": cutoff})
        if select_cut(view, compaction.keep_recent_tokens) is not None:
            text = str(message.get("errorMessage") or "Context overflow")

            async def compact(tx: Transaction) -> dict[str, Any]:
                live = await tx.doc(LiveDoc, conversation_id)
                await append_assistant(tx, conversation_id, message)
                del live["generation"]
                child = await create_compaction(
                    tx, conversation_id, {"reason": "overflow"}, runtime.task_id
                )
                checkpoint_value: dict[str, Any] = {
                    "phase": "prepare",
                    "attempt": attempt,
                    **_compact_fields(compacted),
                    "compacted": child,
                    "overflow": text,
                }
                return {
                    "status": "waiting",
                    "checkpoint": checkpoint_value,
                    "on": [child],
                    "policy": "allSettled",
                }

            await runtime.commit(compact, context)
            return
    policy = settings.retry
    retry = (
        message.get("stopReason") == "error"
        and not overflow
        and is_retryable_assistant_error(message)
        and bool(policy.get("enabled", True))
        and attempt <= int(policy.get("max_retries", 3))
    )
    until = runtime.now() + retry_delay_ms(policy, attempt) if retry else 0

    async def settle(tx: Transaction) -> dict[str, Any]:
        # Read before the first table write; only a failure uses it.
        failure = None if retry else await _prepare_failure(tx, runtime)
        live = await tx.doc(LiveDoc, conversation_id)
        await append_assistant(tx, conversation_id, message)
        if failure is None:
            error_text = str(message.get("errorMessage") or "")
            live["generation"] = {"attempt": attempt, "retry": {"at": until, "error": error_text}}
            return {
                "status": "sleeping",
                "until": until,
                "checkpoint": {
                    "phase": "retry",
                    "attempt": attempt,
                    **_compact_fields(compacted),
                    "until": until,
                },
            }
        text = str(
            message.get("errorMessage")
            or f"Model response ended with stop reason {message.get('stopReason')}"
        )
        await _end_failed_run(
            tx,
            runtime,
            live,
            failure,
            {"status": "unanswered", "reason": "model_error", "detail": text},
        )
        return {
            "status": "terminal",
            "outcome": {
                "status": "failed",
                "error": {"message": text, "detail": {"reason": "model_error"}},
            },
        }

    await runtime.commit(settle, context)


async def answer(runtime: Any, message: Mapping[str, Any], context: Context) -> None:
    """Commit a final answer, apply the final boundary, and hand the run to its successor."""

    continuation: Any = None

    async def on_yield(handler: Callable[..., Any]) -> None:
        nonlocal continuation
        if continuation is not None:
            return
        result = await call_hook(handler, message, runtime, context)
        if isinstance(result, Mapping):
            continuation = result.get("continue")

    await runtime.hooks.each("onYield", on_yield)
    after_run = await asks_after_run(runtime, context)
    conversation_id = runtime.conversation_id

    async def finish(tx: Transaction) -> dict[str, Any]:
        settings = runtime.settings
        boundary = await prepare_boundary(
            tx,
            conversation_id,
            QueueModes(settings.steering_mode, settings.follow_up_mode),
        )
        live = await tx.doc(LiveDoc, conversation_id)
        entry = await append_assistant(tx, conversation_id, message)
        result = {
            "status": "terminal",
            "outcome": {"status": "completed", "result": {"entryId": entry["id"]}},
        }
        continues = continuation if takes_continuation(continuation, boundary) else None
        if continues is None and after_run:
            # Commit A: the run keeps ``pi.live.run`` and asks its hooks in ``finish``; the final
            # boundary, and the queued items it selects, wait for the run's end.
            held = hold_run(
                tx,
                live,
                runtime,
                {"reason": "answer", "answer": entry["id"], "last": entry["id"]},
            )
            if held is not None:
                return held
        placed = await apply_boundary(tx, boundary, "final", runtime.now())
        if continues is not None:
            user = {"role": "user", "content": continues, "timestamp": runtime.now()}
            await tx.append_entry(
                UserEntry, conversation_id, cast(EntryDraft, {"model": [user]})
            )
            # The continuation starts the run's turn count over: bounding ``onYield`` loops is the
            # extension's job.
            run = live.get("run")
            if run is not None and run["taskId"] == runtime.task_id:
                run["turns"] = 0
            del live["generation"]
            hand_over(
                live,
                runtime.task_id,
                await create_generation(tx, conversation_id, task_for(runtime)),
            )
            return result
        end_run(
            tx,
            live,
            runtime.task_id,
            {"status": "done", "answer": entry["id"]},
        )
        if placed.users:
            await start_run(tx, conversation_id, live, placed.users, task_for(runtime), placed.first)
        return result

    await runtime.commit(finish, context)


async def read_calls(
    runtime: Any,
    assistant: EntryId,
    call_ids: Sequence[str],
    context: Context,
) -> list[dict[str, Any]]:
    """The calls ``call_ids`` of the assistant entry, in the given order."""

    entry = await runtime.entry(AssistantEntry, assistant, context)
    calls = entry_tool_calls(entry)
    return [
        dict(call)
        for call_id in call_ids
        for call in calls
        if call.get("id") == call_id
    ]


def _is_sequential(tools: Sequence[Any], name: str) -> bool:
    tool = next((candidate for candidate in tools if candidate.name == name), None)
    return tool is not None and tool.execution_mode == "sequential"


async def create_tool_task(
    tx: Transaction,
    runtime: Any,
    assistant: EntryId,
    call_id: str,
    unoffered: bool | None = None,
) -> TaskId:
    """A tool task for ``call_id``, owned by the generation.

    ``unoffered`` flags a call to a tool the request did not offer: its task settles
    ``tool_unavailable`` without resolving the name.
    """

    input: dict[str, Any] = {"kind": "model", "assistant": assistant, "callId": call_id}
    if unoffered:
        input["unoffered"] = True
    return await tx.create_task(
        ToolTask,
        input,
        {"ownership": {"kind": "task", "taskId": runtime.task_id}},
    )


async def start_tool_round(
    runtime: Any,
    request: Mapping[str, Any],
    message: Mapping[str, Any],
    calls: Sequence[Mapping[str, Any]],
    context: Context,
) -> None:
    """Append the tool-calling answer and start its tool round in one commit.

    Every call gets a tool task owned by the generation, in call order, only the first one now when
    the round is sequential; a call to a tool the request did not offer is flagged, and its task
    settles ``tool_unavailable``. The generation then waits for them in its ``tools`` phase, keeping
    the run.
    """

    conversation_id = runtime.conversation_id
    messages = request.get("messages")
    if messages is None:
        view = await runtime.context(conversation_id, context, {"at": request["cutoff"]})
        messages = view["messages"]
    offered = {tool["name"] for tool in current_tools(cast(Sequence[Mapping[str, Any]], messages))}
    # Read as the round starts; a tool is resolved as its tool task resolves it.
    agent = await runtime.agent(context)
    sequential = runtime.settings.tool_execution == "sequential" or any(
        call["name"] in offered and _is_sequential(agent.tools, call["name"]) for call in calls
    )

    async def start(tx: Transaction) -> dict[str, Any]:
        live = await tx.doc(LiveDoc, conversation_id)
        entry = await append_assistant(tx, conversation_id, message)
        slots: list[dict[str, Any]] = []
        tool_tasks: list[TaskId] = []
        pending: list[str] = []
        for call in calls:
            unoffered = call["name"] not in offered
            if sequential and tool_tasks:
                pending.append(call["id"])
                slot = {"callId": call["id"], "name": call["name"], "status": "pending"}
                if unoffered:
                    slot["unoffered"] = True
                slots.append(slot)
                continue
            task_id = await create_tool_task(tx, runtime, entry["id"], call["id"], unoffered)
            tool_tasks.append(task_id)
            started = {
                "callId": call["id"],
                "name": call["name"],
                "taskId": task_id,
                "status": "pending",
            }
            if unoffered:
                started["unoffered"] = True
            slots.append(started)
        if "generation" in live:
            del live["generation"]
        live["tools"] = slots
        run = live.get("run")
        if run is not None and run["taskId"] == runtime.task_id:
            # A tool round is one turn of the run.
            run["turns"] += 1
            # A run its boundary started without placing anything, as a continue after an answer, begins here.
            if run.get("first") is None:
                run["first"] = entry["id"]
        checkpoint_value: dict[str, Any] = {
            "phase": "tools",
            "assistant": entry["id"],
            "tools": tool_tasks,
            "pending": pending,
        }
        return {
            "status": "waiting",
            "checkpoint": checkpoint_value,
            "on": tool_tasks,
            "policy": "allSettled",
        }

    await runtime.commit(start, context)


async def finish_tool_round(
    runtime: Any,
    assistant: EntryId,
    tools: Sequence[TaskId],
    context: Context,
) -> None:
    """The round's tools are terminal: apply their controls, then end the run or hand it on."""

    conversation_id = runtime.conversation_id
    controls: dict[TaskId, dict[str, Any] | None] = {}
    outcomes = await runtime.outcomes(tools, context)
    for task_id, outcome in zip(tools, outcomes, strict=False):
        control = None
        if outcome.get("status") == "completed":
            result = outcome.get("result")
            if isinstance(result, Mapping) and result.get("kind") != "nested":
                raw = result.get("control")
                control = cast(dict[str, Any], raw) if isinstance(raw, Mapping) else None
        controls[task_id] = control
    state = await runtime.snapshot(LiveDoc, conversation_id, context)
    slots = [dict(slot) for slot in (state or {}).get("tools") or ()]
    results = [slot["entry"] for slot in slots if slot.get("entry") is not None]

    async def after_tools(handler: Callable[..., Any]) -> None:
        await call_hook(handler, assistant, results, runtime, context)

    await runtime.hooks.each("afterTools", after_tools)
    # Every call of the round, including those answered without a task, must ask to terminate.
    terminate = bool(slots) and all(
        slot.get("taskId") is not None and (controls.get(slot["taskId"]) or {}).get("terminate") is True
        for slot in slots
    )
    added = [
        name
        for control in controls.values()
        for name in ((control or {}).get("addTools") or ())
    ]
    # The last handoff in call order wins.
    handoff: str | None = None
    for control in controls.values():
        if control is not None and control.get("handoff") is not None:
            handoff = str(control["handoff"])
    # Read from the phase's agent, as every agent field; a ``configure()`` during the round
    # applies at its end.
    max_turns = (await runtime.agent(context)).max_turns
    # A terminate round asks the hooks too: the run ends, and its last entry is the newest result or
    # the handoff's reset.
    after_run = terminate and await asks_after_run(runtime, context)

    async def finish(tx: Transaction) -> dict[str, Any]:
        boundary = await prepare_boundary(
            tx,
            conversation_id,
            QueueModes(runtime.settings.steering_mode, runtime.settings.follow_up_mode),
        )
        if added:
            await add_tools(tx, conversation_id, added)
        live = await tx.doc(LiveDoc, conversation_id)
        now = runtime.now()
        # The run's last entry so far: the newest result, or the assistant when no result has an entry.
        last = max([assistant, *results])
        if handoff is not None:
            message = {"role": "user", "content": handoff, "timestamp": now}
            entry = await tx.append_entry(
                ResetEntry,
                conversation_id,
                cast(EntryDraft, {"head": "self", "model": [message]}),
            )
            boundary.head = entry["id"]
            last = entry["id"]
        if after_run:
            held = hold_run(
                tx, live, runtime, {"reason": "terminate", "answer": assistant, "last": last}
            )
            if held is not None:
                return held
        if terminate:
            placed = await apply_boundary(tx, boundary, "final", now)
            end_run(tx, live, runtime.task_id, {"status": "done", "answer": assistant})
            if placed.users:
                await start_run(tx, conversation_id, live, placed.users, task_for(runtime), placed.first)
            return {
                "status": "terminal",
                "outcome": {"status": "completed", "result": {"entryId": assistant}},
            }
        run = live.get("run")
        turns = run["turns"] if run is not None and run["taskId"] == runtime.task_id else 0
        if max_turns is not None and turns >= max_turns:
            # The turn limit ends the run like a failure: ``after_failed_run`` decides the queued
            # items, and a continue resumes it on the round's results. The table was read for the
            # boundary already, before any write.
            policy = cast(AfterFailedRun, runtime.settings.after_failed_run)
            failure: _Failure = {"policy": policy}
            if policy == "continue":
                failure["boundary"] = boundary
            await _end_failed_run(
                tx,
                runtime,
                live,
                failure,
                {
                    "status": "unanswered",
                    "reason": "turn_limit",
                    "detail": "1 turn" if turns == 1 else f"{turns} turns",
                },
            )
            return {
                "status": "terminal",
                "outcome": {"status": "completed", "result": {"entryId": assistant}},
            }
        placed = await apply_boundary(tx, boundary, "postTools", now)
        if placed.reset:
            # The queued reset cut the run's context before an answer.
            end_run(tx, live, runtime.task_id, {"status": "unanswered", "reason": "reset"})
            if placed.users:
                await start_run(
                    tx,
                    conversation_id,
                    live,
                    placed.users,
                    task_for(runtime),
                    placed.first,
                    keep_failure=True,
                )
        else:
            for key in ("tools", "nestedTools"):
                if key in live:
                    del live[key]
            following = live.get("run")
            if following is not None and following["taskId"] == runtime.task_id:
                following["inputs"].extend(placed.users)
            hand_over(
                live,
                runtime.task_id,
                await create_generation(tx, conversation_id, task_for(runtime)),
            )
        return {
            "status": "terminal",
            "outcome": {"status": "completed", "result": {"entryId": assistant}},
        }

    await runtime.commit(finish, context)


def task_for(runtime: Any) -> Any:
    """The registry's generation task, the definition a successor run uses."""

    task = runtime.registry.task("pi.generation")
    if task is None:
        raise RuntimeError("Registry lacks the pi.generation task")
    return task


class _Failure(TypedDict):
    """What a failed run's end needs from the table, read before the commit's first table write."""

    policy: AfterFailedRun
    boundary: NotRequired[Boundary]


async def fail_nothing_to_answer(runtime: Any, context: Context) -> None:
    """End the run without a request: its context has nothing the model would answer."""

    message = "The conversation has nothing to answer"
    conversation_id = runtime.conversation_id

    async def fail(tx: Transaction) -> dict[str, Any]:
        failure = await _prepare_failure(tx, runtime)
        live = await tx.doc(LiveDoc, conversation_id)
        await _end_failed_run(
            tx, runtime, live, failure, {"status": "unanswered", "reason": "nothing_to_answer"}
        )
        return {
            "status": "terminal",
            "outcome": {
                "status": "failed",
                "error": {"message": message, "detail": {"reason": "nothing_to_answer"}},
            },
        }

    await runtime.commit(fail, context)


async def interrupted(
    runtime: Any, checkpoint: Mapping[str, Any], context: Context
) -> None:
    """End the in-flight attempt the host stopped as a failed one under ``settings.retry`` (spec §8.3).

    The committed partial becomes an aborted entry; the next attempt follows the backoff, a poll's by
    polling its deferred response again, and with no retry left the run ends ``interrupted``.
    """

    attempt = int(checkpoint["attempt"])
    compacted = checkpoint.get("compacted")
    policy = runtime.settings.retry
    retry = bool(policy.get("enabled", True)) and attempt <= int(policy.get("max_retries", 3))
    until = runtime.now() + retry_delay_ms(policy, attempt) if retry else 0
    polled = checkpoint if checkpoint["phase"] == "poll" else None
    if polled is None:
        text = f"The host stopped while the model was answering, on attempt {attempt}"
    else:
        text = f"The host stopped while the deferred answer was fetched, on attempt {attempt}"
    # A run that ends does not leave the provider's job running.
    if not retry and polled is not None:
        await _cancel_deferred(runtime, polled, context)
    conversation_id = runtime.conversation_id

    async def apply(tx: Transaction) -> dict[str, Any]:
        # Read before the first table write; only a failure uses it.
        failure = None if retry else await _prepare_failure(tx, runtime)
        live = await tx.doc(LiveDoc, conversation_id)
        await convert_partial(tx, live, conversation_id)
        if failure is None:
            live["generation"] = {"attempt": attempt, "retry": {"at": until, "error": text}}
            following: dict[str, Any] = {
                "phase": "retry",
                "attempt": attempt,
                **_compact_fields(compacted),
                "until": until,
            }
            if polled is not None:
                following["poll"] = {
                    "model": polled["model"],
                    **({"thinkingLevel": polled["thinkingLevel"]} if "thinkingLevel" in polled else {}),
                    "cutoff": polled["cutoff"],
                    "handle": polled["handle"],
                }
            return {"status": "sleeping", "checkpoint": following, "until": until}
        await _end_failed_run(
            tx,
            runtime,
            live,
            failure,
            {"status": "unanswered", "reason": "interrupted", "detail": text},
        )
        return {
            "status": "terminal",
            "outcome": {
                "status": "failed",
                "error": {"message": text, "detail": {"reason": "interrupted"}},
            },
        }

    await runtime.commit(apply, context)


def _deferred_of(checkpoint: Mapping[str, Any]) -> Mapping[str, Any] | None:
    """The deferred response a checkpoint polls, or will poll again after a retry's backoff."""

    if checkpoint["phase"] == "poll":
        return checkpoint
    if checkpoint["phase"] == "retry":
        return cast(Mapping[str, Any] | None, checkpoint.get("poll"))
    return None


async def _cancel_deferred(runtime: Any, polled: Mapping[str, Any], context: Context) -> None:
    """Cancel a deferred response no attempt will poll again; a failure is reported, never thrown.

    Only a *failure* is reported: ``CancelledError`` and the other teardown signals are how a task is
    ended at all, so they keep unwinding (``errors.is_failure``). Upstream's ``catch`` at
    ``generation.ts:589-596`` cannot express the difference -- aborting in Node is not cancelling, and
    vitest abandons a handler that never settles rather than cancelling it -- so swallowing everything
    here would leave a killed host's abort invocation un-cancellable forever.
    """

    ref = cast(ModelRef, polled["model"])
    model = runtime.models.get_model(ref["provider"], ref["modelId"])
    if model is None:
        return
    try:
        await runtime.models.cancel_deferred(
            model, cast(JsonObject, polled["handle"]), {"signal": runtime.signal}
        )
    except BaseException as error:
        # A provider call such as cancelling a deferred response is a host callback.
        if not is_failure(error):
            raise
        runtime.report(error, {"kind": "host", "callback": "models"})


async def _end_cut_off(runtime: Any, task: TaskRecord, context: Context) -> None:
    """End a run whose generation was cut off ``settings.restart_limit`` times in a row (spec §5.4).

    At the limit it still keeps a committed partial as an aborted entry and cancels a deferred response
    it polled; past the limit that cleanup may be what cut it off, so it ends without it.
    """

    checkpoint = task_checkpoint(task)
    text = f"The generation was interrupted {cut_off_count(task)} in its {checkpoint['phase']} phase"
    salvage = salvageable(task, runtime)
    polled = _deferred_of(checkpoint)
    if salvage and polled is not None:
        await _cancel_deferred(runtime, polled, context)
    conversation_id = runtime.conversation_id

    async def apply(tx: Transaction) -> dict[str, Any]:
        failure = await _prepare_failure(tx, runtime)
        live = await tx.doc(LiveDoc, conversation_id)
        if salvage:
            await convert_partial(tx, live, conversation_id)
        await _end_failed_run(
            tx,
            runtime,
            live,
            failure,
            {"status": "unanswered", "reason": "restart_limit", "detail": text},
        )
        return {
            "status": "terminal",
            "outcome": {
                "status": "failed",
                "error": {"message": text, "detail": {"reason": "restart_limit"}},
            },
        }

    await runtime.commit(apply, context)


async def _end_answered_cut_off(
    runtime: Any, task: TaskRecord, answer: EntryId, context: Context
) -> None:
    """End a run that answered once its ``finish`` or ``drain`` phase was cut off the limit (§5.4).

    The run answered, so it ends ``completed``, without a failure and without the tasks it would still
    have waited for -- marked, so the scheduler still reports it ``task_interrupted``. Queued items stay
    queued, as after a failed run.
    """

    checkpoint = task_checkpoint(task)
    text = f"The generation was interrupted {cut_off_count(task)} in its {checkpoint['phase']} phase"
    conversation_id = runtime.conversation_id

    async def apply(tx: Transaction) -> dict[str, Any]:
        live = await tx.doc(LiveDoc, conversation_id)
        end_run(tx, live, runtime.task_id, {"status": "done", "answer": answer})
        return ended_by_crashes(
            {
                "status": "terminal",
                "outcome": {"status": "completed", "result": {"entryId": answer}},
            },
            text,
        )

    await runtime.commit(apply, context)


async def _prepare_failure(tx: Transaction, runtime: Any) -> _Failure:
    settings = runtime.settings
    policy = cast(AfterFailedRun, settings.after_failed_run)
    if policy != "continue":
        return {"policy": policy}
    boundary = await prepare_boundary(
        tx,
        runtime.conversation_id,
        QueueModes(
            steering_mode=settings.steering_mode,
            follow_up_mode=settings.follow_up_mode,
        ),
    )
    return {"policy": policy, "boundary": boundary}


async def _end_failed_run(
    tx: Transaction,
    runtime: Any,
    live: Any,
    failure: _Failure,
    end: RunEndUnanswered,
) -> None:
    """End a failed run and do with the inputs queued behind it what ``after_failed_run`` says.

    ``keep`` leaves them queued, ``continue`` starts the next run with them, and ``withdraw`` settles
    them ``unanswered`` with reason ``run_failed`` while queued writes stay (spec section 6). The run a
    ``continue`` starts keeps the failure: it was started in the commit that ended the failed one.
    """

    conversation_id = runtime.conversation_id
    end_run(tx, live, runtime.task_id, end)
    if failure["policy"] == "withdraw":
        await withdraw_queued_inputs(tx, conversation_id, "run_failed")
    boundary = failure.get("boundary")
    if boundary is None:
        return
    placed = await apply_boundary(tx, boundary, "final", runtime.now())
    if placed.users:
        await start_run(
            tx, conversation_id, live, placed.users, task_for(runtime), placed.first, keep_failure=True
        )


async def asks_after_run(runtime: Any, context: Context) -> bool:
    """Whether the phase's agent selects an ``afterRun`` hook, so a run that answers waits for its
    tasks (spec section 8.3)."""

    hooks = agent_hooks(await runtime.agent(context), GENERATION_TASK_NAME)
    return any(callable(entry["handlers"].get("afterRun")) for entry in hooks)


def takes_continuation(continuation: Any, boundary: Boundary) -> bool:
    """Whether an answer's ``onYield`` continuation is taken (spec section 8.3).

    Decided from the inbox before the final boundary places anything: only when it holds no user item,
    of which the boundary would select one, and no reset, which would otherwise run first. A
    continuation starts the turn count over.
    """

    if continuation is None:
        return False
    items = boundary.inbox["items"]
    return not any(item["mode"] in ("steer", "followUp") for item in items) and not has_queued_reset(
        items
    )


def hold_run(tx: Transaction, live: Any, runtime: Any, end: Mapping[str, Any]) -> dict[str, Any] | None:
    """Commit A of a run that answered with ``afterRun`` hooks selected (spec section 8.3).

    Settle the run's inputs ``done`` with the answer and keep ``pi.live.run`` for the after-run tasks,
    then ask the hooks in ``finish``. The final boundary waits for the run's end, so queued items stay
    queued. A run the generation no longer owns is left alone.
    """

    run = live.get("run")
    if run is None or run["taskId"] != runtime.task_id:
        return None
    for submitted in list(run["inputs"]):
        tx.settle_submission(cast(SubmissionId, submitted), {"status": "done", "answer": end["answer"]})
    run["inputs"] = []
    run["afterRun"] = {}
    for key in ("generation", "tools", "nestedTools"):
        if key in live:
            del live[key]
    # A run started before `first` was recorded has its answer as its first entry.
    summary: RunSummary = {
        "reason": end["reason"],
        "first": run.get("first") if run.get("first") is not None else end["answer"],
        "answer": end["answer"],
        "last": end["last"],
    }
    return {"status": "running", "checkpoint": {"phase": "finish", "run": summary}}


def prepare_run_end_tasks(
    runtime: Any, requests: Sequence[Mapping[str, Any]], prepared: list[dict[str, Any]]
) -> None:
    """Check the tasks one ``afterRun`` hook asked for, off the line, and add those that pass.

    A broken request is skipped instead of failing the creating commit: its kind must be an installed
    task that is not built-in, its input JSON, and its definition's ``initial()`` must return a JSON
    checkpoint of one of its phases. The task is created from the installed definition, as every task
    runs under it, with that checkpoint, so ``initial()`` runs once. Then throw the rejections, which
    ``hooks.each`` reports against the hook's extension.
    """

    rejected: list[Exception] = []
    for request in requests:
        try:
            asked = request["task"]
            name = str(asked.definition.name)
            if name.startswith("pi."):
                raise ValueError(f"An afterRun hook cannot start the built-in task {name}")
            installed = runtime.registry.task(name)
            if installed is None:
                raise ValueError(f"Task {name} is not installed")
            input = copy_json(request["input"])
            definition = installed.definition
            checkpoint = copy_json(definition.initial(input))
            if not isinstance(checkpoint, Mapping) or checkpoint.get("phase") not in definition.phases:
                phase = checkpoint.get("phase") if isinstance(checkpoint, Mapping) else checkpoint
                raise ValueError(f"Task {name} starts at the unknown phase {phase}")
            prepared.append(
                {
                    "task": Task(
                        replace(definition, initial=lambda _input, held=checkpoint: held)
                    ),
                    "input": input,
                }
            )
        except Exception as error:
            rejected.append(error)
    if len(rejected) == 1:
        raise rejected[0]
    if len(rejected) > 1:
        raise ExceptionGroup(f"{len(rejected)} afterRun task requests were rejected", rejected)


async def end_answered_run(runtime: Any, answer: EntryId, context: Context) -> None:
    """Commit B of a run that answered (spec section 8.3): its after-run tasks are terminal, or there
    were none.

    Place what the final boundary selects, end the run without a failure, and start the next one for
    selected user items.
    """

    conversation_id = runtime.conversation_id

    async def finish(tx: Transaction) -> dict[str, Any]:
        settings = runtime.settings
        boundary = await prepare_boundary(
            tx,
            conversation_id,
            QueueModes(settings.steering_mode, settings.follow_up_mode),
        )
        live = await tx.doc(LiveDoc, conversation_id)
        placed = await apply_boundary(tx, boundary, "final", runtime.now())
        end_run(tx, live, runtime.task_id, {"status": "done", "answer": answer})
        if placed.users:
            await start_run(tx, conversation_id, live, placed.users, task_for(runtime), placed.first)
        return {
            "status": "terminal",
            "outcome": {"status": "completed", "result": {"entryId": answer}},
        }

    await runtime.commit(finish, context)


async def fail_model_error(runtime: Any, text: str, context: Context) -> None:
    conversation_id = runtime.conversation_id

    async def fail(tx: Transaction) -> dict[str, Any]:
        failure = await _prepare_failure(tx, runtime)
        live = await tx.doc(LiveDoc, conversation_id)
        await _end_failed_run(
            tx,
            runtime,
            live,
            failure,
            {"status": "unanswered", "reason": "model_error", "detail": text},
        )
        return {
            "status": "terminal",
            "outcome": {
                "status": "failed",
                "error": {"message": text, "detail": {"reason": "model_error"}},
            },
        }

    await runtime.commit(fail, context)


async def fail_no_model(runtime: Any, ref: ModelRef | None, context: Context) -> None:
    message = (
        "No model is configured"
        if ref is None
        else f"Model {ref['provider']}/{ref['modelId']} is not available"
    )
    conversation_id = runtime.conversation_id

    async def fail(tx: Transaction) -> dict[str, Any]:
        failure = await _prepare_failure(tx, runtime)
        live = await tx.doc(LiveDoc, conversation_id)
        await _end_failed_run(
            tx,
            runtime,
            live,
            failure,
            {
                "status": "unanswered",
                "reason": "no_model",
                "detail": message,
                "settlement": {"status": "unanswered", "reason": "no_model"},
            },
        )
        return {
            "status": "terminal",
            "outcome": {
                "status": "failed",
                "error": {"message": message, "detail": {"reason": "no_model"}},
            },
        }

    await runtime.commit(fail, context)


def compaction_failure(outcome: Mapping[str, Any]) -> str:
    status = outcome.get("status")
    if status in ("failed", "faulted"):
        return f"Compaction failed: {cast(Mapping[str, Any], outcome.get('error') or {}).get('message', '')}"
    if status == "orphaned":
        return f"Compaction failed: {outcome.get('reason', '')}"
    return "Compaction was aborted"


def threshold_compaction(
    view: ContextView,
    planned: Sequence[Mapping[str, Any]],
    context_window: int,
    policy: Any,
) -> str | None:
    """Which threshold compaction preparation starts before its request (spec section 8.3).

    ``blocking`` above ``contextWindow - reserveTokens``, ``background`` above the background
    threshold, and only when range selection finds a cut. The caller starts a background one only
    while no compaction is listed.
    """

    if not policy.enabled or context_window <= 0:
        return None
    planned_messages = [
        message
        for entry in planned
        for message in cast(Sequence[Mapping[str, Any]], entry.get("model") or ())
    ]
    tokens = estimate_context(view, planned_messages)
    blocking = context_window - policy.reserve_tokens
    background = blocking - policy.background_tokens
    over = (
        "blocking"
        if tokens > blocking
        else "background"
        if policy.background_tokens > 0 and tokens > background
        else None
    )
    if over is None or select_cut(view, policy.keep_recent_tokens) is None:
        return None
    return over


async def convert_partial(
    tx: Transaction, live: Any, conversation_id: ConversationId
) -> None:
    """Append a committed partial as an aborted assistant entry; the caller replaces or removes it."""

    generation = live.get("generation")
    if generation is None:
        return
    partial = generation.get("message")
    if partial is None:
        return
    message = cast(dict[str, Any], copy_json(_plain(partial)))
    message["stopReason"] = "aborted"
    await append_assistant(tx, conversation_id, message)


async def append_assistant(
    tx: Transaction, conversation_id: ConversationId, message: Mapping[str, Any]
) -> Any:
    """Append a provider result and add its usage to ``pi.usage`` in the same commit."""

    provider = str(message.get("provider") or "")
    model = str(message.get("model") or "")
    await record_usage(
        tx,
        conversation_id,
        "models",
        f"{provider}/{model}",
        cast(Mapping[str, Any], message.get("usage") or {}),
    )
    return await tx.append_entry(
        AssistantEntry,
        conversation_id,
        cast(EntryDraft, {"model": [cast(MessageRecord, copy_json(message))]}),
    )


async def create_generation(
    tx: Transaction, conversation_id: ConversationId, task: Any = GenerationTask
) -> TaskId:
    """A generation owned by its conversation."""

    return await tx.create_task(
        task, {}, {"ownership": {"kind": "conversation"}, "conversationId": conversation_id}
    )


def hand_over(live: Any, from_id: TaskId, to_id: TaskId) -> None:
    """Hand run control from ``from_id`` to ``to_id``; the run's inputs move with it."""

    run = live.get("run")
    if run is not None and run["taskId"] == from_id:
        run["taskId"] = to_id


# ── Partial writes ──────────────────────────────────────────────────────────


def _plain(value: Any) -> Any:
    """A detached JSON value for a draft member."""

    if isinstance(value, (DraftObject, DraftList)):
        return value.snapshot()
    return value


def _is_record(value: Any) -> bool:
    return isinstance(value, (dict, DraftObject))


def _is_array(value: Any) -> bool:
    return isinstance(value, (list, DraftList))


__all__ = [
    "DEFAULT_POLL_AFTER_MS",
    "GenerationCheckpoint",
    "GenerationInput",
    "GenerationResult",
    "GenerationTask",
    "append_assistant",
    "classify",
    "compaction_failure",
    "convert_partial",
    "create_generation",
    "fail_model_error",
    "fail_no_model",
    "hand_over",
    "stream_response",
    "threshold_compaction",
]
