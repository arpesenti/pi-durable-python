"""Agent state, settings, and registry-backed agent resolution."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from typing import Any, cast

from ..documents import define_doc
from ..session.session import persist_within
from ..session.transaction import Transaction
from ..types import ConversationId, ConversationRecord
from .types import (
    DEFAULT_AFTER_FAILED_RUN,
    DEFAULT_RESTART_LIMIT,
    Agent,
    CompactionSettings,
    Extension,
    PromptSection,
    RegistrySnapshot,
    Settings,
    ToolRegistration,
)

INSTRUCTIONS_KEY = "instructions"

DEFAULT_RETRY_POLICY: dict[str, Any] = {
    "enabled": True,
    "max_retries": 3,
    "base_delay_ms": 2_000,
    "max_agent_delay_ms": 60_000,
}

DEFAULT_COMPACTION_POLICY: dict[str, Any] = {
    "enabled": True,
    "reserve_tokens": 16_384,
    "keep_recent_tokens": 20_000,
    "background_tokens": 32_768,
}

DEFAULT_PROGRESS_POLICY: dict[str, Any] = {
    "partial_interval_ms": 100,
    "output_interval_ms": 100,
    #: How long a deferred commit, including one of running progress, may stay in memory unstored
    #: (`CommitPersistence`); a crash loses at most about this much of an answer (`agent.ts:77`).
    "persist_within_ms": 1_000,
}

DEFAULT_CONTEXT_RETENTION_MS = 600_000


def restart_limit(limit: Any) -> int | float:
    """A restart limit as given when it is a number of restarts, ``1`` or more, rounded down.

    ``math.inf`` never parks a task; anything else means the default.
    """

    if isinstance(limit, bool) or not isinstance(limit, (int, float)):
        return DEFAULT_RESTART_LIMIT
    if limit != limit or limit < 1:  # NaN, or fewer than one restart
        return DEFAULT_RESTART_LIMIT
    return limit if limit == float("inf") else int(limit)

AgentDoc = define_doc(
    {
        "kind": "pi.agent",
        "version": 1,
        "scope": "conversation",
        "history": "rewindable",
        "fork": "asOf",
        "initial": lambda: {},
        "checkpoint_when": lambda _state, _ops, _info: True,
    }
)


def _field(value: Any, name: str, default: Any = None) -> Any:
    if isinstance(value, Mapping):
        return value.get(name, default)
    return getattr(value, name, default)


def resolve_settings(settings: Any) -> Settings:
    """Resolve the host settings: every field over its built-in default, object fields merged."""

    extensions = _field(settings, "extensions")
    merged_retry = dict(DEFAULT_RETRY_POLICY)
    merged_retry.update(_field(settings, "retry", {}) or {})
    merged_compaction = dict(DEFAULT_COMPACTION_POLICY)
    merged_compaction.update(_field(settings, "compaction", {}) or {})
    progress_partial = _field(settings, "progress", {}) or {}
    progress = dict(DEFAULT_PROGRESS_POLICY)
    for key in progress:
        value = _field(progress_partial, key)
        if value is not None:
            progress[key] = value
    # A host may hand Infinity or refuse a number outright, and the Session reads this at each use.
    progress["persist_within_ms"] = persist_within(progress["persist_within_ms"])
    return Settings(
        extensions=extensions,
        stream=dict(_field(settings, "stream", {}) or {}),
        retry=merged_retry,
        compaction=merged_compaction,
        progress=progress,
        tool_execution=_field(settings, "tool_execution", "parallel"),
        steering_mode=_field(settings, "steering_mode", "one-at-a-time"),
        follow_up_mode=_field(settings, "follow_up_mode", "one-at-a-time"),
        context_retention_ms=_field(
            settings, "context_retention_ms", DEFAULT_CONTEXT_RETENTION_MS
        ),
        document_retention_ms=_field(settings, "document_retention_ms", 600_000),
        after_failed_run=_field(settings, "after_failed_run", DEFAULT_AFTER_FAILED_RUN),
        restart_limit=restart_limit(_field(settings, "restart_limit")),
    )


async def add_tools(tx: Transaction, conversation_id: ConversationId, added: list[str]) -> None:
    """The ``addTools`` of a tool round, applied to ``tools`` and ``modelTools`` for the next request.

    An array gets each name it lacks appended, and ``{ remove }`` loses the names. An unset ``tools``
    already enables every tool, so nothing is written for it. An unset or object ``modelTools`` also
    gets each name appended to its ``add``, which loads deferred tools and has no effect for others.
    By name, without the registry: a tool that is not registered now is offered once it is again.
    """

    state = await tx.doc(AgentDoc, conversation_id)
    tools = state.get("tools")
    if isinstance(tools, list) or hasattr(tools, "append"):
        for name in added:
            if name not in tools:
                tools.append(name)
    elif tools is not None:
        removals = [item for item in tools.get("remove") or () if item not in added]
        if len(removals) != len(tools.get("remove") or ()):
            tools["remove"] = removals
    model_tools = state.get("modelTools")
    if isinstance(model_tools, list) or hasattr(model_tools, "append"):
        for name in added:
            if name not in model_tools:
                model_tools.append(name)
        return
    current_removals = (model_tools.get("remove") if model_tools else None) or ()
    removals = [item for item in current_removals if item not in added]
    additions = list((model_tools.get("add") if model_tools else None) or ())
    for name in added:
        if name not in additions:
            additions.append(name)
    state["modelTools"] = {**({"remove": removals} if removals else {}), "add": additions}


async def configure(tx: Transaction, conversation_id: ConversationId, change: Mapping[str, Any]) -> None:
    """Apply one change to ``pi.agent``: a given field replaces the stored one, ``None`` clears it."""

    for key, value in change.items():
        if _CHANGE_FIELDS.get(key, key) == "maxTurns":
            _check_max_turns(value)
        elif _CHANGE_FIELDS.get(key, key) == "compaction":
            _check_compaction(value)
    state = await tx.doc(AgentDoc, conversation_id)
    for key, value in change.items():
        field = _CHANGE_FIELDS.get(key, key)
        if field not in _AGENT_FIELDS:
            continue
        if value is None:
            state.pop(field, None)
        elif field in ("extensions", "tools", "modelTools"):
            state[field] = _names(value)
        elif field == "compaction":
            state[field] = _stored_compaction(value)
        else:
            state[field] = value


def _check_max_turns(value: Any) -> None:
    """Reject a turn bound that is not an integer ``1`` or more; ``None`` clears it, as any field."""

    if value is None or (isinstance(value, int) and not isinstance(value, bool) and value >= 1):
        return
    raise ValueError(f"maxTurns must be an integer 1 or more, got {value!r}")


_COMPACTION_TOKEN_FIELDS = (
    ("reserve_tokens", "reserveTokens"),
    ("keep_recent_tokens", "keepRecentTokens"),
    ("background_tokens", "backgroundTokens"),
)


def _check_compaction(value: Any) -> None:
    """Reject settings that are not a mapping, or whose token counts are not integers ``0`` or more;
    ``None`` clears them, as any field. A rejected change leaves the stored settings as they were.
    """

    if value is None:
        return
    _check_compaction_policy(value, "compaction")
    _check_compaction_overrides(value.get("model_overrides"), "compaction.model_overrides")


def _check_compaction_policy(policy: Any, label: str) -> None:
    if not isinstance(policy, Mapping):
        raise ValueError(f"{label} must be a mapping, got {policy!r}")
    for python_key, stored_key in _COMPACTION_TOKEN_FIELDS:
        token = policy.get(python_key)
        if token is None:
            continue
        if not (isinstance(token, int) and not isinstance(token, bool) and token >= 0):
            raise ValueError(f"{label}.{stored_key} must be an integer 0 or more, got {token!r}")


def _check_compaction_overrides(overrides: Any, label: str) -> None:
    if overrides is None:
        return
    if not isinstance(overrides, Mapping):
        raise ValueError(f"{label} must be a mapping, got {overrides!r}")
    for key, override in overrides.items():
        _check_compaction_policy(override, f"{label}[{key!r}]")


def _stored_compaction(settings: Mapping[str, Any]) -> dict[str, Any]:
    """The stored copy of a conversation's compaction settings: camelCase, without undefined fields."""

    stored: dict[str, Any] = {}
    if settings.get("enabled") is not None:
        stored["enabled"] = settings["enabled"]
    for python_key, stored_key in _COMPACTION_TOKEN_FIELDS:
        if settings.get(python_key) is not None:
            stored[stored_key] = settings[python_key]
    overrides = settings.get("model_overrides")
    if overrides is not None:
        stored["modelOverrides"] = {
            key: _stored_compaction_policy(override) for key, override in overrides.items()
        }
    return stored


def _stored_compaction_policy(policy: Mapping[str, Any]) -> dict[str, Any]:
    stored: dict[str, Any] = {}
    if policy.get("enabled") is not None:
        stored["enabled"] = policy["enabled"]
    for python_key, stored_key in _COMPACTION_TOKEN_FIELDS:
        if policy.get(python_key) is not None:
            stored[stored_key] = policy[python_key]
    return stored


def _resolved_compaction(stored: Any) -> CompactionSettings | None:
    """The stored camelCase copy back to the Python-facing shape, for ``Agent.compaction``."""

    if stored is None:
        return None
    resolved: dict[str, Any] = {}
    if stored.get("enabled") is not None:
        resolved["enabled"] = stored["enabled"]
    for python_key, stored_key in _COMPACTION_TOKEN_FIELDS:
        if stored.get(stored_key) is not None:
            resolved[python_key] = stored[stored_key]
    overrides = stored.get("modelOverrides")
    if overrides is not None:
        resolved["model_overrides"] = {
            key: _resolved_compaction_policy(override) for key, override in overrides.items()
        }
    return cast(CompactionSettings, resolved)


def _resolved_compaction_policy(policy: Mapping[str, Any]) -> dict[str, Any]:
    resolved: dict[str, Any] = {}
    if policy.get("enabled") is not None:
        resolved["enabled"] = policy["enabled"]
    for python_key, stored_key in _COMPACTION_TOKEN_FIELDS:
        if policy.get(stored_key) is not None:
            resolved[python_key] = policy[stored_key]
    return resolved


_CHANGE_FIELDS = {
    "thinking_level": "thinkingLevel",
    "model_tools": "modelTools",
    "max_turns": "maxTurns",
}

_AGENT_FIELDS = frozenset(
    {
        "model",
        "thinkingLevel",
        "extensions",
        "tools",
        "modelTools",
        "instructions",
        "cwd",
        "maxTurns",
        "compaction",
    }
)


def _names(value: Any) -> Any:
    """Store names, not objects, for an agent selection change; a dict keeps its list fields."""

    if isinstance(value, Mapping):
        return {key: [_name(item) for item in items] for key, items in value.items()}
    if isinstance(value, (list, tuple)):
        return [_name(item) for item in value]
    return value


def _name(item: Any) -> Any:
    return getattr(item, "name", item)


async def create_agent(tx: Transaction, conversation: ConversationRecord) -> None:
    """Built-in part of every commit that creates a conversation: copy the owner's agent state."""

    if "parent" in conversation:
        return
    state = await tx.doc(AgentDoc, conversation["id"])
    owner = conversation.get("owner")
    if owner is None:
        return
    owner_state = await tx.doc(AgentDoc, owner["conversationId"])
    state.update(cast(Mapping[str, Any], owner_state))


def agent_hooks(agent: Agent, task_name: str) -> list[dict[str, Any]]:
    """Handlers of the selected extensions' hooks for a task name, with the extension, in order."""

    return [
        {"extension": extension.name, "handlers": hook.handlers}
        for extension in agent.extensions
        for hook in extension.hooks
        if hook.task == task_name
    ]


def last_extension(
    extensions: Sequence[Extension], matches: Callable[[Extension], bool]
) -> str | None:
    """The last of ``extensions`` that ``matches``, by name: the code that runs last wins."""

    found: str | None = None
    for extension in extensions:
        if matches(extension):
            found = extension.name
    return found


def section_extension(agent: Agent, key: str) -> str | None:
    """The extension whose code a section runs: the last selected one that provides or wraps it."""

    def matches(extension: Extension) -> bool:
        return any(section.key == key for section in extension.sections) or any(
            wrap.section == key for wrap in extension.wraps
        )

    return last_extension(agent.extensions, matches)


def tool_extension(agent: Agent, name: str) -> str | None:
    """The extension whose code a tool runs: the last selected one that provides or wraps it."""

    def matches(extension: Extension) -> bool:
        return any(tool.name == name for tool in extension.tools) or any(
            wrap.tool == name for wrap in extension.wraps
        )

    return last_extension(agent.extensions, matches)


def resolve_agent(
    state: Mapping[str, Any] | None,
    snapshot: RegistrySnapshot,
    settings: Settings,
    report: Callable[[BaseException, str], None],
) -> Agent:
    """Resolve an agent from its stored state, a registry snapshot, and resolved settings.

    ``report`` gets a wrapper's failure with the name of the wrapper's extension.
    """

    stored = dict(state or {})
    extensions = _select_extensions(stored.get("extensions"), snapshot, settings)

    composed: dict[str, ToolRegistration] = {}
    for extension in extensions:
        for tool in extension.tools:
            composed[tool.name] = tool
    sections: dict[str, PromptSection] = {}
    for extension in extensions:
        for section in extension.sections:
            sections[section.key] = section
    for extension in extensions:
        for wrap in extension.wraps:
            wrap_report = _wrap_report(report, extension.name)
            if wrap.tool is not None and wrap.wrap is not None:
                _apply_wrap(composed, wrap.tool, wrap.wrap, lambda tool: tool.name, wrap_report)
            elif wrap.section is not None and wrap.wrap is not None:
                _apply_wrap(sections, wrap.section, wrap.wrap, lambda section: section.key, wrap_report)

    enabled = _filter_tools(list(composed.values()), stored.get("tools"))
    model_callable = [tool for tool in enabled if tool.callers is None or "model" in tool.callers]
    tools = _offered_tools(model_callable, stored.get("modelTools"))
    offered = {tool.name for tool in tools}
    deferred = [tool for tool in model_callable if tool.deferred and tool.name not in offered]
    callable_tools = [tool for tool in enabled if tool.callers is None or "tools" in tool.callers]

    instructions = stored.get("instructions")
    agent_sections = list(sections.values())
    if instructions is not None:
        agent_sections.append(
            PromptSection(key=INSTRUCTIONS_KEY, render=lambda *_args: instructions)
        )

    return Agent(
        model=stored.get("model"),
        thinking_level=stored.get("thinkingLevel", "off"),
        extensions=extensions,
        tools=tools,
        callable=callable_tools,
        deferred=deferred,
        sections=agent_sections,
        instructions=instructions,
        cwd=stored.get("cwd"),
        max_turns=stored.get("maxTurns"),
        compaction=_resolved_compaction(stored.get("compaction")),
    )


def _wrap_report(report: Callable[[BaseException, str], None], name: str) -> Callable[[BaseException], None]:
    """A wrapper's failure, tagged with the name of the wrapper's extension."""

    def bounded(error: BaseException) -> None:
        report(error, name)

    return bounded


def _apply_wrap(
    items: dict[str, Any],
    target: str,
    wrap: Callable[..., Any],
    name_of: Callable[[Any], str],
    report: Callable[..., None],
) -> None:
    item = items.get(target)
    if item is None:
        return
    try:
        wrapped = wrap(item)
        renamed = name_of(wrapped)
        if renamed != target:
            raise ValueError(f"Wrapper renamed {target} to {renamed}")
        items[target] = wrapped
    except Exception as error:
        items.pop(target, None)
        report(error)


def _offered_tools(
    tools: list[ToolRegistration],
    filter_value: Any,
) -> list[ToolRegistration]:
    if isinstance(filter_value, (list, tuple)):
        return _filter_tools(tools, filter_value)
    removed = _name_set(_field(filter_value, "remove", []))
    kept = [tool for tool in tools if not tool.deferred and tool.name not in removed]
    by_name = {tool.name: tool for tool in tools}
    loaded: list[ToolRegistration] = []
    for name in _unique_names(_field(filter_value, "add", [])):
        tool = by_name.get(name)
        if tool is not None and tool.deferred and name not in removed:
            loaded.append(tool)
    return [*kept, *loaded]


def _filter_tools(tools: list[ToolRegistration], filter_value: Any) -> list[ToolRegistration]:
    if filter_value is None:
        return tools
    if isinstance(filter_value, (list, tuple)):
        by_name = {tool.name: tool for tool in tools}
        return [by_name[name] for name in _unique_names(filter_value) if name in by_name]
    removed = _name_set(_field(filter_value, "remove", []))
    return [tool for tool in tools if tool.name not in removed]


def _unique_names(items: Any) -> list[str]:
    """Names in order, a repeated name only at its first position."""

    names: list[str] = []
    seen: set[str] = set()
    for item in items:
        name = _name(item)
        if name not in seen:
            seen.add(name)
            names.append(name)
    return names


def _name_set(items: Any) -> set[str]:
    return {_name(item) for item in items}


def _select_extensions(
    stored: Any,
    snapshot: RegistrySnapshot,
    settings: Settings,
) -> list[Extension]:
    if isinstance(stored, (list, tuple)):
        selected = _unique_names(stored)
    else:
        if settings.extensions is not None:
            base = _unique_names(settings.extensions)
        else:
            base = _unique_names(snapshot.installed())
        edit = stored if isinstance(stored, Mapping) else {}
        removed = _name_set(edit.get("remove", []))
        selected = [
            name
            for name in _unique_names([*base, *edit.get("add", [])])
            if name not in removed
        ]
    extensions: list[Extension] = []
    for name in selected:
        extension = snapshot.extension(name)
        if extension is not None:
            extensions.append(extension)
    return extensions


__all__ = [
    "AgentDoc",
    "DEFAULT_COMPACTION_POLICY",
    "DEFAULT_CONTEXT_RETENTION_MS",
    "DEFAULT_PROGRESS_POLICY",
    "DEFAULT_RESTART_LIMIT",
    "DEFAULT_RETRY_POLICY",
    "INSTRUCTIONS_KEY",
    "add_tools",
    "agent_hooks",
    "configure",
    "create_agent",
    "last_extension",
    "resolve_agent",
    "resolve_settings",
    "restart_limit",
    "section_extension",
    "tool_extension",
]
