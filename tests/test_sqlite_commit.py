"""Translated v1.5.1 ``sqlite-commit`` suite: random batch calls compared against the memory
reference storage, and the statement count of a call, which must not grow with its batches.

``SqliteStorage.commit_batches()`` checks the group's state up front and writes the accepted batches
per table in multi-row statements (:mod:`pi_durable.storage.sqlite.commit`), so this suite holds the
two halves of that shape to account: a group must leave exactly the rows its batches leave alone,
and a call must cost a few statements whatever its number of batches.
"""

from __future__ import annotations

import asyncio
import json
import shutil
import tempfile
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, cast

import pytest

from pi_durable import MemoryStorage
from pi_durable.context import BACKGROUND_CONTEXT as context
from pi_durable.ids import (
    ROOT_CONVERSATION_ID,
    Seq,
)
from pi_durable.storage.sqlite import SqliteStorage
from pi_durable.storage.sqlite.database import SqliteDatabase, SqliteExecutor, SqliteValue
from pi_durable.storage.sqlite.posix import open_posix_sqlite_database
from pi_durable.types import Storage

_OPEN: list[Any] = []
_TEMP_DIRECTORIES: list[Path] = []


@pytest.fixture(autouse=True)
async def _cleanup() -> Any:
    yield
    while _OPEN:
        await _OPEN.pop().close(context)
    while _TEMP_DIRECTORIES:
        shutil.rmtree(_TEMP_DIRECTORIES.pop(), ignore_errors=True)


def _temp_directory(prefix: str = "pi-durable-sqlite-commit-") -> Path:
    directory = Path(tempfile.mkdtemp(prefix=prefix))
    _TEMP_DIRECTORIES.append(directory)
    return directory


async def _open_database() -> SqliteDatabase:
    return await open_posix_sqlite_database(str(_temp_directory() / "storage.sqlite"))


async def _open_storage(db: SqliteDatabase) -> SqliteStorage:
    storage = await SqliteStorage.open(db)
    _OPEN.append(storage)
    return storage


class _Random:
    """Deterministic pseudo-random numbers (mulberry32), so a failing seed reproduces."""

    def __init__(self, seed: int) -> None:
        self._state = seed & 0xFFFFFFFF

    def _next(self) -> float:
        self._state = (self._state + 0x6D2B79F5) & 0xFFFFFFFF
        t = self._state
        t = ((t ^ (t >> 15)) * (t | 1)) & 0xFFFFFFFF
        t = (t ^ ((t + ((t ^ (t >> 7)) * (t | 61)) & 0xFFFFFFFF) & 0xFFFFFFFF)) & 0xFFFFFFFF
        return ((t ^ (t >> 14)) & 0xFFFFFFFF) / 4294967296

    def int(self, maximum: int) -> int:
        return int(self._next() * maximum)

    def pick(self, values: Sequence[Any]) -> Any:
        return values[self.int(len(values))]

    def chance(self, probability: float) -> bool:
        return self._next() < probability


@dataclass
class _World:
    """What the generator has proposed so far: the pools later writes reuse, valid or not."""

    next_id: int
    conversations: list[int]
    entries: list[int]
    tasks: list[int]
    submissions: list[int]
    documents: list[dict[str, Any]]
    seqs: list[Seq]
    #: The documents the current call created or changed, with the version it gave them last: later
    #: batches of the call target them, so batches depend on the ones before them in the same call.
    call: dict[int, int] = field(default_factory=dict)
    #: The addresses this call retired: later batches may create at them.
    retired: list[dict[str, Any]] = field(default_factory=list)


TASK_STATES = [
    {"status": "pending", "checkpoint": {"phase": "ready"}},
    {"status": "running", "checkpoint": {"phase": "ready"}},
    {"status": "terminal", "outcome": {"kind": "returned", "value": 1}},
]


def _fresh(world: _World) -> int:
    value = world.next_id
    world.next_id += 1
    return value


def _any_id(world: _World, rng: _Random) -> int:
    """Any ID the world knows, of any table: a write reusing it is often refused."""

    pools = [
        pool
        for pool in (
            world.conversations,
            world.entries,
            world.tasks,
            world.submissions,
            [document["id"] for document in world.documents],
        )
        if pool
    ]
    return _fresh(world) if not pools else rng.pick(rng.pick(pools))


def _random_address(world: _World, rng: _Random, id: int) -> dict[str, Any]:
    kind = rng.pick(["a", "b"])
    key = None if rng.chance(0.5) else rng.pick(["x", "y"])
    base: dict[str, Any] = {"id": id, "kind": kind}
    if key is not None:
        base["key"] = key
    scope = rng.int(3)
    if scope == 0:
        return {**base, "scope": {"kind": "session"}}
    if scope == 1 and world.tasks:
        return {**base, "scope": {"kind": "task", "taskId": rng.pick(world.tasks)}}
    conversation_id = rng.pick(world.conversations)
    if rng.chance(0.5):
        return {
            **base,
            "scope": {"kind": "conversation", "conversationId": conversation_id},
            "history": "latest",
            "fork": "current",
        }
    return {
        **base,
        "scope": {"kind": "conversation", "conversationId": conversation_id},
        "history": "rewindable",
        "fork": "asOf",
    }


def _random_content(rng: _Random, version: int) -> dict[str, Any]:
    if rng.chance(0.4):
        return {
            "kind": "base",
            "version": version if rng.chance(0.8) else version + 1,
            "value": {"n": rng.int(100), "at": rng.int(5)},
        }
    return {
        "kind": "delta",
        "version": version if rng.chance(0.85) else version + 1,
        "ops": [["s", ["n"], rng.int(100)]],
    }


async def _random_write(world: _World, rng: _Random, reference: MemoryStorage) -> dict[str, Any]:
    """One random write, biased toward valid ones, with ``reference`` telling which documents are live."""

    choice = rng.int(9)
    if choice == 0:
        id = _fresh(world) if rng.chance(0.85) else _any_id(world, rng)
        world.conversations.append(id)
        return {"type": "conversation", "value": {"id": id}}
    if choice in (1, 2):
        id = _fresh(world) if rng.chance(0.9) else _any_id(world, rng)
        world.entries.append(id)
        head = {"head": rng.pick(world.entries)} if rng.chance(0.2) and world.entries else {}
        return {
            "type": "entry",
            "value": {
                "id": id,
                "conversationId": rng.pick(world.conversations),
                "kind": "note",
                "data": rng.int(1000),
                **head,
            },
        }
    if choice == 3:
        if world.tasks and rng.chance(0.6):
            id = rng.pick(world.tasks)
        else:
            id = _fresh(world) if rng.chance(0.9) else _any_id(world, rng)
        world.tasks.append(id)
        return {
            "type": "task",
            "value": {
                "id": id,
                "conversationId": rng.pick(world.conversations),
                "kind": rng.pick(["t.one", "t.two"]),
                "version": 1,
                "input": {"value": rng.int(10)},
                "state": rng.pick(TASK_STATES),
                "background": rng.chance(0.5),
                "abortRequested": rng.chance(0.2),
            },
        }
    if choice == 4:
        if world.submissions and rng.chance(0.5):
            id = rng.pick(world.submissions)
        else:
            id = _fresh(world) if rng.chance(0.9) else _any_id(world, rng)
        world.submissions.append(id)
        # One request ID per submission: storages differ on duplicates, which the Session never writes.
        request = {"requestId": f"r{id}"} if rng.chance(0.5) else {}
        return {
            "type": "submission",
            "value": {
                "id": id,
                "conversationId": rng.pick(world.conversations),
                "type": "input",
                "status": "queued",
                **request,
            },
        }
    if choice == 5:
        id = _fresh(world) if rng.chance(0.9) else _any_id(world, rng)
        # Often at an address the call retired or another document has: the address's live count decides.
        if world.retired and rng.chance(0.5):
            record = {**rng.pick(world.retired), "id": id}
        elif world.documents and rng.chance(0.3):
            record = {**rng.pick(world.documents)["record"], "id": id}
        else:
            record = _random_address(world, rng, id)
        world.documents.append({"id": id, "record": record})
        world.call[id] = 1
        return {
            "type": "document.create",
            "record": record,
            "content": {"kind": "base", "version": 1, "value": {"n": 0, "at": 0}},
        }
    if choice in (6, 7):
        if not world.documents:
            return await _random_write(world, rng, reference)
        if world.call and rng.chance(0.4):
            id = rng.pick(list(world.call.keys()))
        else:
            id = (await _pick_document(rng, reference, world.documents))["id"]
        if rng.chance(0.25):
            record = next(document for document in world.documents if document["id"] == id)["record"]
            world.retired.append(record)
            world.call.pop(id, None)
            return {"type": "document.retire", "id": id}
        stored = await reference.document(id, "current", context)
        version = world.call.get(id) or (1 if stored is None else stored["version"])
        content = _random_content(rng, version)
        world.call[id] = content["version"]
        return {"type": "document.change", "id": id, "content": content}
    sources = [
        document
        for document in world.documents
        if document["record"]["scope"]["kind"] == "conversation"
    ]
    if not sources:
        return await _random_write(world, rng, reference)
    source = await _pick_document(rng, reference, sources)
    id = _fresh(world)
    conversation_id = rng.pick(world.conversations)
    if rng.chance(0.85):
        record = {
            **source["record"],
            "id": id,
            "scope": {"kind": "conversation", "conversationId": conversation_id},
        }
    else:
        record = _random_address(world, rng, id)
    world.documents.append({"id": id, "record": record})
    historical = 0.4 if source["record"]["history"] == "rewindable" else 0.05
    at = rng.pick(world.seqs) if world.seqs and rng.chance(historical) else "current"
    return {"type": "document.copy", "record": record, "source": {"id": source["id"], "at": at}}


async def _replacement(
    world: _World, rng: _Random, reference: MemoryStorage
) -> list[dict[str, Any]]:
    """A document's replacement in one batch: a new incarnation at its address and its retirement, in
    either order, so the address's current incarnation changes within the batch.
    """

    if not world.documents:
        return []
    target = await _pick_document(rng, reference, world.documents)
    id = _fresh(world)
    record = {**target["record"], "id": id}
    world.documents.append({"id": id, "record": record})
    world.call[id] = 1
    world.call.pop(target["id"], None)
    world.retired.append(target["record"])
    pair: list[dict[str, Any]] = [
        {
            "type": "document.create",
            "record": record,
            "content": {"kind": "base", "version": 1, "value": {"n": 0, "at": 0}},
        },
        {"type": "document.retire", "id": target["id"]},
    ]
    return pair if rng.chance(0.5) else pair[::-1]


async def _pick_document(
    rng: _Random, reference: MemoryStorage, documents: Sequence[dict[str, Any]]
) -> dict[str, Any]:
    """One of ``documents``, mostly a live one (as ``reference`` stores it)."""

    if rng.chance(0.15):
        return rng.pick(documents)
    live = [
        document
        for document in documents
        if (await reference.document(document["id"], "current", context)) is not None
    ]
    return rng.pick(live) if live else rng.pick(documents)


async def _settle(read: Callable[[], Awaitable[Any]]) -> dict[str, Any]:
    """A read's result, or its error's message: both storages must agree on either."""

    try:
        return {"value": await read()}
    except Exception as error:
        return {"error": str(error)}


def _call(fn: Callable[..., Awaitable[Any]], *args: Any) -> Callable[[], Awaitable[Any]]:
    """One storage read as a zero-argument callable, for the gathers below; the context goes last."""

    async def run() -> Any:
        return await fn(*args, context)

    return run


async def _snapshot(storage: Storage, world: _World, seqs: Sequence[Seq]) -> dict[str, Any]:
    """Everything a storage exposes about the world's records, at ``"current"`` and at ``seqs``."""

    limit = 10_000
    document_ids = list(dict.fromkeys(document["id"] for document in world.documents))
    scopes: list[dict[str, Any]] = [
        {"kind": "session"},
        *[{"kind": "conversation", "conversationId": id} for id in world.conversations],
        *[{"kind": "task", "taskId": id} for id in world.tasks],
    ]
    entries = await asyncio.gather(
        *(_settle(_call(storage.entry, id)) for id in dict.fromkeys(world.entries))
    )
    transcripts = await asyncio.gather(
        *(
            _settle(
                _call(
                    storage.scan_entries,
                    {"conversationId": id, "order": "ascending"},
                    limit,
                    None,
                )
            )
            for id in dict.fromkeys(world.conversations)
        )
    )
    requests = await asyncio.gather(
        *(
            _settle(
                _call(storage.submission_by_request, conversation_id, f"r{id}")
            )
            for conversation_id in dict.fromkeys(world.conversations)
            for id in dict.fromkeys(world.submissions)
        )
    )
    documents = await asyncio.gather(
        *(
            _settle(_call(storage.document, id, at))
            for id in document_ids
            for at in ("current", *seqs)
        )
    )
    scope_pages = await asyncio.gather(
        *(
            _settle(
                _call(storage.scan_documents, {"scope": scope, "at": "current"}, limit, None)
            )
            for scope in scopes
        )
    )
    addresses = await asyncio.gather(
        *(
            _settle(
                _call(
                    storage.find_document,
                    {
                        "kind": record["kind"],
                        "scope": record["scope"],
                        **({} if record.get("key") is None else {"key": record["key"]}),
                    },
                    "current",
                )
            )
            for record in (document["record"] for document in world.documents)
        )
    )
    return {
        "conversations": (await storage.scan_conversations({}, limit, None, context))["items"],
        "entries": entries,
        "transcripts": transcripts,
        "tasks": (await storage.scan_tasks({}, limit, None, context))["items"],
        "submissions": (await storage.scan_submissions({}, limit, None, context))["items"],
        "requests": requests,
        "documents": documents,
        "scopes": scope_pages,
        "addresses": addresses,
    }


async def _dump_tables(db: SqliteDatabase) -> dict[str, list[dict[str, Any]]]:
    """Every row of a SQLite storage's tables, in key order: also what reads do not show, such as
    the revisions a current-only document dropped.
    """

    tables = [
        "durable_metadata",
        "record_ids",
        "conversations",
        "entries",
        "tasks",
        "submissions",
        "documents",
    ]
    dump: dict[str, list[dict[str, Any]]] = {}
    for table in [*tables, "document_revisions"]:
        dump[table] = await db.all(f"SELECT * FROM {table} ORDER BY 1, 2")
    return dump


async def _stale_revisions(db: SqliteDatabase) -> list[dict[str, Any]]:
    """The revisions a current-only document should have dropped, which no read shows: one older
    than its latest base, or any once it is retired.
    """

    return await db.all(
        "SELECT revision.document_id, revision.seq FROM document_revisions AS revision "
        "JOIN documents AS document ON document.id = revision.document_id "
        "WHERE (document.scope_kind != 'conversation' "
        "OR json_extract(document.record, '$.history') = 'latest') "
        "AND (document.retired_at IS NOT NULL OR revision.seq < ("
        "SELECT MAX(seq) FROM document_revisions "
        "WHERE document_id = revision.document_id AND kind = 'base'))"
    )


async def _commit_each(storage: Storage, batches: Sequence[Sequence[Any]]) -> None:
    """Commits ``batches`` one call each until one is refused: what one call of all of them must store."""

    for batch in batches:
        if (await storage.commit_batches([batch], lambda index, seq: None, context))["stored"] == 0:
            return


async def _commit_outcome(
    storage: Storage, batches: Sequence[Sequence[Any]]
) -> dict[str, Any]:
    """Commits ``batches`` and returns what the call reported: stored count, refused or not, and
    the receipts.
    """

    receipts: list[tuple[int, Seq]] = []
    result = await storage.commit_batches(
        batches, lambda index, seq: receipts.append((index, seq)), context
    )
    return {"stored": result["stored"], "refused": "refused" in result, "receipts": receipts}


@pytest.mark.parametrize("seed", [1, 2, 3, 4, 5, 6])
async def test_agrees_with_memory_storage_on_random_batch_calls(seed: int) -> None:
    rng = _Random(seed)
    reference = MemoryStorage()
    _OPEN.append(reference)
    grouped_db = await _open_database()
    sqlite = await _open_storage(grouped_db)
    # The same batches, one call each: a group must leave exactly the rows its batches leave alone.
    single_db = await _open_database()
    single = await _open_storage(single_db)
    world = _World(
        next_id=2,
        conversations=[ROOT_CONVERSATION_ID],
        entries=[],
        tasks=[],
        submissions=[],
        documents=[],
        seqs=[],
    )
    root: list[list[Any]] = [[{"type": "conversation", "value": {"id": ROOT_CONVERSATION_ID}}]]
    assert await _commit_outcome(sqlite, root) == await _commit_outcome(reference, root)
    await _commit_each(single, root)
    refusals = 0
    prefixes = 0
    groups = 0
    for round_number in range(120):
        batches: list[list[Any]] = []
        world.call.clear()
        world.retired.clear()
        count = 1 + rng.int(6)
        for _ in range(count):
            writes: list[dict[str, Any]] = []
            size = 1 + rng.int(4)
            for _ in range(size):
                writes.append(await _random_write(world, rng, reference))
            if rng.chance(0.2):
                writes.extend(await _replacement(world, rng, reference))
            batches.append(writes)
        expected = await _commit_outcome(reference, batches)
        actual = await _commit_outcome(sqlite, batches)
        assert actual == expected, f"round {round_number}: {json.dumps(batches)}"
        await _commit_each(single, batches)
        assert await _dump_tables(grouped_db) == await _dump_tables(single_db), (
            f"round {round_number} tables"
        )
        assert await _stale_revisions(grouped_db) == [], f"round {round_number} revisions"
        if expected["refused"]:
            refusals += 1
        if expected["refused"] and expected["stored"] > 0:
            prefixes += 1
        if not expected["refused"] and len(batches) > 1:
            groups += 1
        world.seqs.extend(seq for _, seq in expected["receipts"])
        seqs = [world.seqs[rng.int(len(world.seqs))]] if world.seqs else []
        assert (
            await _snapshot(sqlite, world, seqs) == await _snapshot(reference, world, seqs)
        ), f"round {round_number}"
    assert await _snapshot(sqlite, world, world.seqs) == await _snapshot(reference, world, world.seqs)
    # The generator must exercise every path: refusals, refused prefixes, accepted groups.
    assert refusals > 10
    assert prefixes > 10
    assert groups > 10


# ── The statement count of a call ────────────────────────────────────────────


@dataclass(frozen=True, slots=True)
class _Ran:
    """A statement a transaction ran, with its parameters."""

    sql: str
    params: tuple[SqliteValue, ...]


class _RecordingExecutor:
    """An executor recording each statement at the call, so the order the driver sees is the order
    recorded.
    """

    def __init__(self, executor: SqliteExecutor, ran: list[_Ran]) -> None:
        self._executor = executor
        self._ran = ran

    def exec(self, sql: str) -> Awaitable[None]:
        self._ran.append(_Ran(sql, ()))
        return self._executor.exec(sql)

    def run(self, sql: str, *params: SqliteValue) -> Awaitable[None]:
        self._ran.append(_Ran(sql, params))
        return self._executor.run(sql, *params)

    def run_counted(self, sql: str, *params: SqliteValue) -> Awaitable[int]:
        self._ran.append(_Ran(sql, params))
        return self._executor.run_counted(sql, *params)

    def get(self, sql: str, *params: SqliteValue) -> Awaitable[dict[str, Any] | None]:
        self._ran.append(_Ran(sql, params))
        return self._executor.get(sql, *params)

    def all(self, sql: str, *params: SqliteValue) -> Awaitable[list[dict[str, Any]]]:
        self._ran.append(_Ran(sql, params))
        return self._executor.all(sql, *params)


class _RecordingDatabase:
    """``db`` recording the statements its transactions run."""

    def __init__(self, db: SqliteDatabase) -> None:
        self._db = db
        self._ran: list[_Ran] = []
        self._executor = _RecordingExecutor(db, self._ran)

    def exec(self, sql: str) -> Awaitable[None]:
        return self._executor.exec(sql)

    def run(self, sql: str, *params: SqliteValue) -> Awaitable[None]:
        return self._executor.run(sql, *params)

    def run_counted(self, sql: str, *params: SqliteValue) -> Awaitable[int]:
        return self._executor.run_counted(sql, *params)

    def get(self, sql: str, *params: SqliteValue) -> Awaitable[dict[str, Any] | None]:
        return self._executor.get(sql, *params)

    def all(self, sql: str, *params: SqliteValue) -> Awaitable[list[dict[str, Any]]]:
        return self._executor.all(sql, *params)

    def transaction(self, callback: Callable[[SqliteExecutor], Awaitable[Any]]) -> Awaitable[Any]:
        return self._db.transaction(lambda tx: callback(_RecordingExecutor(tx, self._ran)))

    async def close(self) -> None:
        await self._db.close()


def _record_statements(db: SqliteDatabase) -> tuple[SqliteDatabase, list[_Ran]]:
    recording = _RecordingDatabase(db)
    return recording, recording._ran


async def _group_of(count: int, data: Any = 0) -> tuple[list[_Ran], SqliteDatabase]:
    """One call of ``count`` batches, each a document delta and an entry (as a Session turn writes),
    after a call that creates the documents: the statements of the second call, and the database.
    """

    database = await _open_database()
    recording, ran = _record_statements(database)
    storage = await _open_storage(recording)
    setup: list[Any] = [{"type": "conversation", "value": {"id": ROOT_CONVERSATION_ID}}]
    documents: list[int] = []
    for _ in range(count):
        id = await storage.mint_id()
        documents.append(id)
        setup.append(
            {
                "type": "document.create",
                "record": {
                    "id": id,
                    "kind": "counter",
                    "scope": {"kind": "session"},
                    "key": str(id),
                },
                "content": {"kind": "base", "version": 1, "value": {"n": 0}},
            }
        )
    await storage.commit_batches([setup], lambda index, seq: None, context)
    batches: list[list[Any]] = []
    for id in documents:
        entry_id = await storage.mint_id()
        batches.append(
            [
                {
                    "type": "document.change",
                    "id": id,
                    "content": {"kind": "delta", "version": 1, "ops": [["s", ["n"], 1]]},
                },
                {
                    "type": "entry",
                    "value": {
                        "id": entry_id,
                        "conversationId": ROOT_CONVERSATION_ID,
                        "kind": "note",
                        "data": data,
                    },
                },
            ]
        )
    before = len(ran)
    assert (
        await storage.commit_batches(batches, lambda index, seq: None, context)
    )["stored"] == count
    return ran[before:], database


async def test_runs_the_same_eight_statements_for_one_batch_and_for_a_group_of_150() -> None:
    # Metadata read, three check reads (IDs, documents, latest versions), three inserts, metadata write.
    assert len((await _group_of(1))[0]) == 8
    group = (await _group_of(150))[0]
    assert len(group) == 8
    # One SQL text per table whatever the group's size: prepared statements are reused.
    assert [statement.sql for statement in group] == [
        statement.sql for statement in (await _group_of(3))[0]
    ]


async def test_splits_the_json_array_of_small_rows_only_by_size() -> None:
    # 100 entries of 7,000 characters: under the large-row bound each, 700 K characters together.
    statements, _ = await _group_of(100, "x" * 7_000)
    inserts = [
        statement for statement in statements if statement.sql.startswith("INSERT INTO entries")
    ]
    assert ["json_each" in statement.sql for statement in inserts] == [True, True]
    assert all(len(cast(str, statement.params[0])) <= 512 * 1024 for statement in inserts)
    assert len(statements) == 9


async def test_binds_rows_with_much_text_column_by_column() -> None:
    # Records full of quotes, which a JSON array would escape a second time: 2 of 400,000 quotes,
    # then 19 of 10,000.
    quotes = '"' * 400_000
    statements, database = await _group_of(2, quotes)
    inserts = [
        statement for statement in statements if statement.sql.startswith("INSERT INTO entries")
    ]
    assert [len(statement.params) for statement in inserts] == [10]
    rows = await database.all("SELECT record FROM entries")
    assert [json.loads(row["record"])["data"] == quotes for row in rows] == [True, True]
    # 19 rows of 5 cells: 16 + 2 + 1, the largest power of two within 100 parameters first.
    many = (await _group_of(19, '"' * 10_000))[0]
    bound = [
        statement for statement in many if statement.sql.startswith("INSERT INTO entries")
    ]
    assert [len(statement.params) for statement in bound] == [80, 10, 5]


async def test_reads_and_writes_through_indexes() -> None:
    database = await _open_database()
    recording, ran = _record_statements(database)
    storage = await _open_storage(recording)
    conversation_id = ROOT_CONVERSATION_ID

    def record(id: int) -> dict[str, Any]:
        return {
            "id": id,
            "kind": "plan",
            "scope": {"kind": "conversation", "conversationId": conversation_id},
            "history": "latest",
            "fork": "current",
        }

    first = await storage.mint_id()
    second = await storage.mint_id()
    seeded: list[list[Any]] = [
        [{"type": "conversation", "value": {"id": conversation_id}}],
        [
            {
                "type": "document.create",
                "record": record(first),
                "content": {"kind": "base", "version": 1, "value": {"n": 0}},
            }
        ],
    ]
    await storage.commit_batches(seeded, lambda index, seq: None, context)
    before = len(ran)
    # Every read and write the batch path has: IDs, documents, versions, addresses, the upsert,
    # revision drops.
    entry_id = await storage.mint_id()
    changed: list[list[Any]] = [
        [
            {
                "type": "document.change",
                "id": first,
                "content": {"kind": "delta", "version": 1, "ops": [["s", ["n"], 1]]},
            }
        ],
            [
                {
                    "type": "document.change",
                    "id": first,
                    "content": {"kind": "base", "version": 1, "value": {"n": 2}},
                },
                {
                    "type": "entry",
                    "value": {
                        "id": entry_id,
                        "conversationId": conversation_id,
                        "kind": "note",
                    },
                },
            ],
        [
            {"type": "document.retire", "id": first},
            {
                "type": "document.create",
                "record": record(second),
                "content": {"kind": "base", "version": 1, "value": {}},
            },
        ],
    ]
    await storage.commit_batches(changed, lambda index, seq: None, context)
    batched = [statement for statement in ran[before:] if "json_each" in statement.sql]
    assert len(batched) > 5
    for statement in batched:
        plan = await database.all(f"EXPLAIN QUERY PLAN {statement.sql}", *statement.params)
        scans = [
            row
            for row in plan
            if str(row["detail"]).startswith("SCAN") and "VIRTUAL TABLE" not in str(row["detail"])
        ]
        assert scans == [], statement.sql


# ── The regressions the batch path had ───────────────────────────────────────


@pytest.mark.parametrize("order", ["creation first", "retirement first"])
async def test_refuses_a_third_incarnation_after_a_replacement_in_an_earlier_batch(
    order: str,
) -> None:
    # Review finding: retiring A after creating B in one batch must leave B the address's current
    # incarnation.
    outcomes: list[dict[str, Any]] = []
    for storage in (MemoryStorage(), await _open_storage(await _open_database())):
        _OPEN.append(storage)

        def at(id: int) -> dict[str, Any]:
            return {"id": id, "kind": "slot", "scope": {"kind": "session"}}

        def create(id: int) -> dict[str, Any]:
            return {
                "type": "document.create",
                "record": at(id),
                "content": {"kind": "base", "version": 1, "value": {}},
            }

        seeded: list[list[Any]] = [[create(10)]]
        await storage.commit_batches(seeded, lambda index, seq: None, context)
        replace: list[Any] = [create(11), {"type": "document.retire", "id": 10}]
        batches: list[list[Any]] = [
            replace if order == "creation first" else replace[::-1],
            [create(12)],
        ]
        result = await storage.commit_batches(batches, lambda index, seq: None, context)
        outcomes.append({"stored": result["stored"], "refused": str(result.get("refused"))})
    assert "Document address already has a current incarnation" in outcomes[1]["refused"]
    assert outcomes[1] == outcomes[0]