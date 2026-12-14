"""Portable SQLite implementation of the storage contract, translated from v1.3.0.

One SQL transaction is one Session commit. Table records stay in their record tables as JSON, while
indexed identities are duplicated into columns so scans, ancestry walks, and document history use
indexes instead of decoding every row.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import Any, NotRequired, TypedDict, TypeVar, cast, overload

from ...context import Context
from ...delta import apply
from ...errors import StorageRequestError
from ...ids import (
    ConversationId,
    DocumentId,
    EntryId,
    Seq,
    SubmissionId,
    TaskId,
    id_from_number,
    seq_from_number,
)
from ...json import JsonObject
from ...types import (
    CommitReceipt,
    CommitResult,
    ConversationQuery,
    ConversationRecord,
    Cursor,
    DocumentAddress,
    DocumentPoint,
    DocumentQuery,
    DocumentRecord,
    EntryLookup,
    EntryQuery,
    EntryRecord,
    EntryWithHead,
    Page,
    ScanOrder,
    StorageWrite,
    StoredDocument,
    SubmissionQuery,
    SubmissionRecord,
    TaskQuery,
    TaskRecord,
)
from ..scan import ScanStart, next_cursor, scan_start
from .commit import (
    CommitState,
    DocumentAction,
    PendingWrites,
    prepare_document_actions,
)
from .database import SqliteDatabase, SqliteExecutor, SqliteValue
from .migrations import apply_sqlite_migrations_for_schema
from .rows import address_parts as _address_parts
from .rows import encode_indexed_string as _encode_indexed_string
from .rows import is_current_only as _is_current_only
from .rows import parse_json as _parse_json
from .rows import scope_columns as _scope_columns
from .schema import SqliteSchema, create_sqlite_schema

T = TypeVar("T")

_MAX_SAFE_INTEGER = 9_007_199_254_740_991


class SqliteStorageOptions(TypedDict):
    """Options for opening SQLite storage.

    ``prefix`` namespaces every durable table and index. Existing data is not migrated when it
    changes. Connection tuning belongs to the host adapter, not the portable core.
    """

    prefix: NotRequired[str]






@dataclass(slots=True)
class _CheckCalls:
    """Whether a database call of one batch's checks failed: then the failure is an unknown outcome."""

    failed: bool = False


class _CheckedExecutor:
    """A transaction handle that records that a database call of a batch's checks failed.

    The checks read through this handle, so a batch Durable's own rules refuse is told apart from a
    driver or I/O failure of a check, which rejects the whole call instead of ending the group.
    """

    __slots__ = ("_executor", "_calls")

    def __init__(self, executor: SqliteExecutor, calls: _CheckCalls) -> None:
        self._executor = executor
        self._calls = calls

    def exec(self, sql: str) -> Awaitable[None]:
        return self._watch(lambda: self._executor.exec(sql))

    def run(self, sql: str, *params: SqliteValue) -> Awaitable[None]:
        return self._watch(lambda: self._executor.run(sql, *params))

    def run_counted(self, sql: str, *params: SqliteValue) -> Awaitable[int]:
        return self._watch(lambda: self._executor.run_counted(sql, *params))

    def get(self, sql: str, *params: SqliteValue) -> Awaitable[dict[str, Any] | None]:
        return self._watch(lambda: self._executor.get(sql, *params))

    def all(self, sql: str, *params: SqliteValue) -> Awaitable[list[dict[str, Any]]]:
        return self._watch(lambda: self._executor.all(sql, *params))

    def _watch(self, start: Callable[[], Awaitable[T]]) -> Awaitable[T]:
        """Start the call at once, so the order the driver sees is the order the checks called."""

        try:
            pending = start()
        except BaseException:
            self._calls.failed = True
            raise
        return self._settled(pending)

    async def _settled(self, call: Awaitable[T]) -> T:
        try:
            return await call
        except BaseException:
            self._calls.failed = True
            raise


@dataclass(slots=True)
class _CheckedBatch:
    """One batch's checked outcome: its document actions, or the refusal Durable's own rules made."""

    actions: dict[DocumentId, DocumentAction] | None
    refused: BaseException | None




def _is_safe_int(value: object) -> bool:
    return (
        isinstance(value, int)
        and not isinstance(value, bool)
        and abs(value) <= _MAX_SAFE_INTEGER
    )








def _cursor_id(cursor: Cursor | None) -> DocumentId | None:
    if cursor is None:
        return None
    after = cursor.get("after")
    if not _is_safe_int(after):
        raise StorageRequestError("Invalid storage cursor")
    return id_from_number(cast(int, after))


def _page(
    values: Sequence[Any],
    limit: int,
    order: ScanOrder = "ascending",
) -> Page[Any, Cursor]:
    items = list(values[:limit])
    if len(values) <= limit:
        return {"items": items}
    return {"items": items, "next": next_cursor(items[-1]["id"], order)}


def _scan_sql(start: ScanStart) -> tuple[str, int, str]:
    if start.order == "ascending":
        return "id > ?", -1 if start.after is None else start.after, "ASC"
    return "id < ?", _MAX_SAFE_INTEGER if start.after is None else start.after, "DESC"








def _is_alive_at(record: DocumentRecord, at: DocumentPoint) -> bool:
    if at == "current":
        return "retiredAt" not in record
    return record["createdAt"] <= at and (
        "retiredAt" not in record or at < record["retiredAt"]
    )




def _write_id(write: StorageWrite) -> int | None:
    item = cast(dict[str, Any], write)
    kind = item["type"]
    if kind in ("conversation", "entry", "task", "submission"):
        return cast(int, item["value"]["id"])
    if kind in ("document.create", "document.copy"):
        return cast(int, item["record"]["id"])
    return None


class SqliteStorage:
    """Portable SQLite implementation of the storage contract."""

    # No ``publishing`` member at all (see ``PublishingStorage``): one SQL transaction is one commit
    # and nothing is batched around it, so the Session publishes directly (ADR 0003).

    def __init__(
        self,
        database: SqliteDatabase,
        schema: SqliteSchema,
        next_id: int,
    ) -> None:
        self._db = database
        self._schema = schema
        self._next_id = next_id
        self._closed = False
        self._closing: asyncio.Future[None] | None = None
        self._admitted_reads = 0
        self._reads_drained: asyncio.Future[None] | None = None

    @staticmethod
    async def open(
        database: SqliteDatabase,
        options: SqliteStorageOptions | None = None,
    ) -> SqliteStorage:
        """Initialize storage over an owned SQLite database facade."""

        prefix = None if options is None else options.get("prefix")
        try:
            schema = create_sqlite_schema(prefix)
            await apply_sqlite_migrations_for_schema(database, schema)
            metadata = await database.get(
                f"SELECT next_id, next_seq FROM {schema.tables['durableMetadata']} "
                "WHERE singleton = 1"
            )
            if metadata is None:
                raise RuntimeError("Durable SQLite metadata is missing")
            return SqliteStorage(database, schema, int(metadata["next_id"]))
        except BaseException:
            try:
                await database.close()
            except Exception:
                pass
            raise

    # ── Commits ─────────────────────────────────────────────────────────────

    async def commit_batches(
        self,
        batches: Sequence[Sequence[StorageWrite]],
        receive: CommitReceipt,
        context: Context,
    ) -> CommitResult:
        """Commit ``batches`` in one SQL transaction, each with its own sequence.

        Each batch is checked before it writes anything, against the state the earlier ones left, and
        the first one refused ends the batch: the transaction commits the ones before it. No
        savepoints, which Durable Objects do not allow: the checks run before the writes instead. The
        checks read the stored state of all batches up front and run in memory, and the accepted
        batches are written per table in multi-row statements, so a call costs a few statements
        whatever its number of batches. A batch with a copy reads the copy's source from the
        database: the batches before it are written first, so a call of many fork batches costs a few
        statements per fork. A database call that fails is not a refusal -- it rejects the call and
        the transaction rolls the stored prefix back with it.
        """

        self._assert_open()
        seqs: list[Seq] = []
        refused: list[BaseException] = []
        candidate_next_id = self._next_id

        async def run_transaction(transaction: SqliteExecutor) -> None:
            nonlocal candidate_next_id
            metadata = await self._read_metadata(transaction)
            next_seq = int(metadata["next_seq"])
            # A failure of the database rejects the call and rolls back the batches before it with it.
            state = await CommitState.read(transaction, self._schema.tables, batches)
            pending = PendingWrites()
            for writes in batches:
                checked = await self._checked_batch(transaction, state, pending, writes)
                if checked.refused is not None:
                    refused.append(checked.refused)
                    break
                actions = checked.actions
                assert actions is not None
                seq = seq_from_number(next_seq)
                next_seq += 1
                state.apply(writes, actions, seq)
                pending.add(writes, actions, seq, state)
                seqs.append(seq)
                candidate_next_id = max(candidate_next_id, self._candidate_next_id(writes))
            await pending.flush(transaction, self._schema.tables)
            if seqs:
                await self._write_metadata(
                    transaction, max(int(metadata["next_id"]), candidate_next_id), next_seq
                )

        await self._db.transaction(run_transaction)
        self._next_id = max(self._next_id, candidate_next_id)
        # ``COMMIT`` returned: the stored batches are durable.
        for index, seq in enumerate(seqs):
            receive(index, seq)
        if refused:
            return {"stored": len(seqs), "refused": refused[0]}
        return {"stored": len(seqs)}

    async def _checked_batch(
        self,
        transaction: SqliteExecutor,
        state: CommitState,
        pending: PendingWrites,
        writes: Sequence[StorageWrite],
    ) -> _CheckedBatch:
        """Durable's own checks of one batch, against what the batches before it left: its document
        actions, or its refusal. Only these checks refuse; a failure of a database call rejects. A
        copy reads its source from the database, so the batches before it are written first.
        """

        try:
            actions = prepare_document_actions(writes)
            state.check(writes, actions)
        except Exception as error:
            return _CheckedBatch(actions=None, refused=error)
        if not any(action.copy is not None for action in actions.values()):
            return _CheckedBatch(actions=actions, refused=None)
        await pending.flush(transaction, self._schema.tables)
        calls = _CheckCalls()
        try:
            await self._resolve_copies(_CheckedExecutor(transaction, calls), actions)
        except Exception as error:
            if calls.failed:
                raise
            return _CheckedBatch(actions=None, refused=error)
        return _CheckedBatch(actions=actions, refused=None)

    async def _resolve_copies(
        self,
        executor: SqliteExecutor,
        actions: dict[DocumentId, DocumentAction],
    ) -> None:
        """Resolve each copy to a base of its source's state before this batch, which may not change
        the source.
        """

        for doc_id, action in actions.items():
            if action.copy is None:
                continue
            try:
                stored = await self._materialize_document(
                    executor,
                    action.copy["id"],
                    action.copy["at"],
                )
                if stored is None:
                    raise RuntimeError(
                        f"Fork source document {action.copy['id']} cannot be read"
                    )
                create = action.create
                assert create is not None
                source_record = stored["record"]
                if (
                    source_record["scope"]["kind"] != "conversation"
                    or create["scope"]["kind"] != "conversation"
                    or source_record["kind"] != create["kind"]
                    or source_record.get("key") != create.get("key")
                    or source_record.get("history") != create.get("history")
                    or source_record.get("fork") != create.get("fork")
                ):
                    raise RuntimeError(
                        f"Fork source document {action.copy['id']} "
                        "does not match the copied record"
                    )
                action.content = {
                    "kind": "base",
                    "version": stored["version"],
                    "value": stored["value"],
                }
            except Exception as error:
                raise RuntimeError(f"Document copy {doc_id} was rejected") from error

    async def _read_metadata(self, executor: SqliteExecutor) -> dict[str, Any]:
        metadata = await executor.get(
            f"SELECT next_id, next_seq FROM {self._schema.tables['durableMetadata']} "
            "WHERE singleton = 1"
        )
        if metadata is None:
            raise RuntimeError("Durable SQLite metadata is missing")
        return metadata

    async def _write_metadata(
        self, executor: SqliteExecutor, next_id: int, next_seq: int
    ) -> None:
        """Record the allocation the call is storing; the row count is the only witness it happened.

        A commit whose ``next_seq`` write changed no row would store records under a sequence the
        database hands out again, so the counted run's answer is checked rather than ignored.
        """

        changed = await executor.run_counted(
            f"UPDATE {self._schema.tables['durableMetadata']} SET next_id = ?, next_seq = ? "
            "WHERE singleton = 1",
            str(next_id),
            next_seq,
        )
        if changed != 1:
            raise RuntimeError("Durable SQLite metadata row did not change")

    async def mint_id(self) -> int:
        self._assert_open()
        if not _is_safe_int(self._next_id):
            raise RuntimeError("ID space is exhausted")
        value = self._next_id
        self._next_id += 1
        return value

    # ── Table reads ─────────────────────────────────────────────────────────

    async def conversation(self, id: ConversationId, context: Context) -> ConversationRecord | None:
        self._assert_open()
        row = await self._db.get(
            f"SELECT record FROM {self._schema.tables['conversations']} WHERE id = ?", id
        )
        return None if row is None else cast(ConversationRecord, _parse_json(row["record"]))

    async def scan_conversations(
        self,
        query: ConversationQuery,
        limit: int,
        cursor: Cursor | None,
        context: Context,
    ) -> Page[ConversationRecord, Cursor]:
        self._assert_open()
        start = scan_start(query.get("order"), cursor, "ascending")
        clause, param, direction = _scan_sql(start)
        clauses = [clause]
        params: list[SqliteValue] = [param]
        if "ownerConversationId" in query:
            clauses.append("owner_conversation_id = ?")
            params.append(query["ownerConversationId"])
        if "ownerTaskId" in query:
            clauses.append("owner_task_id = ?")
            params.append(query["ownerTaskId"])
        params.append(limit + 1)
        rows = await self._db.all(
            f"SELECT record FROM {self._schema.tables['conversations']} "
            f"WHERE {' AND '.join(clauses)} ORDER BY id {direction} LIMIT ?",
            *params,
        )
        return _page(
            [_parse_json(row["record"]) for row in rows], limit, start.order
        )

    @overload
    async def entry(self, id: EntryId, context: Context, /) -> EntryLookup | None: ...

    @overload
    async def entry(
        self,
        conversation_id: ConversationId,
        id: EntryId,
        context: Context,
        /,
    ) -> EntryLookup | None: ...

    async def entry(
        self,
        id_or_conversation_id: EntryId | ConversationId,
        id_or_context: EntryId | Context | None = None,
        context: Context | None = None,
    ) -> EntryLookup | None:
        return await self._admit_read(
            lambda: self._read_entry(id_or_conversation_id, id_or_context, context)
        )

    async def _read_entry(
        self,
        id_or_conversation_id: EntryId | ConversationId,
        id_or_context: EntryId | Context | None,
        context: Context | None,
    ) -> EntryLookup | None:
        # Public call shapes are ``entry(id, context)`` and ``entry(conversation_id, id, context)``.
        id: EntryId
        conversation_id: ConversationId | None
        if context is None:
            id = id_from_number(id_or_conversation_id)
            conversation_id = None
        else:
            if not _is_safe_int(id_or_context):
                raise StorageRequestError("Storage.entry() requires an entry ID")
            id = id_from_number(cast(int, id_or_context))
            conversation_id = id_from_number(id_or_conversation_id)
        conversation: ConversationRecord | None = None
        if conversation_id is not None:
            conversation = await self._read_conversation(conversation_id)
            if conversation is None:
                raise StorageRequestError(f"Unknown conversation: {conversation_id}")
        row = await self._db.get(
            f"SELECT record, commit_seq FROM {self._schema.tables['entries']} WHERE id = ?", id
        )
        if row is None:
            return None
        entry = cast(EntryRecord, _parse_json(row["record"]))
        if conversation is not None:
            upper_entry_id = _MAX_SAFE_INTEGER
            while conversation["id"] != entry["conversationId"]:
                parent = conversation.get("parent")
                if parent is None:
                    return None
                upper_entry_id = min(upper_entry_id, parent["at"])
                parent_conversation = await self._read_conversation(parent["conversationId"])
                if parent_conversation is None:
                    return None
                conversation = parent_conversation
            if entry["id"] > upper_entry_id:
                return None
        return {"entry": entry, "commitSeq": seq_from_number(row["commit_seq"])}

    async def find_latest_head_marker(
        self,
        conversation_id: ConversationId,
        at_or_before_entry_id: EntryId | None,
        context: Context,
    ) -> EntryWithHead | None:
        return await self._admit_read(
            lambda: self._read_latest_head_marker(conversation_id, at_or_before_entry_id)
        )

    async def _read_latest_head_marker(
        self,
        conversation_id: ConversationId,
        at_or_before_entry_id: EntryId | None,
    ) -> EntryWithHead | None:
        conversation = await self._read_conversation(conversation_id)
        if conversation is None:
            raise StorageRequestError(f"Unknown conversation: {conversation_id}")
        entries = self._schema.tables["entries"]
        upper = at_or_before_entry_id
        while True:
            if upper is None:
                row = await self._db.get(
                    f"SELECT record FROM {entries} WHERE conversation_id = ? "
                    "AND head IS NOT NULL ORDER BY id DESC LIMIT 1",
                    conversation["id"],
                )
            else:
                row = await self._db.get(
                    f"SELECT record FROM {entries} WHERE conversation_id = ? "
                    "AND head IS NOT NULL AND id <= ? ORDER BY id DESC LIMIT 1",
                    conversation["id"],
                    upper,
                )
            if row is not None:
                return cast(EntryWithHead, _parse_json(row["record"]))
            parent = conversation.get("parent")
            if parent is None:
                return None
            upper = parent["at"] if upper is None else min(upper, parent["at"])
            parent_conversation = await self._read_conversation(parent["conversationId"])
            if parent_conversation is None:
                return None
            conversation = parent_conversation

    async def scan_entries(
        self,
        query: EntryQuery,
        limit: int,
        cursor: Cursor | None,
        context: Context,
    ) -> Page[EntryRecord, Cursor]:
        return await self._admit_read(lambda: self._read_entries(query, limit, cursor))

    async def _read_entries(
        self,
        query: EntryQuery,
        limit: int,
        cursor: Cursor | None,
    ) -> Page[EntryRecord, Cursor]:
        start = scan_start(query.get("order"), cursor, "descending")
        if start.order == "ascending":
            return await self._read_entries_ascending(query, limit, start.after)
        conversation = await self._read_conversation(query["conversationId"])
        if conversation is None:
            raise StorageRequestError(f"Unknown conversation: {query['conversationId']}")
        upper: int | None = query.get("maxEntryId")
        if start.after is not None:
            upper = min(
                _MAX_SAFE_INTEGER if upper is None else upper, start.after - 1
            )
        values: list[EntryRecord] = []
        entries_table = self._schema.tables["entries"]
        while True:
            clauses = ["conversation_id = ?"]
            params: list[SqliteValue] = [conversation["id"]]
            if "minEntryId" in query:
                clauses.append("id >= ?")
                params.append(query["minEntryId"])
            if upper is not None:
                clauses.append("id <= ?")
                params.append(upper)
            params.append(limit + 1 - len(values))
            rows = await self._db.all(
                f"SELECT record FROM {entries_table} WHERE {' AND '.join(clauses)} "
                "ORDER BY id DESC LIMIT ?",
                *params,
            )
            values.extend(cast(EntryRecord, _parse_json(row["record"])) for row in rows)
            parent = conversation.get("parent")
            if len(values) > limit or parent is None:
                break
            upper = parent["at"] if upper is None else min(upper, parent["at"])
            if "minEntryId" in query and upper < query["minEntryId"]:
                break
            parent_conversation = await self._read_conversation(parent["conversationId"])
            if parent_conversation is None:
                break
            conversation = parent_conversation
        return _page(values, limit, "descending")

    async def _read_entries_ascending(
        self,
        query: EntryQuery,
        limit: int,
        after: int | None,
    ) -> Page[EntryRecord, Cursor]:
        """Oldest first: the fork chain's segments from the root conversation forward."""

        segments: list[tuple[ConversationId, int | None]] = []
        conversation = await self._read_conversation(query["conversationId"])
        if conversation is None:
            raise StorageRequestError(f"Unknown conversation: {query['conversationId']}")
        upper: int | None = query.get("maxEntryId")
        while True:
            segments.append((id_from_number(conversation["id"]), upper))
            parent = conversation.get("parent")
            if parent is None:
                break
            upper = parent["at"] if upper is None else min(upper, parent["at"])
            if "minEntryId" in query and upper < query["minEntryId"]:
                break
            parent_conversation = await self._read_conversation(parent["conversationId"])
            if parent_conversation is None:
                break
            conversation = parent_conversation
        lower: int | None = query.get("minEntryId")
        if after is not None:
            lower = max(after + 1 if lower is None else lower, after + 1)
        values: list[EntryRecord] = []
        entries_table = self._schema.tables["entries"]
        for conversation_id, segment_upper in reversed(segments):
            clauses = ["conversation_id = ?"]
            params: list[SqliteValue] = [conversation_id]
            if lower is not None:
                clauses.append("id >= ?")
                params.append(lower)
            if segment_upper is not None:
                clauses.append("id <= ?")
                params.append(segment_upper)
            params.append(limit + 1 - len(values))
            rows = await self._db.all(
                f"SELECT record FROM {entries_table} WHERE {' AND '.join(clauses)} "
                "ORDER BY id ASC LIMIT ?",
                *params,
            )
            values.extend(cast(EntryRecord, _parse_json(row["record"])) for row in rows)
            if len(values) > limit:
                break
        return _page(values, limit, "ascending")

    async def task(self, id: TaskId, context: Context) -> TaskRecord | None:
        self._assert_open()
        row = await self._db.get(
            f"SELECT record FROM {self._schema.tables['tasks']} WHERE id = ?", id
        )
        return None if row is None else cast(TaskRecord, _parse_json(row["record"]))

    async def scan_tasks(
        self,
        query: TaskQuery,
        limit: int,
        cursor: Cursor | None,
        context: Context,
    ) -> Page[TaskRecord, Cursor]:
        self._assert_open()
        start = scan_start(query.get("order"), cursor, "ascending")
        clause, param, direction = _scan_sql(start)
        clauses = [clause]
        params: list[SqliteValue] = [param]
        if "conversationId" in query:
            clauses.append("conversation_id = ?")
            params.append(query["conversationId"])
        if "kind" in query:
            clauses.append("kind = ?")
            params.append(_encode_indexed_string(query["kind"]))
        if "status" in query:
            clauses.append("status = ?")
            params.append(query["status"])
        if "abortRequested" in query:
            clauses.append("abort_requested = ?")
            params.append(1 if query["abortRequested"] else 0)
        if "background" in query:
            clauses.append("background = ?")
            params.append(1 if query["background"] else 0)
        params.append(limit + 1)
        rows = await self._db.all(
            f"SELECT record FROM {self._schema.tables['tasks']} "
            f"WHERE {' AND '.join(clauses)} ORDER BY id {direction} LIMIT ?",
            *params,
        )
        return _page([_parse_json(row["record"]) for row in rows], limit, start.order)

    async def submission(self, id: SubmissionId, context: Context) -> SubmissionRecord | None:
        self._assert_open()
        row = await self._db.get(
            f"SELECT record FROM {self._schema.tables['submissions']} WHERE id = ?", id
        )
        return None if row is None else cast(SubmissionRecord, _parse_json(row["record"]))

    async def scan_submissions(
        self,
        query: SubmissionQuery,
        limit: int,
        cursor: Cursor | None,
        context: Context,
    ) -> Page[SubmissionRecord, Cursor]:
        self._assert_open()
        start = scan_start(query.get("order"), cursor, "ascending")
        clause, param, direction = _scan_sql(start)
        clauses = [clause]
        params: list[SqliteValue] = [param]
        if "conversationId" in query:
            clauses.append("conversation_id = ?")
            params.append(query["conversationId"])
        if "status" in query:
            clauses.append("status = ?")
            params.append(query["status"])
        params.append(limit + 1)
        rows = await self._db.all(
            f"SELECT record FROM {self._schema.tables['submissions']} "
            f"WHERE {' AND '.join(clauses)} ORDER BY id {direction} LIMIT ?",
            *params,
        )
        return _page([_parse_json(row["record"]) for row in rows], limit, start.order)

    async def submission_by_request(
        self,
        conversation_id: ConversationId,
        request_id: str,
        context: Context,
    ) -> SubmissionRecord | None:
        self._assert_open()
        row = await self._db.get(
            f"SELECT record FROM {self._schema.tables['submissions']} "
            "WHERE conversation_id = ? AND request_id = ?",
            conversation_id,
            _encode_indexed_string(request_id),
        )
        return None if row is None else cast(SubmissionRecord, _parse_json(row["record"]))

    # ── Document reads ──────────────────────────────────────────────────────

    async def find_document(
        self,
        address: DocumentAddress,
        at: DocumentPoint,
        context: Context,
    ) -> DocumentRecord | None:
        self._assert_open()
        parts = _address_parts(address)
        documents = self._schema.tables["documents"]
        if at == "current":
            sql = (
                f"SELECT record FROM {documents} WHERE kind = ? AND scope_kind = ? "
                "AND owner_id = ? AND family = ? AND key_value = ? AND retired_at IS NULL "
                "ORDER BY created_at DESC LIMIT 1"
            )
            params: list[SqliteValue] = [
                parts.kind,
                parts.scope_kind,
                parts.owner_id,
                parts.family,
                parts.key_value,
            ]
        else:
            sql = (
                f"SELECT record FROM {documents} WHERE kind = ? AND scope_kind = ? "
                "AND owner_id = ? AND family = ? AND key_value = ? AND created_at <= ? "
                "AND (retired_at IS NULL OR retired_at > ?) ORDER BY created_at DESC LIMIT 1"
            )
            params = [
                parts.kind,
                parts.scope_kind,
                parts.owner_id,
                parts.family,
                parts.key_value,
                at,
                at,
            ]
        row = await self._db.get(sql, *params)
        return None if row is None else cast(DocumentRecord, _parse_json(row["record"]))

    async def document(
        self,
        id: DocumentId,
        at: DocumentPoint,
        context: Context,
    ) -> StoredDocument | None:
        self._assert_open()
        # The record and revision queries must observe one committed state; a commit between them
        # can replace the base.
        return await self._db.transaction(
            lambda transaction: self._materialize_document(transaction, id, at)
        )

    async def scan_documents(
        self,
        query: DocumentQuery,
        limit: int,
        cursor: Cursor | None,
        context: Context,
    ) -> Page[DocumentRecord, Cursor]:
        self._assert_open()
        scope = _scope_columns(query["scope"])
        after = _cursor_id(cursor)
        clauses = ["scope_kind = ?", "owner_id = ?", "id > ?"]
        params: list[SqliteValue] = [
            scope.scope_kind,
            scope.owner_id,
            -1 if after is None else cast(int, after),
        ]
        if "kind" in query:
            clauses.append("kind = ?")
            params.append(_encode_indexed_string(query["kind"]))
        if query["at"] == "current":
            clauses.append("retired_at IS NULL")
        else:
            clauses.append("created_at <= ?")
            clauses.append("(retired_at IS NULL OR retired_at > ?)")
            params.append(cast(int, query["at"]))
            params.append(cast(int, query["at"]))
        params.append(limit + 1)
        rows = await self._db.all(
            f"SELECT record FROM {self._schema.tables['documents']} "
            f"WHERE {' AND '.join(clauses)} ORDER BY id LIMIT ?",
            *params,
        )
        return _page([_parse_json(row["record"]) for row in rows], limit)

    def close(self, context: Context) -> asyncio.Future[None]:
        if self._closing is None:
            self._closed = True
            self._closing = asyncio.ensure_future(self._close_database())
        return self._closing

    # ── Reads and close helpers ─────────────────────────────────────────────

    async def _close_database(self) -> None:
        if self._admitted_reads > 0:
            self._reads_drained = asyncio.get_running_loop().create_future()
            await self._reads_drained
        await self._db.close()

    async def _admit_read(self, read: Callable[[], Awaitable[T]]) -> T:
        """Run a grouped read; close waits for admitted reads so none reaches a closed database."""

        self._assert_open()
        self._admitted_reads += 1
        try:
            return await read()
        finally:
            self._admitted_reads -= 1
            if (
                self._admitted_reads == 0
                and self._reads_drained is not None
                and not self._reads_drained.done()
            ):
                self._reads_drained.set_result(None)

    async def _read_conversation(self, id: ConversationId) -> ConversationRecord | None:
        row = await self._db.get(
            f"SELECT record FROM {self._schema.tables['conversations']} WHERE id = ?", id
        )
        return None if row is None else cast(ConversationRecord, _parse_json(row["record"]))

    async def _materialize_document(
        self,
        executor: SqliteExecutor,
        id: DocumentId,
        at: DocumentPoint,
    ) -> StoredDocument | None:
        documents = self._schema.tables["documents"]
        revisions = self._schema.tables["documentRevisions"]
        row = await executor.get(f"SELECT record FROM {documents} WHERE id = ?", id)
        if row is None:
            return None
        record = cast(DocumentRecord, _parse_json(row["record"]))
        if at != "current" and _is_current_only(record):
            raise StorageRequestError(f"Document {id} does not retain historical content")
        if not _is_alive_at(record, at):
            return None
        upper = _MAX_SAFE_INTEGER if at == "current" else at
        base = await executor.get(
            f"SELECT seq, kind, version, content FROM {revisions} WHERE document_id = ? "
            "AND kind = 'base' AND seq <= ? ORDER BY seq DESC LIMIT 1",
            id,
            upper,
        )
        if base is None:
            raise RuntimeError(f"Document {id} is missing a required base")
        value: JsonObject = _parse_json(base["content"])
        tail = await executor.all(
            f"SELECT seq, kind, version, content FROM {revisions} WHERE document_id = ? "
            "AND seq > ? AND seq <= ? ORDER BY seq",
            id,
            base["seq"],
            upper,
        )
        for revision in tail:
            if revision["kind"] != "delta" or revision["version"] != base["version"]:
                raise RuntimeError(
                    f"Document {id} crosses a stored version boundary without a base"
                )
            value = cast(JsonObject, apply(value, _parse_json(revision["content"])))
        return {
            "record": record,
            "version": base["version"],
            "value": value,
            "deltasSinceBase": len(tail),
        }

    # ── Commit validation and application ───────────────────────────────────




    def _candidate_next_id(self, writes: Sequence[StorageWrite]) -> int:
        next_id = self._next_id
        for write in writes:
            id = _write_id(write)
            if id is not None:
                next_id = max(next_id, id + 1)
        return next_id








    def _assert_open(self) -> None:
        if self._closed:
            raise RuntimeError("SqliteStorage is closed")


__all__ = ["SqliteStorage", "SqliteStorageOptions"]
