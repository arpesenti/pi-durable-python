"""One ``SqliteStorage.commit_batches()`` call in a few statements whatever its number of batches.
Translated from v1.5.1 ``sqlite/commit.ts``: the check state of all its batches read up front
(:class:`CommitState`), each batch checked in memory against what the batches before it left, and the
accepted batches written per table (:class:`PendingWrites`, through :mod:`.statements`). Over a remote
SQLite every statement is a round trip while the write lock is held; a group of commits must not cost
one round trip per write.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal, cast

from ...ids import DocumentId, Seq, id_from_number
from ...types import (
    DocumentContent,
    DocumentCreate,
    DocumentRecord,
    StorageWrite,
)
from .database import SqliteExecutor
from .rows import (
    Cell,
    address_columns_key,
    address_key,
    address_parts,
    document_row,
    encode_indexed_string,
    encode_json,
    is_current_only,
    parse_json,
)
from .statements import insert_rows, read_rows, run_for_each

TableName = Literal["conversation", "entry", "task", "submission", "document"]
"""The table a record ID belongs to, as ``record_ids`` stores it."""


@dataclass(slots=True)
class DocumentAction:
    """What one batch does to one document: its creation or copy, its new content, its retirement."""

    create: DocumentCreate | None = None
    copy: dict[str, Any] | None = None
    content: DocumentContent | None = None
    retire: bool = False


def claim_of(write: StorageWrite) -> tuple[int, TableName] | None:
    """The record ID a write claims and its table, if it claims one."""

    item: Mapping[str, Any] = write
    kind = item["type"]
    if kind in ("conversation", "entry", "task", "submission"):
        return (item["value"]["id"], kind)
    if kind in ("document.create", "document.copy"):
        return (item["record"]["id"], "document")
    return None


def prepare_document_actions(
    writes: Sequence[StorageWrite],
) -> dict[DocumentId, DocumentAction]:
    """One batch's writes per document; throws when a document gets two content commands or two
    retirements.
    """

    actions: dict[DocumentId, DocumentAction] = {}
    for write in writes:
        item: Mapping[str, Any] = write
        kind = item["type"]
        if kind not in (
            "document.create",
            "document.copy",
            "document.change",
            "document.retire",
        ):
            continue
        doc_id = (
            item["record"]["id"]
            if kind in ("document.create", "document.copy")
            else item["id"]
        )
        action = actions.get(doc_id)
        if action is None:
            action = DocumentAction()
            actions[doc_id] = action
        if kind in ("document.create", "document.copy"):
            if (
                action.create is not None
                or action.content is not None
                or action.copy is not None
            ):
                raise RuntimeError(f"Document {doc_id} has more than one content command")
            action.create = item["record"]
            if kind == "document.create":
                action.content = item["content"]
            else:
                action.copy = dict(item["source"])
        elif kind == "document.change":
            if action.content is not None or action.copy is not None:
                raise RuntimeError(f"Document {doc_id} has more than one content command")
            action.content = item["content"]
        else:
            if action.retire:
                raise RuntimeError(f"Document {doc_id} is retired more than once")
            action.retire = True
    return actions


class CommitState:
    """What the checks of one call's batches read: the stored state of every ID, document and address
    the batches touch, read in a few statements when the call starts, then advanced in memory by each
    accepted batch.
    """

    def __init__(
        self,
        record_ids: dict[int, str],
        documents: dict[int, DocumentRecord],
        versions: dict[int, int],
        current: dict[str, int | None],
    ) -> None:
        # The table of each claimed ID; absent: unclaimed.
        self._record_ids = record_ids
        # Each touched document's record; absent: no such document.
        self._documents = documents
        # The version of each delta-changed document's latest revision; absent: no revision.
        self._versions = versions
        # The current incarnation of each created address (``address_key``); ``None``: none.
        self._current = current

    @classmethod
    async def read(
        cls,
        executor: SqliteExecutor,
        tables: Mapping[str, str],
        batches: Sequence[Sequence[StorageWrite]],
    ) -> CommitState:
        """Reads the stored state the checks of ``batches`` need: one statement per kind of state
        (split only by size).
        """

        ids: set[int] = set()
        document_ids: set[int] = set()
        delta_ids: set[int] = set()
        addresses: dict[str, Any] = {}
        for writes in batches:
            for write in writes:
                claim = claim_of(write)
                if claim is not None:
                    ids.add(claim[0])
                item: Mapping[str, Any] = write
                kind = item["type"]
                if kind in ("document.create", "document.copy"):
                    create_record = item["record"]
                    document_ids.add(create_record["id"])
                    addresses[address_key(create_record)] = address_parts(create_record)
                elif kind == "document.change":
                    document_ids.add(item["id"])
                    if item["content"]["kind"] == "delta":
                        delta_ids.add(item["id"])
                elif kind == "document.retire":
                    document_ids.add(item["id"])
        record_ids: dict[int, str] = {}
        for row in await read_rows(
            executor,
            f"SELECT id, record_type FROM {tables['recordIds']} "
            "WHERE id IN (SELECT value FROM json_each(?))",
            list(ids),
        ):
            record_ids[row["id"]] = row["record_type"]
        documents: dict[int, DocumentRecord] = {}
        for row in await read_rows(
            executor,
            f"SELECT record FROM {tables['documents']} "
            "WHERE id IN (SELECT value FROM json_each(?))",
            list(document_ids),
        ):
            record: DocumentRecord = parse_json(row["record"])
            documents[record["id"]] = record
        versions: dict[int, int] = {}
        # Driven by the requested IDs: each latest revision is one descending probe of the primary key.
        for row in await read_rows(
            executor,
            "SELECT requested.value AS document_id, ("
            "SELECT version FROM "
            f"{tables['documentRevisions']} WHERE document_id = requested.value "
            "ORDER BY seq DESC LIMIT 1) AS version FROM json_each(?) AS requested",
            list(delta_ids),
        ):
            if row["version"] is not None:
                versions[row["document_id"]] = row["version"]
        return cls(
            record_ids, documents, versions, await _read_current(executor, tables, addresses)
        )

    def check(
        self,
        writes: Sequence[StorageWrite],
        actions: Mapping[DocumentId, DocumentAction],
    ) -> None:
        """Durable's own checks of one batch that need no copy source: throws the refusal."""

        self._check_ids(writes)
        self._check_documents(actions)

    def apply(
        self,
        writes: Sequence[StorageWrite],
        actions: Mapping[DocumentId, DocumentAction],
        seq: Seq,
    ) -> None:
        """Advances the state past an accepted batch stored at ``seq``, its copies resolved to their
        content.
        """

        for write in writes:
            # An accepted batch claims an ID only for its stored table, if it has one (`_check_ids`).
            claim = claim_of(write)
            if claim is not None:
                self._record_ids[claim[0]] = claim[1]
        for doc_id, action in actions.items():
            if action.create is not None:
                record = cast(DocumentRecord, {**action.create, "createdAt": seq})
                if action.retire:
                    record["retiredAt"] = seq
                self._documents[doc_id] = record
                if not action.retire:
                    self._current[address_key(record)] = doc_id
            elif action.retire:
                existing = self._documents[doc_id]
                record = cast(DocumentRecord, {**existing, "retiredAt": seq})
                self._documents[doc_id] = record
                # The batch may have created the address's next incarnation already: only this one leaves.
                key = address_key(record)
                if self._current.get(key) == doc_id:
                    self._current[key] = None
            # A retired document's versions are never read again: every later action on it is refused first.
            if action.content is not None:
                self._versions[doc_id] = action.content["version"]

    def document(self, id: DocumentId) -> DocumentRecord | None:
        """A document's record as the accepted batches left it."""

        return self._documents.get(id)

    def _check_ids(self, writes: Sequence[StorageWrite]) -> None:
        claimed: dict[int, str] = {}
        for write in writes:
            claim = claim_of(write)
            if claim is None:
                continue
            record_id, table = claim
            existing = self._record_ids.get(record_id)
            earlier = claimed.get(record_id)
            if table in ("conversation", "entry", "document"):
                if existing is not None:
                    raise RuntimeError(f"ID {record_id} already belongs to {existing}")
                if earlier is not None:
                    raise RuntimeError(f"ID {record_id} is written more than once")
            else:
                if existing is not None and existing != table:
                    raise RuntimeError(f"ID {record_id} already belongs to {existing}")
                if earlier is not None and earlier != table:
                    raise RuntimeError(f"ID {record_id} is written as two record types")
            claimed[record_id] = table

    def _check_documents(
        self, actions: Mapping[DocumentId, DocumentAction]
    ) -> None:
        live_counts: dict[str, int] = {}
        for doc_id, action in actions.items():
            if action.copy is not None and action.copy["id"] in actions:
                raise RuntimeError(f"Document copy {doc_id} source is changed in the copy batch")
            existing = self._documents.get(doc_id)
            if action.create is None and existing is None:
                raise RuntimeError(f"Unknown document: {doc_id}")
            if action.create is not None and existing is not None:
                raise RuntimeError(f"Document {doc_id} already exists")
            if existing is not None and "retiredAt" in existing:
                raise RuntimeError(f"Document {doc_id} is retired")
            if action.content is not None and action.content["kind"] == "delta":
                previous = self._versions.get(doc_id)
                if previous is None:
                    raise RuntimeError(f"Document {doc_id} delta has no base")
                if previous != action.content["version"]:
                    raise RuntimeError(f"Document {doc_id} version transition requires a base")
            # A plain change keeps its address's live count: only creations and retirements are counted.
            if action.create is None and not action.retire:
                continue
            record = action.create if action.create is not None else existing
            assert record is not None
            key = address_key(record)
            live = live_counts.get(key)
            # Only created addresses were read: an address no batch creates only loses incarnations,
            # never exceeds one.
            if live is None:
                live = 0 if self._current.get(key) is None else 1
            if action.retire and existing is not None:
                live -= 1
            if action.create is not None and not action.retire:
                live += 1
            live_counts[key] = live
        for live in live_counts.values():
            if live > 1:
                raise RuntimeError("Document address already has a current incarnation")


async def _read_current(
    executor: SqliteExecutor,
    tables: Mapping[str, str],
    addresses: Mapping[str, Any],
) -> dict[str, int | None]:
    """The current incarnation of each of ``addresses``, ``None`` for one without."""

    current: dict[str, int | None] = {key: None for key in addresses}
    rows = await read_rows(
        executor,
        "SELECT document.id, document.kind, document.scope_kind, document.owner_id, "
        "document.family, document.key_value "
        "FROM json_each(?) AS address JOIN "
        f"{tables['documents']} AS document "
        "ON document.kind = json_extract(address.value, '$[0]') "
        "AND document.scope_kind = json_extract(address.value, '$[1]') "
        "AND document.owner_id = json_extract(address.value, '$[2]') "
        "AND document.family = json_extract(address.value, '$[3]') "
        "AND document.key_value = json_extract(address.value, '$[4]') "
        "WHERE document.retired_at IS NULL",
        [
            [parts.kind, parts.scope_kind, parts.owner_id, parts.family, parts.key_value]
            for parts in addresses.values()
        ],
    )
    for row in rows:
        current[
            address_columns_key(
                row["kind"],
                row["scope_kind"],
                row["owner_id"],
                row["family"],
                row["key_value"],
            )
        ] = id_from_number(row["id"])
    return current


class PendingWrites:
    """The writes of the accepted batches not yet written, per table, as their net effect: a task or
    submission written twice is written once, as last written; a current-only document's revisions
    before its latest base or retirement are dropped (and its stored ones deleted).
    """

    def __init__(self) -> None:
        self._record_ids: dict[int, str] = {}
        self._conversations: list[list[Cell]] = []
        self._entries: list[list[Cell]] = []
        self._tasks: dict[int, list[Cell]] = {}
        self._submissions: dict[int, list[Cell]] = {}
        # Each created or retired document's record.
        self._documents: dict[int, DocumentRecord] = {}
        # The documents whose stored revisions go.
        self._cleared: set[int] = set()
        # Each document's new revisions, in seq order.
        self._revisions: dict[int, list[list[Cell]]] = {}

    def add(
        self,
        writes: Sequence[StorageWrite],
        actions: Mapping[DocumentId, DocumentAction],
        seq: Seq,
        state: CommitState,
    ) -> None:
        """Adds a batch stored at ``seq``, after ``state`` applied it."""

        for write in writes:
            self._add_write(write, seq)
        for doc_id, action in actions.items():
            record = state.document(doc_id)
            assert record is not None
            self._add_document(doc_id, action, seq, record)

    def _add_write(self, write: StorageWrite, seq: Seq) -> None:
        claim = claim_of(write)
        if claim is not None:
            self._record_ids[claim[0]] = claim[1]
        item: Mapping[str, Any] = write
        kind = item["type"]
        if kind == "conversation":
            value = item["value"]
            owner = value.get("owner")
            self._conversations.append(
                [
                    value["id"],
                    None if owner is None else owner["conversationId"],
                    None if owner is None else owner["taskId"],
                    encode_json(value),
                ]
            )
        elif kind == "entry":
            value = item["value"]
            self._entries.append(
                [
                    value["id"],
                    value["conversationId"],
                    value.get("head"),
                    seq,
                    encode_json(value),
                ]
            )
        elif kind == "task":
            value = item["value"]
            self._tasks[value["id"]] = [
                value["id"],
                value["conversationId"],
                encode_indexed_string(value["kind"]),
                value["state"]["status"],
                1 if value["abortRequested"] else 0,
                1 if value["background"] else 0,
                encode_json(value),
            ]
        elif kind == "submission":
            value = item["value"]
            request_id = value.get("requestId")
            self._submissions[value["id"]] = [
                value["id"],
                value["conversationId"],
                None if request_id is None else encode_indexed_string(request_id),
                value["status"],
                encode_json(value),
            ]

    def _add_document(
        self,
        doc_id: DocumentId,
        action: DocumentAction,
        seq: Seq,
        record: DocumentRecord,
    ) -> None:
        if action.create is not None or action.retire:
            self._documents[doc_id] = record
        content = action.content
        if content is not None:
            if content["kind"] == "base" and is_current_only(record):
                self._clear(doc_id)
            encoded = (
                encode_json(content["value"])
                if content["kind"] == "base"
                else encode_json(content["ops"])
            )
            revisions = self._revisions.get(doc_id)
            if revisions is None:
                revisions = []
                self._revisions[doc_id] = revisions
            revisions.append([doc_id, seq, content["kind"], content["version"], encoded])
        if action.retire and is_current_only(record):
            self._clear(doc_id)

    def _clear(self, doc_id: DocumentId) -> None:
        """Drops a document's revisions: the pending ones, and the stored ones when written."""

        self._cleared.add(doc_id)
        self._revisions.pop(doc_id, None)

    async def flush(self, executor: SqliteExecutor, tables: Mapping[str, str]) -> None:
        """Writes everything pending, a few statements per table (``insert_rows``), and forgets it."""

        await insert_rows(
            executor,
            tables["recordIds"],
            ["id", "record_type"],
            [[record_id, table] for record_id, table in self._record_ids.items()],
            "ON CONFLICT(id) DO NOTHING",
        )
        await insert_rows(
            executor,
            tables["conversations"],
            ["id", "owner_conversation_id", "owner_task_id", "record"],
            self._conversations,
        )
        await insert_rows(
            executor,
            tables["entries"],
            ["id", "conversation_id", "head", "commit_seq", "record"],
            self._entries,
        )
        await insert_rows(
            executor,
            tables["tasks"],
            ["id", "conversation_id", "kind", "status", "abort_requested", "background", "record"],
            list(self._tasks.values()),
            "ON CONFLICT(id) DO UPDATE SET conversation_id = excluded.conversation_id, "
            "kind = excluded.kind, status = excluded.status, "
            "abort_requested = excluded.abort_requested, background = excluded.background, "
            "record = excluded.record",
        )
        await insert_rows(
            executor,
            tables["submissions"],
            ["id", "conversation_id", "request_id", "status", "record"],
            list(self._submissions.values()),
            "ON CONFLICT(id) DO UPDATE SET conversation_id = excluded.conversation_id, "
            "request_id = excluded.request_id, status = excluded.status, record = excluded.record",
        )
        # A created document is inserted, a stored one retired: one upsert writes both.
        await insert_rows(
            executor,
            tables["documents"],
            [
                "id",
                "kind",
                "family",
                "key_value",
                "scope_kind",
                "owner_id",
                "created_at",
                "retired_at",
                "record",
            ],
            [document_row(record) for record in self._documents.values()],
            "ON CONFLICT(id) DO UPDATE SET retired_at = excluded.retired_at, record = excluded.record",
        )
        await run_for_each(
            executor,
            f"DELETE FROM {tables['documentRevisions']} "
            "WHERE document_id IN (SELECT value FROM json_each(?))",
            list(self._cleared),
        )
        await insert_rows(
            executor,
            tables["documentRevisions"],
            ["document_id", "seq", "kind", "version", "content"],
            [row for rows in self._revisions.values() for row in rows],
        )
        self._record_ids.clear()
        self._conversations.clear()
        self._entries.clear()
        self._tasks.clear()
        self._submissions.clear()
        self._documents.clear()
        self._cleared.clear()
        self._revisions.clear()


__all__ = [
    "CommitState",
    "DocumentAction",
    "PendingWrites",
    "TableName",
    "claim_of",
    "prepare_document_actions",
]