"""How Durable's records map to SQLite: JSON text, indexed strings, and a document's scope and
address columns. Translated from v1.5.1 ``sqlite/rows.ts``; the batch path (:mod:`.commit`) and the
storage itself share these, so a record's stored columns and its address key stay one rule.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, TypeAlias

from ...types import DocumentAddress, DocumentCreate, DocumentRecord

Cell: TypeAlias = str | int | None
"""A value of a stored cell, as Durable's rows hold them."""


@dataclass(frozen=True, slots=True)
class ScopeColumns:
    """A document scope as its ``scope_kind`` and ``owner_id`` columns."""

    scope_kind: str
    owner_id: int


@dataclass(frozen=True, slots=True)
class AddressParts:
    """A document address's columns, as ``documents`` stores and indexes them."""

    kind: str
    scope_kind: str
    owner_id: int
    family: int
    key_value: str


def parse_json(value: str) -> Any:
    """Parse a stored JSON column."""

    return json.loads(value)


def encode_json(value: object) -> str:
    """Encode a value as a stored JSON column."""

    return json.dumps(value, ensure_ascii=True, separators=(",", ":"), allow_nan=False)


def encode_indexed_string(value: str) -> str:
    """Encode an indexed string column. Some SQLite bindings replace lone UTF-16 surrogates; JSON
    keeps it lossless.
    """

    return json.dumps(value)


def scope_columns(scope: Any) -> ScopeColumns:
    """A document scope's columns."""

    kind = scope["kind"]
    if kind == "session":
        return ScopeColumns("session", 0)
    if kind == "conversation":
        return ScopeColumns("conversation", scope["conversationId"])
    return ScopeColumns("task", scope["taskId"])


def address_parts(
    address: DocumentAddress | DocumentCreate | DocumentRecord,
) -> AddressParts:
    """A document address's columns."""

    scope = scope_columns(address["scope"])
    key = address.get("key")
    return AddressParts(
        kind=encode_indexed_string(address["kind"]),
        scope_kind=scope.scope_kind,
        owner_id=scope.owner_id,
        family=0 if key is None else 1,
        key_value=encode_indexed_string("" if key is None else key),
    )


def address_columns_key(
    kind: str, scope_kind: str, owner_id: int, family: int, key_value: str
) -> str:
    """One string per document address, from its stored columns."""

    return json.dumps(
        [kind, scope_kind, owner_id, family, key_value], separators=(",", ":")
    )


def address_key(address: DocumentAddress | DocumentCreate | DocumentRecord) -> str:
    """One string per document address."""

    parts = address_parts(address)
    return address_columns_key(
        parts.kind, parts.scope_kind, parts.owner_id, parts.family, parts.key_value
    )


def is_current_only(record: Any) -> bool:
    """Whether a document keeps only its current incarnation."""

    return record["scope"]["kind"] != "conversation" or record.get("history") == "latest"


def document_row(record: DocumentRecord) -> list[Cell]:
    """A document record's ``documents`` row: id, kind, family, key, scope, owner, created and
    retired seqs, record.
    """

    parts = address_parts(record)
    return [
        record["id"],
        parts.kind,
        parts.family,
        parts.key_value,
        parts.scope_kind,
        parts.owner_id,
        record["createdAt"],
        record.get("retiredAt"),
        encode_json(record),
    ]


__all__ = [
    "AddressParts",
    "Cell",
    "ScopeColumns",
    "address_columns_key",
    "address_key",
    "address_parts",
    "document_row",
    "encode_indexed_string",
    "encode_json",
    "is_current_only",
    "parse_json",
    "scope_columns",
]