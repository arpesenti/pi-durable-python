"""The multi-row statements of a commit call, few whatever the number of rows. Translated from
v1.5.1 ``sqlite/statements.ts``: rows as one JSON array parameter read through ``json_each(?)`` (one
SQL text per table, no bound-parameter limit), and large rows bound column by column in multi-row
``VALUES`` of a few fixed sizes, so their already JSON-encoded records are not escaped a second time.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from typing import Any

from .database import SqliteExecutor
from .rows import Cell

#: Rows whose string cells hold more characters than this (before escaping) go bound: a second JSON
#: escaping of their records costs more than the statements they need.
_LARGE_ROW_CHARACTERS = 8 * 1024

#: Durable Objects bind at most 100 parameters per statement.
_MAX_PARAMETERS = 100

#: Durable Objects refuse a string over 2 MB, a bound parameter too; 512 Ki characters are at most
#: 1.5 MB of UTF-8.
_MAX_ARRAY_CHARACTERS = 512 * 1024


async def read_rows(
    executor: SqliteExecutor,
    sql: str,
    values: Sequence[Cell | Sequence[Cell]],
) -> list[dict[str, Any]]:
    """The rows ``sql`` reads for ``values``, given as its one JSON array parameter
    (``json_each(?)``): one statement per chunk.
    """

    rows: list[dict[str, Any]] = []
    for array in _json_arrays([json.dumps(value) for value in values]):
        rows.extend(await executor.all(sql, array))
    return rows


async def run_for_each(executor: SqliteExecutor, sql: str, values: Sequence[Cell]) -> None:
    """Runs ``sql`` (a deletion) for ``values``, given as its one JSON array parameter: one statement
    per chunk.
    """

    for array in _json_arrays([json.dumps(value) for value in values]):
        await executor.run(sql, array)


async def insert_rows(
    executor: SqliteExecutor,
    table: str,
    columns: Sequence[str],
    rows: Sequence[Sequence[Cell]],
    conflict: str = "",
) -> None:
    """Inserts ``rows`` (one cell per column, in order) into ``table``, then ``conflict`` (an upsert's
    clause): the rows of little text from one JSON array parameter per chunk, the same SQL text
    whatever their number; the large ones bound column by column.
    """

    small: list[str] = []
    large: list[Sequence[Cell]] = []
    for row in rows:
        text = 0
        for cell in row:
            if isinstance(cell, str):
                text += len(cell)
        if text > _LARGE_ROW_CHARACTERS:
            large.append(row)
        else:
            small.append(json.dumps(list(row)))
    names = ", ".join(columns)
    if small:
        cells = ", ".join(
            f"json_extract(item.value, '$[{index}]')" for index in range(len(columns))
        )
        # ``WHERE true`` keeps SQLite from reading an upsert's ``ON`` as a join constraint of the SELECT.
        sql = (
            f"INSERT INTO {table} ({names}) SELECT {cells} "
            f"FROM json_each(?) AS item WHERE true {conflict}"
        )
        for array in _json_arrays(small):
            await executor.run(sql, array)
    await _insert_bound(executor, f"INSERT INTO {table} ({names}) VALUES", len(columns), large, conflict)


async def _insert_bound(
    executor: SqliteExecutor,
    head: str,
    width: int,
    rows: Sequence[Sequence[Cell]],
    conflict: str,
) -> None:
    """Inserts ``rows`` with ``head`` (``INSERT INTO t (columns) VALUES``), ``width`` cells each, in
    statements of 1, 2, 4, ... rows up to ``_MAX_PARAMETERS`` cells: few statements, and at most a
    handful of SQL texts per table for prepared statements.
    """

    row = "(" + ", ".join("?" for _ in range(width)) + ")"
    size = 1
    while size * 2 * width <= _MAX_PARAMETERS:
        size *= 2
    # ``size`` only shrinks: halved before a chunk to fit the rows left, it is also what the loop then
    # steps over.
    start = 0
    while start < len(rows):
        while size > len(rows) - start:
            size //= 2
        chunk = rows[start : start + size]
        await executor.run(
            f"{head} {', '.join([row] * size)} {conflict}",
            *[cell for row_cells in chunk for cell in row_cells],
        )
        start += size


def _json_arrays(parts: Sequence[str]) -> list[str]:
    """JSON values ``parts``, in order, as JSON arrays of at most ``_MAX_ARRAY_CHARACTERS`` each (a
    longer value alone).
    """

    arrays: list[str] = []
    chunk: list[str] = []
    # The array's text: its brackets, its parts and the commas between them.
    length = 2
    for part in parts:
        if chunk and length + 1 + len(part) > _MAX_ARRAY_CHARACTERS:
            arrays.append("[" + ",".join(chunk) + "]")
            chunk = []
            length = 2
        length += (1 if chunk else 0) + len(part)
        chunk.append(part)
    if chunk:
        arrays.append("[" + ",".join(chunk) + "]")
    return arrays


__all__ = ["insert_rows", "read_rows", "run_for_each"]