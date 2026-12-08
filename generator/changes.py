"""Change sets: what one table did on one day."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

import pyarrow as pa

from generator.schemas import CHANGE_TS, SCHEMAS, TABLES, full_schema

OPS = ("I", "U", "D")


@dataclass
class ChangeSet:
    """Inserts, updates and deletes of one table for one day.

    Each op table has the table's columns plus `_change_ts` (full row image; for a
    delete, the last known row). Writers apply them in `_change_ts` order.
    """

    table: str
    day: date
    inserts: pa.Table
    updates: pa.Table
    deletes: pa.Table

    def by_op(self, op: str) -> pa.Table:
        return {"I": self.inserts, "U": self.updates, "D": self.deletes}[op]

    def counts(self) -> tuple[int, int, int]:
        return self.inserts.num_rows, self.updates.num_rows, self.deletes.num_rows

    def rename_column(self, old: str, new: str) -> None:
        for attr in ("inserts", "updates", "deletes"):
            t: pa.Table = getattr(self, attr)
            setattr(self, attr, t.rename_columns([new if c == old else c for c in t.column_names]))


class DayBuffer:
    """Collects one day's changes for every table, then freezes them into ChangeSets."""

    def __init__(self) -> None:
        self._rows: dict[str, dict[str, list[dict[str, Any]]]] = {
            t: {op: [] for op in OPS} for t in TABLES
        }
        self._tables: dict[str, dict[str, list[pa.Table]]] = {
            t: {op: [] for op in OPS} for t in TABLES
        }

    def add(self, table: str, op: str, row: dict[str, Any], ts: datetime) -> None:
        r = dict(row)  # snapshot: later mutation of simulation state must not leak in
        r[CHANGE_TS] = ts
        self._rows[table][op].append(r)

    def add_table(self, table: str, op: str, t: pa.Table) -> None:
        self._tables[table][op].append(t)

    def rows(self, table: str, op: str) -> list[dict[str, Any]]:
        """Live list of row dicts; bad-data switches edit these before finish()."""
        return self._rows[table][op]

    def finish(self, day: date) -> list[ChangeSet]:
        out: list[ChangeSet] = []
        for table in TABLES:
            schema = full_schema(table)
            by_op = {}
            for op in OPS:
                parts = [t.cast(schema) for t in self._tables[table][op]]
                rows = self._rows[table][op]
                if rows or not parts:
                    parts.append(pa.Table.from_pylist(rows, schema=schema))
                by_op[op] = parts[0] if len(parts) == 1 else pa.concat_tables(parts)
            out.append(ChangeSet(table, day, by_op["I"], by_op["U"], by_op["D"]))
        return out


assert set(SCHEMAS) == set(TABLES)
