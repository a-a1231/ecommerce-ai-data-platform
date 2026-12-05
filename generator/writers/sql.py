"""Shared SQL writer: applies one day's changes to one table as real DML."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, ClassVar

from generator.changes import ChangeSet
from generator.ddl import quote
from generator.schemas import CHANGE_TS, KEYS, SCHEMAS
from generator.sources import TARGETS
from generator.writers.base import Writer

OP_RANK = {"I": 0, "U": 1, "D": 2}


def ordered_rows(changes: ChangeSet) -> list[tuple[str, dict[str, Any]]]:
    """All rows of a ChangeSet as (op, row), in `_change_ts` order (ties: I, U, D)."""
    rows = [(op, r) for op in OP_RANK for r in changes.by_op(op).to_pylist()]
    rows.sort(key=lambda p: (p[1][CHANGE_TS], OP_RANK[p[0]]))
    return rows


def check_columns(changes: ChangeSet) -> None:
    """Refuse a day whose columns differ from schemas.py (e.g. renamed_column)."""
    expected = set(SCHEMAS[changes.table].names) | {CHANGE_TS}
    for op in OP_RANK:
        got = set(changes.by_op(op).column_names)
        if got != expected:
            raise ValueError(
                f"{changes.table} ({op}) columns differ from schemas.py: "
                f"unexpected {sorted(got - expected)}, missing {sorted(expected - got)}"
            )


def plan_runs(rows: list[tuple[str, dict[str, Any]]]) -> list[tuple[str, list[dict[str, Any]]]]:
    """Group consecutive rows into runs: inserts and updates are both 'upsert'."""
    runs: list[tuple[str, list[dict[str, Any]]]] = []
    for op, row in rows:
        kind = "delete" if op == "D" else "upsert"
        if runs and runs[-1][0] == kind:
            runs[-1][1].append(row)
        else:
            runs.append((kind, [row]))
    return runs


def upsert_sql(engine: str, name: str, cols: list[str], keys: tuple[str, ...]) -> str:
    q = lambda c: quote(engine, c)  # noqa: E731
    collist = ", ".join(q(c) for c in cols)
    marks = ", ".join(["%s"] * len(cols))
    base = f"INSERT INTO {q(name)} ({collist}) VALUES ({marks})"
    rest = [c for c in cols if c not in keys]
    if engine == "mysql":
        sets = ", ".join(f"{q(c)} = VALUES({q(c)})" for c in rest) or f"{q(keys[0])} = {q(keys[0])}"
        return f"{base} ON DUPLICATE KEY UPDATE {sets}"
    conflict = ", ".join(q(k) for k in keys)
    if not rest:
        return f"{base} ON CONFLICT ({conflict}) DO NOTHING"
    sets = ", ".join(f"{q(c)} = EXCLUDED.{q(c)}" for c in rest)
    return f"{base} ON CONFLICT ({conflict}) DO UPDATE SET {sets}"


def delete_sql(engine: str, name: str, keys: tuple[str, ...]) -> str:
    where = " AND ".join(f"{quote(engine, k)} = %s" for k in keys)
    return f"DELETE FROM {quote(engine, name)} WHERE {where}"


class SqlWriter(Writer):
    """One transaction per table per day; rows in `_change_ts` order.

    Inserts and updates are upserts, so re-running a day is safe. `_change_ts` only
    orders the rows; it is not stored. `connect(database)` returns a DB-API connection.
    """

    engine: ClassVar[str]

    def __init__(self, connect: Callable[[str], Any] | None = None) -> None:
        self._connect = connect or self.default_connect
        self._conns: dict[str, Any] = {}

    @staticmethod
    def default_connect(database: str) -> Any:  # pragma: no cover - needs a real database
        raise NotImplementedError

    def _conn(self, database: str) -> Any:
        if database not in self._conns:
            self._conns[database] = self._connect(database)
        return self._conns[database]

    def write(self, changes: ChangeSet) -> None:
        target = TARGETS[changes.table]
        keys = KEYS[changes.table]
        cols = list(SCHEMAS[changes.table].names)
        check_columns(changes)
        runs = plan_runs(ordered_rows(changes))
        if not runs:
            return
        up = upsert_sql(self.engine, target.name, cols, keys)
        de = delete_sql(self.engine, target.name, keys)
        conn = self._conn(target.database)
        cur = conn.cursor()
        try:
            for kind, rows in runs:
                if kind == "upsert":
                    cur.executemany(up, [tuple(r[c] for c in cols) for r in rows])
                else:
                    cur.executemany(de, [tuple(r[k] for k in keys) for r in rows])
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            cur.close()

    def close(self) -> None:
        for conn in self._conns.values():
            conn.close()
        self._conns.clear()
