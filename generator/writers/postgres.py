"""Aurora PostgreSQL writer: task 1.8. Tables: orders, order_items, payments, products."""

from __future__ import annotations

from generator.changes import ChangeSet
from generator.writers.base import Writer


class PostgresWriter(Writer):
    """TODO(1.8): apply inserts/updates/deletes with psycopg (upsert on KEYS[table])."""

    sources = frozenset({"aurora_postgres"})

    def write(self, changes: ChangeSet) -> None:
        raise NotImplementedError("PostgresWriter is wired up in task 1.8")
