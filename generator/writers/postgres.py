"""Aurora PostgreSQL writer. Tables: orders, order_items (db orders), payments, products."""

from __future__ import annotations

from typing import Any, ClassVar

from generator import sources
from generator.writers.sql import SqlWriter


class PostgresWriter(SqlWriter):
    sources: ClassVar[frozenset[str]] = frozenset({"aurora_postgres"})
    engine: ClassVar[str] = "postgres"

    @staticmethod
    def default_connect(database: str) -> Any:
        return sources.connect_postgres(database)
