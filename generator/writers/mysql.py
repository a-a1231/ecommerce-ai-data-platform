"""RDS MySQL writer. Tables: customers (db accounts), returns_refunds (db returns)."""

from __future__ import annotations

from typing import Any, ClassVar

from generator import sources
from generator.writers.sql import SqlWriter


class MySQLWriter(SqlWriter):
    sources: ClassVar[frozenset[str]] = frozenset({"mysql"})
    engine: ClassVar[str] = "mysql"

    @staticmethod
    def default_connect(database: str) -> Any:
        return sources.connect_mysql(database)
