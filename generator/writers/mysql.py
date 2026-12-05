"""RDS MySQL writer: task 1.8. Tables: customers, returns_refunds."""

from __future__ import annotations

from generator.changes import ChangeSet
from generator.writers.base import Writer


class MySQLWriter(Writer):
    """TODO(1.8): apply inserts/updates/deletes (INSERT ... ON DUPLICATE KEY UPDATE)."""

    sources = frozenset({"mysql"})

    def write(self, changes: ChangeSet) -> None:
        raise NotImplementedError("MySQLWriter is wired up in task 1.8")
