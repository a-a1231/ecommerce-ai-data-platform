"""Writer interface. One writer per target system; the runner routes by source."""

from __future__ import annotations

from typing import ClassVar

from generator.changes import ChangeSet
from generator.schemas import TABLE_SOURCE


class Writer:
    """Receives one ChangeSet per table per day.

    Contract for real writers (task 1.8): apply the rows of a ChangeSet in
    `_change_ts` order across inserts, updates and deletes, using
    `generator.schemas.KEYS[table]` as the key. Updates and deletes carry the
    full row image. Writers must not assume the columns are always the same:
    the `renamed_column` bad-data case renames one column for a day.
    """

    sources: ClassVar[frozenset[str]] = frozenset({"*"})  # sources this writer serves

    def accepts(self, table: str) -> bool:
        return "*" in self.sources or TABLE_SOURCE[table] in self.sources

    def write(self, changes: ChangeSet) -> None:  # pragma: no cover - interface
        raise NotImplementedError

    def close(self) -> None:
        """Flush and release connections (default: nothing to do)."""
