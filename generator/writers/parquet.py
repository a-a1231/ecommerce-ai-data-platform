"""Dry-run writer: one Parquet file per table per day under an output folder."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from generator.changes import OPS, ChangeSet
from generator.schemas import CHANGE_TS
from generator.writers.base import Writer


class ParquetWriter(Writer):
    """Writes `<root>/<table>/dt=<YYYY-MM-DD>/part-0.parquet`.

    Rows from all three ops are stacked with an `_op` column (I, U or D) and sorted
    by `_change_ts`, the way DMS landing files look.
    """

    def __init__(self, root: str | Path = "data/generated") -> None:
        self.root = Path(root)

    def path_for(self, table: str, day) -> Path:
        return self.root / table / f"dt={day.isoformat()}" / "part-0.parquet"

    def write(self, changes: ChangeSet) -> None:
        parts = []
        for op in OPS:
            t = changes.by_op(op)
            if t.num_rows:
                parts.append(t.add_column(0, "_op", pa.array([op] * t.num_rows, pa.string())))
        if not parts:
            return
        out = pa.concat_tables(parts).sort_by(CHANGE_TS)
        path = self.path_for(changes.table, changes.day)
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(out, path)
