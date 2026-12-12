"""backfill_silver: which (table, day) chunks a trigger makes. The DAG itself is checked by
ci/check_dags.py; this needs no Airflow, so the planning function is loaded from the file text."""
import re
from datetime import date, timedelta
from pathlib import Path

import pytest

SRC = Path("airflow/dags/backfill_silver.py").read_text()
MAX_DAYS = int(re.search(r"MAX_DAYS = (\d+)", SRC).group(1))
# take chunks() as written, without importing airflow
ns = {"date": date, "timedelta": timedelta, "MAX_DAYS": MAX_DAYS, "STAGE": "beta",
      "SILVER_TABLES": ["orders", "payments"]}
exec(re.search(r"def chunks\(.*?(?=\n\nDEFAULT_ARGS)", SRC, re.S).group(0), ns)  # noqa: S102
chunks = ns["chunks"]


def test_one_chunk_per_table_and_day_oldest_first():
    got = chunks("2026-12-01", "2026-12-03", ["orders"])
    assert got == [{"--table": "orders", "--stage": "beta", "--backfill_day": d}
                   for d in ("2026-12-01", "2026-12-02", "2026-12-03")]


def test_several_tables_and_one_day():
    got = chunks("2026-12-05", "2026-12-05", ["payments", "orders"])
    assert [(c["--table"], c["--backfill_day"]) for c in got] == [
        ("orders", "2026-12-05"), ("payments", "2026-12-05")]


@pytest.mark.parametrize("start, end, tables", [
    ("2026-12-05", "2026-12-04", ["orders"]),   # end before start
    ("2026-01-01", "2026-12-31", ["orders"]),   # too long
    ("2026-12-01", "2026-12-02", ["nope"]),     # unknown table
    ("2026-12-01", "2026-12-02", []),           # nothing to do
])
def test_bad_params_are_refused(start, end, tables):
    with pytest.raises(ValueError):
        chunks(start, end, tables)
