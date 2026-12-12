"""glue/iceberg_maintenance.py: snapshot expiry that never fails a load."""

from __future__ import annotations

import sys
from pathlib import Path
from unittest.mock import MagicMock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "glue"))
import iceberg_maintenance as im  # noqa: E402


def spark_returning(row, cutoff="2026-12-05 03:00:00"):
    spark = MagicMock()
    cutoff_result = MagicMock()
    cutoff_result.collect.return_value = [(cutoff,)]
    call_result = MagicMock()
    call_result.collect.return_value = [MagicMock(asDict=lambda: row)]
    spark.sql.side_effect = [cutoff_result, call_result]
    return spark


def test_the_call_keeps_7_days_and_the_last_5_snapshots():
    assert "INTERVAL 7 DAYS" in im.cutoff_sql()
    sql = im.expire_sql("glue.edp_beta_silver.orders", "2026-12-05 03:00:00")
    assert sql == (
        "CALL glue.system.expire_snapshots(table => 'edp_beta_silver.orders', "
        "older_than => TIMESTAMP '2026-12-05 03:00:00', retain_last => 5)"
    )


def test_it_logs_the_counts(capsys):
    row = {
        "deleted_data_files_count": 3,
        "deleted_manifest_files_count": 2,
        "deleted_manifest_lists_count": 1,
    }
    spark = spark_returning(row)
    assert im.expire_snapshots(spark, "glue.db.t") == row
    assert spark.sql.call_args_list[1].args == (im.expire_sql("glue.db.t", "2026-12-05 03:00:00"),)
    out = capsys.readouterr().out
    assert "expire_snapshots glue.db.t" in out and "3 data files" in out


def test_an_error_is_a_warning_and_never_raises(capsys):
    spark = MagicMock()
    spark.sql.side_effect = RuntimeError("table is locked")
    assert im.expire_snapshots(spark, "glue.db.t") is None
    out = capsys.readouterr().out
    assert out.startswith("WARNING expire_snapshots glue.db.t") and "table is locked" in out


def test_both_jobs_call_it_as_their_last_step():
    glue = Path(__file__).resolve().parent.parent / "glue"
    silver = (glue / "silver_load.py").read_text()
    bronze = (glue / "bronze_load.py").read_text()
    assert "iceberg_maintenance.expire_snapshots(spark, target)" in silver
    assert silver.index("expire_snapshots") > silver.index("checked_merge(")
    assert 'iceberg_maintenance.expire_snapshots(spark, f"{DB}.{table}")' in bronze
    assert bronze.index("expire_snapshots(") > bronze.index("record_run(config, batch_id, now")
