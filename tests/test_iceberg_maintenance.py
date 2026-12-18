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


# ---------- compaction (rewrite_data_files) ----------
import json  # noqa: E402
from datetime import UTC, datetime  # noqa: E402

import pytest  # noqa: E402

CONFIG_TEXT = (
    Path(__file__).resolve().parent.parent / "config/maintenance/tables.json"
).read_text()
NOW = datetime(2026, 12, 13, 15, 30, tzinfo=UTC)


def beta():
    return im.parse_config(CONFIG_TEXT, "beta")


def test_config_names_the_stage_and_keeps_the_agreed_limits():
    cfg = beta()
    assert (cfg["recent_days"], cfg["target_file_mb"], cfg["keep_days"]) == (7, 128, 7)
    assert [t["table"] for t in cfg["tables"]] == [
        "edp_beta_silver.orders", "edp_beta_bronze.funnel_events", "edp_beta_perf.orders"]
    # the perf copy and the Bronze funnel table (written by the local Flink job) exist in beta only
    assert [t["table"] for t in im.parse_config(CONFIG_TEXT, "gamma")["tables"]] == [
        "edp_gamma_silver.orders"]
    assert [t["table"] for t in im.parse_config(CONFIG_TEXT, "prod")["tables"]] == [
        "edp_prod_silver.orders"]
    assert json.loads(CONFIG_TEXT)["keep_days"] == im.KEEP_DAYS  # docs/standards.md S6


def test_the_daily_run_takes_only_the_tables_marked_daily_and_never_the_perf_copy():
    cfg = beta()
    assert [t["table"] for t in im.select_tables(cfg)] == [
        "edp_beta_silver.orders", "edp_beta_bronze.funnel_events"]
    assert [t["table"] for t in im.select_tables(cfg, ["edp_beta_perf.orders"])] == [
        "edp_beta_perf.orders"]
    with pytest.raises(ValueError, match="not in the maintenance config"):
        im.select_tables(cfg, ["edp_beta_gold.fact_orders"])


def test_bronze_funnel_events_is_compacted_by_event_day_then_event_id():
    entry = {t["table"]: t for t in beta()["tables"]}["edp_beta_bronze.funnel_events"]
    assert entry["date_column"] == "event_time" and entry["daily"] is True
    assert entry["sort_order"] == "days(event_time) ASC NULLS LAST, event_id ASC NULLS LAST"
    sql = im.rewrite_sql("glue.edp_beta_bronze.funnel_events", entry, beta(), now=NOW)
    assert "table => 'edp_beta_bronze.funnel_events'" in sql or "funnel_events" in sql
    assert "event_time >= TIMESTAMP" in sql and "strategy => 'sort'" in sql
    assert im.expire_sql("glue.edp_beta_bronze.funnel_events", "2026-12-06 00:00:00").startswith(
        "CALL glue.system.expire_snapshots(")


def test_recent_window_counts_today_as_one_day():
    assert im.recent_start(7, NOW) == "2026-12-07 00:00:00"
    assert im.recent_start(1, NOW) == "2026-12-13 00:00:00"


def test_recent_rewrite_sorts_targets_128_mb_and_filters_the_last_7_days():
    cfg = beta()
    entry = im.select_tables(cfg)[0]
    sql = im.rewrite_sql("glue.edp_beta_silver.orders", entry, cfg, now=NOW)
    assert sql.startswith("CALL glue.system.rewrite_data_files(table => 'edp_beta_silver.orders'")
    assert "strategy => 'sort'" in sql
    assert "sort_order => 'days(order_ts) ASC NULLS LAST, customer_id ASC NULLS LAST'" in sql
    assert """where => 'order_ts >= TIMESTAMP "2026-12-07 00:00:00"'""" in sql
    assert "'target-file-size-bytes', '134217728'" in sql  # 128 MB
    assert "'min-input-files', '2'" in sql


def test_full_rewrite_has_no_where_and_recent_days_can_be_changed():
    cfg = beta()
    entry = im.select_tables(cfg)[0]
    assert "where" not in im.rewrite_sql("glue.t.t", entry, cfg, full=True, now=NOW)
    sql = im.rewrite_sql("glue.t.t", entry, cfg, recent_days=30, now=NOW)
    assert "2026-11-14 00:00:00" in sql


def test_a_table_without_a_date_column_is_always_rewritten_whole():
    entry = {"table": "t.small", "sort_order": "id ASC NULLS LAST"}
    assert "where" not in im.rewrite_sql("glue.t.small", entry, beta(), now=NOW)


def test_arguments():
    args = im.parse_args(["--stage", "beta", "--full", "true", "--only", "a.b, c.d", "--JOB_NAME",
                          "x"])
    assert args.full is True and args.only == ["a.b", "c.d"]
    assert args.config == "s3://edp-beta-silver-496744632397/_jobs/config/maintenance/tables.json"
    default = im.parse_args([])
    assert default.full is False and default.only == [] and default.recent_days is None
    with pytest.raises(ValueError):
        im.parse_args(["--recent_days", "0"])


def test_compaction_reports_files_before_and_after_then_expires_snapshots(capsys):
    stats = [(1816, 457_000_000), (900, 457_000_000)]  # before, after

    def sql(text):
        result = MagicMock()
        if ".files" in text:
            files, size = stats.pop(0)
            result.collect.return_value = [{"files": files, "bytes": size}]
        elif "rewrite_data_files" in text:
            result.collect.return_value = [MagicMock(asDict=lambda: {
                "rewritten_data_files_count": 1816, "added_data_files_count": 900})]
        else:
            result.collect.return_value = [("2026-12-06 00:00:00",)]  # the expire cutoff
        return result

    spark = MagicMock()
    spark.sql.side_effect = sql
    cfg = beta()
    out = im.compact_table(spark, "glue", im.select_tables(cfg)[0], cfg, full=True)
    assert out["before"]["files"] == 1816 and out["after"]["files"] == 900
    assert out["after"]["avg_mb"] > out["before"]["avg_mb"]
    calls = [c.args[0] for c in spark.sql.call_args_list]
    assert any("expire_snapshots" in c for c in calls)  # last step
    assert "compaction result" in capsys.readouterr().out


# ---------- one-time repartition: partition evolution, then a full rewrite ----------
def test_only_the_perf_copy_has_an_evolve_step_and_it_is_days_to_months():
    entries = {t["table"]: t for t in beta()["tables"]}
    assert entries["edp_beta_perf.orders"]["evolve"] == {
        "from": "days(order_ts)", "to": "months(order_ts)"}
    assert "evolve" not in entries["edp_beta_silver.orders"]  # Silver stays daily-partitioned
    change = entries["edp_beta_perf.orders"]["evolve"]
    assert im.evolve_sql("glue.edp_beta_perf.orders", change) == (
        "ALTER TABLE glue.edp_beta_perf.orders REPLACE PARTITION FIELD days(order_ts) "
        "WITH months(order_ts)")


def test_extra_rewrite_options_are_added_after_the_standard_ones():
    cfg = beta()
    entry = im.select_tables(cfg, ["edp_beta_perf.orders"])[0]
    sql = im.rewrite_sql("glue.edp_beta_perf.orders", entry, cfg, full=True,
                         options={"rewrite-all": "true", "output-spec-id": "1"})
    assert "'rewrite-all', 'true', 'output-spec-id', '1')" in sql
    assert "'target-file-size-bytes', '134217728'" in sql and "where" not in sql


def test_evolve_needs_exactly_one_named_table():
    assert im.parse_args(["--evolve", "true", "--only", "edp_beta_perf.orders"]).evolve is True
    for argv in (["--evolve", "true"], ["--evolve", "true", "--only", "a.b,c.d"]):
        with pytest.raises(ValueError, match="exactly one table"):
            im.parse_args(argv)
    assert im.parse_args([]).evolve is False


def test_evolve_changes_the_partitioning_then_rewrites_everything_into_the_new_spec(capsys):
    calls = []

    def sql(text):
        calls.append(text)
        result = MagicMock()
        if ".files" in text:
            result.collect.return_value = [{"files": 1816 if len(calls) < 3 else 14,
                                            "bytes": 457_000_000}]
        elif ".partitions" in text:
            result.collect.return_value = [(1816 if len(calls) < 3 else 14,)]
        elif "rewrite_data_files" in text:
            result.collect.return_value = [
                MagicMock(asDict=lambda: {"rewritten_data_files_count": 1816})]
        else:
            result.collect.return_value = [("2026-12-06 00:00:00",)]
        return result

    spark = MagicMock()
    spark.sql.side_effect = sql
    java = spark._jvm.org.apache.iceberg.spark.Spark3Util
    java.loadIcebergTable.return_value.spec.return_value.specId.return_value = 1
    cfg = beta()
    entry = im.select_tables(cfg, ["edp_beta_perf.orders"])[0]
    out = im.compact_table(spark, "glue", entry, cfg, evolve=True)
    alter = next(i for i, c in enumerate(calls) if c.startswith("ALTER TABLE"))
    rewrite = next(i for i, c in enumerate(calls) if "rewrite_data_files" in c)
    assert alter < rewrite  # evolve first, rewrite after
    assert "'rewrite-all', 'true', 'output-spec-id', '1'" in calls[rewrite]
    assert "where" not in calls[rewrite]  # the whole table
    assert out["evolved"] is True and out["full"] is True
    assert out["before"]["files"] == 1816 and out["after"]["files"] == 14


def test_evolve_without_an_entry_for_it_is_refused():
    cfg = beta()
    with pytest.raises(ValueError, match="no 'evolve'"):
        im.compact_table(MagicMock(), "glue", im.select_tables(cfg)[0], cfg, evolve=True)


def test_a_table_that_is_already_evolved_is_not_an_error():
    spark = MagicMock()
    spark.sql.side_effect = RuntimeError("Cannot find partition field days(order_ts)")
    assert im.evolve_partitioning(spark, "glue.t.t", {"from": "days(order_ts)",
                                                       "to": "months(order_ts)"}) is False
    spark.sql.side_effect = RuntimeError("AccessDenied")
    with pytest.raises(RuntimeError):
        im.evolve_partitioning(spark, "glue.t.t", {"from": "a", "to": "b"})


# ---------- a rewrite that failed some files fails the job ----------
def test_failed_data_files_fail_the_table():
    im.check_rewrite("t", {"rewritten_data_files_count": 5, "failed_data_files_count": 0})
    im.check_rewrite("t", {"rewritten_data_files_count": 5})
    with pytest.raises(RuntimeError, match="1816 data files failed"):
        im.check_rewrite("glue.edp_beta_perf.orders", {"failed_data_files_count": 1816})


def test_compact_table_raises_when_the_rewrite_reports_failed_files_and_keeps_snapshots():
    spark = MagicMock()
    calls = []

    def sql(text):
        calls.append(text)
        result = MagicMock()
        if "rewrite_data_files" in text:
            result.collect.return_value = [MagicMock(asDict=lambda: {"failed_data_files_count": 3})]
        else:
            result.collect.return_value = [{"files": 3, "bytes": 3000}]
        return result

    spark.sql.side_effect = sql
    cfg = beta()
    with pytest.raises(RuntimeError, match="3 data files failed"):
        im.compact_table(spark, "glue", im.select_tables(cfg)[0], cfg)
    assert not [c for c in calls if "expire_snapshots" in c]


def test_the_session_has_a_big_s3_connection_pool():
    text = (Path(im.__file__)).read_text()
    assert '"spark.sql.catalog.glue.http-client.apache.max-connections", "500"' in text
