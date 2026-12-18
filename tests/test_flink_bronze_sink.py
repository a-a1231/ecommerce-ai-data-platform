"""The Bronze sink of the Flink funnel job: sql/flink/funnel.sql, the Athena DDL, the Dockerfile,
compose and scripts/flink_up.sh. Text checks only: no Flink, no Docker, no AWS."""

from __future__ import annotations

import re
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SQL = (ROOT / "sql/flink/funnel.sql").read_text()
DDL = (ROOT / "sql/flink/bronze_funnel_events.sql").read_text()
DOCKERFILE = (ROOT / "docker/flink/Dockerfile").read_text()
COMPOSE = (ROOT / "docker/kafka/compose.yml").read_text()
SCRIPT = (ROOT / "scripts/flink_up.sh").read_text()
CODE = "\n".join(ln for ln in SCRIPT.splitlines() if not ln.lstrip().startswith("#"))

CONTRACT = ["event_id", "event_type", "session_id", "event_time", "device", "category", "region"]
METADATA = ["_ingested_at", "_kafka_partition", "_kafka_offset"]


def statement_set() -> str:
    return SQL[SQL.index("EXECUTE STATEMENT SET") :]


def ddl_columns() -> list[str]:
    body = DDL[DDL.index("(", DDL.index("CREATE TABLE")) : DDL.index("PARTITIONED BY")]
    return re.findall(r"^\s+(\w+)\s+\w+,?\s*$", body, flags=re.M)


def top_level_items(text):
    """Split a SELECT list at the commas outside parentheses."""
    items, depth, start = [], 0, 0
    for i, ch in enumerate(text):
        depth += ch == "("
        depth -= ch == ")"
        if ch == "," and depth == 0:
            items.append(text[start:i])
            start = i + 1
    return [*items, text[start:]]


def test_the_statement_set_has_three_inserts_metrics_console_and_bronze():
    inserts = re.findall(r"INSERT INTO (\S+)", statement_set())
    assert inserts == [
        "funnel_metrics",
        "funnel_console",
        "glue_catalog.edp_beta_bronze.funnel_events",
    ]


def test_bronze_gets_the_deduped_view():
    bronze = statement_set().split("INSERT INTO glue_catalog")[1]
    assert re.search(r"FROM deduped\s*;", bronze)
    assert "ROW_NUMBER() OVER (PARTITION BY event_id" in SQL


def test_bronze_columns_are_the_contract_plus_three_metadata_columns():
    assert ddl_columns() == CONTRACT + METADATA
    bronze = statement_set().split("INSERT INTO glue_catalog")[1]
    select = bronze[bronze.index("SELECT") : bronze.index("FROM deduped")]
    order = [item.strip().split()[-1] for item in top_level_items(select[len("SELECT") :])]
    assert order == CONTRACT + METADATA  # same positions as the table (Flink inserts by position)


def test_source_reads_partition_and_offset_as_virtual_metadata():
    assert "_kafka_partition INT    METADATA FROM 'partition' VIRTUAL" in SQL
    assert "_kafka_offset    BIGINT METADATA FROM 'offset'    VIRTUAL" in SQL


def test_the_glue_catalog_is_iceberg_on_s3_in_the_bronze_warehouse():
    catalog = SQL[SQL.index("CREATE CATALOG glue_catalog") : SQL.index("-- Sink: one row")]
    for needle in (
        "'type' = 'iceberg'",
        "org.apache.iceberg.aws.glue.GlueCatalog",
        "org.apache.iceberg.aws.s3.S3FileIO",
        "'warehouse' = 's3://edp-beta-bronze-496744632397/warehouse'",
        "'client.region' = 'us-east-1'",
    ):
        assert needle in catalog


def test_the_table_is_v2_parquet_partitioned_by_day_in_the_bronze_layout():
    assert "PARTITIONED BY (day(event_time))" in DDL
    # Athena rejects a format-version property (it creates v2 tables); flink_up.sh's run checks it
    assert "format-version" not in DDL.split("TBLPROPERTIES")[1]
    assert "'table_type' = 'ICEBERG'" in DDL and "'format' = 'parquet'" in DDL
    assert "CREATE TABLE IF NOT EXISTS edp_beta_bronze.funnel_events" in DDL
    assert (
        "LOCATION 's3://edp-beta-bronze-496744632397/warehouse/edp_beta_bronze.db/funnel_events'"
    ) in DDL
    assert "event_time      timestamp" in DDL


def test_checkpoint_stays_30_seconds():
    assert "execution.checkpointing.interval: 30s" in COMPOSE
    assert "checkpointing.mode: EXACTLY_ONCE" in COMPOSE


def test_every_jar_in_the_dockerfile_is_pinned_with_a_sha256():
    adds = re.findall(
        r"ADD (--checksum=sha256:([0-9a-f]{64}))[^\n]*\\\n(?:\s+--chown[^\n]*\\\n)?\s+(\S+)",
        DOCKERFILE,
    )
    urls = [u for _, _, u in adds]
    assert len(adds) == 5  # Kafka connector, 2 Iceberg jars, 2 Hadoop client jars
    assert all(u.startswith("https://repo1.maven.org/maven2/") for u in urls)
    assert sum("iceberg-flink-runtime-1.20-1.12.0" in u for u in urls) == 1
    assert sum("iceberg-aws-bundle-1.12.0" in u for u in urls) == 1  # same Iceberg version
    assert (
        sum("hadoop-client-api" in u for u in urls)
        == sum("hadoop-client-runtime" in u for u in urls)
        == 1
    )


def test_compose_passes_credentials_only_as_substituted_variables_to_jm_and_tm():
    for var in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
        assert COMPOSE.count(f"{var}: ${{{var}:-}}") == 2  # jobmanager and taskmanager
    kafka = COMPOSE[COMPOSE.index("  kafka:") : COMPOSE.index("  jobmanager:")]
    assert "AWS_" not in kafka  # Kafka gets none
    assert not re.search(r"AWS_(ACCESS|SECRET|SESSION)\w*: [A-Za-z0-9/+=]{16,}", COMPOSE)


def test_the_script_checks_the_session_before_it_reads_any_credentials():
    assert CODE.index("aws sts get-caller-identity") < CODE.index("aws sts assume-role")
    assert "Run: aws login" in SCRIPT


def test_the_script_never_prints_or_writes_the_keys():
    code = "\n".join(line for line in SCRIPT.splitlines() if not line.lstrip().startswith("#"))
    for line in code.splitlines():  # the 3 values are never echoed, only exported
        if line.lstrip().startswith(("echo", "stamp", "printf")):
            secrets = ("AWS_SECRET", "AWS_SESSION", "AWS_ACCESS", "$session")
            assert not any(v in line for v in secrets)
    assert "> " not in code.replace("2>&1", "").replace(">/dev/null", "").replace(">&2", "")
    assert "tee" not in code and "export-credentials" not in code
    assert "role session expires: $expiry" in code  # the expiry time is printed


def test_the_script_creates_the_table_with_athena_if_not_exists_before_the_cluster():
    assert SCRIPT.index("athena start-query-execution") < SCRIPT.index("up -d --build")
    assert "grep -v '^[[:space:]]*--'" in SCRIPT  # comment lines are dropped from the DDL


@pytest.mark.skipif(not shutil.which("bash"), reason="needs bash")
def test_the_script_is_valid_bash_and_refuses_unknown_arguments():
    assert subprocess.run(["bash", "-n", str(ROOT / "scripts/flink_up.sh")]).returncode == 0
    out = subprocess.run(
        ["bash", str(ROOT / "scripts/flink_up.sh"), "--nope"], capture_output=True, text=True
    )
    assert out.returncode == 2 and "unknown argument" in out.stderr


@pytest.mark.skipif(not shutil.which("docker"), reason="needs docker")
def test_compose_still_renders_without_any_aws_variables():
    import os

    env = {k: v for k, v in os.environ.items() if not k.startswith("AWS_")}
    out = subprocess.run(
        ["docker", "compose", "-f", str(ROOT / "docker/kafka/compose.yml"), "config", "-q"],
        capture_output=True,
        text=True,
        env=env,
    )
    assert out.returncode == 0, out.stderr


def test_the_script_removes_athenas_deprecated_property_after_the_cluster_is_up():
    prepare = (ROOT / "sql/flink/bronze_prepare.sql").read_text()
    assert "RESET ('write.object-storage.path')" in prepare
    assert "glue_catalog.edp_beta_bronze.funnel_events" in prepare
    assert CODE.index("up -d --build") < CODE.index("bronze_prepare.sql")


def test_bronze_event_time_and_ingested_at_are_built_as_utc_wall_clock():
    """The session zone is New York; a plain CAST(ts AS TIMESTAMP) would store New York time."""
    bronze = statement_set().split("INSERT INTO glue_catalog")[1]
    select = bronze[bronze.index("SELECT") : bronze.index("FROM deduped")]
    assert "SET 'table.local-time-zone' = 'America/New_York';" in SQL
    assert "CAST(event_time AS TIMESTAMP(" not in select  # only the LTZ(3) instant cast is there
    assert "CONVERT_TZ" not in select  # wrong in the repeated hour of the end of DST
    for column in ("event_time", "CURRENT_TIMESTAMP"):
        # both operands must be the same LTZ type, or Flink refuses the job at submit
        instant = f"CAST({column} AS TIMESTAMP_LTZ(3))"
        assert f"TIMESTAMPDIFF(SECOND, TO_TIMESTAMP_LTZ(0, 3), {instant})" in select
        assert f"EXTRACT(MILLISECOND FROM {instant})" in select


def test_the_day_device_grain_is_a_one_day_cumulate_window_with_its_own_key():
    cumulate = (
        "CUMULATE(TABLE deduped, DESCRIPTOR(event_time), INTERVAL '1' MINUTE, INTERVAL '1' DAY)"
    )
    key = "'day_device|' || DATE_FORMAT(window_start, 'yyyy-MM-dd') || '|' || device AS msg_key"
    assert cumulate in SQL
    assert key in SQL
    assert "'day_device' AS grain" in SQL
    metrics = SQL[SQL.index("CREATE VIEW metrics") : SQL.index("EXECUTE STATEMENT SET")]
    assert "FROM by_day_device" in metrics


def test_the_one_minute_keys_are_utc_text_as_before():
    metrics = SQL[SQL.index("CREATE VIEW metrics") : SQL.index("EXECUTE STATEMENT SET")]
    assert "CAST(window_start AS STRING)" not in metrics  # would be New York text now
    assert metrics.count("'.000|'") == 2  # 'device|...' and 'device_category_region|...'


def test_source_resumes_from_the_groups_offsets():
    assert "'properties.group.id' = 'flink-funnel-bronze'" in SQL
    assert "'scan.startup.mode' = 'group-offsets'" in SQL
    assert "'properties.auto.offset.reset' = 'earliest'" in SQL
    assert "earliest-offset" not in SQL


def test_flink_up_gives_the_cluster_a_role_session_not_the_user_keys():
    assert "export-credentials" not in SCRIPT  # the keys of aws login are not passed on
    assert "aws sts assume-role" in SCRIPT
    assert "role/edp-beta-flink-local" in SCRIPT and "--role-session-name flink-local" in SCRIPT
    assert "for seconds in 7200 3600" in SCRIPT  # 2 h, then 1 h if refused
    assert '-lt 50' in SCRIPT  # refuses to start with under 50 minutes left
    # the Athena step runs before the role is assumed (it uses the user's own session)
    assert SCRIPT.index("start-query-execution") < SCRIPT.index("aws sts assume-role")
    # the values are exported to the environment only, and never echoed
    assert "export AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN" in SCRIPT
    for line in SCRIPT.splitlines():
        if line.lstrip().startswith(("echo", "stamp", "printf")):
            assert "$AWS_SECRET_ACCESS_KEY" not in line and "$AWS_SESSION_TOKEN" not in line
    assert "set -x" not in SCRIPT


def test_every_timestampdiff_casts_its_instant_to_the_same_ltz_type():
    uses = re.findall(r"TIMESTAMPDIFF\(SECOND, TO_TIMESTAMP_LTZ\(0, 3\), ([^)]*\)?)\)", SQL)
    assert len(uses) == 4  # two message keys, event_time and _ingested_at
    assert all(u.startswith("CAST(") and u.endswith("AS TIMESTAMP_LTZ(3)") for u in uses)
