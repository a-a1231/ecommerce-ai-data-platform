"""scripts/build_agent_views.py: the SQL it writes and how it runs it (fake Athena, no AWS)."""
from __future__ import annotations

import sys
from pathlib import Path

import pytest
import sqlglot

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import build_agent_views as bav  # noqa: E402

DOCS = bav.load_semantic(ROOT / "semantic")


def test_hashed_columns_use_the_salted_sha256_under_the_same_name_and_dropped_ones_are_left_out():
    doc = {"table": "t", "columns": [
        {"name": "id", "masked": "hashed"}, {"name": "name", "masked": "dropped"},
        {"name": "n", "masked": "kept"}]}
    sql = bav.select_sql(doc, "beta", "?")
    assert 'to_hex(sha256(to_utf8(? || CAST("id" AS varchar)))) AS "id"' in sql
    assert '"n"' in sql and "name" not in sql.replace('"n"', "").replace("edp_beta_gold.t", "")
    assert "FROM edp_beta_gold.t" in sql


@pytest.mark.parametrize("table", sorted(DOCS))
def test_the_statements_parse_as_trino(table):
    doc = DOCS[table]
    sqlglot.parse_one(bav.create_sql(doc, "beta", "'x'"), read="trino")
    for sql in bav.refresh_sql(doc, "beta", "'x'"):
        sqlglot.parse_one(sql, read="trino")


def test_create_puts_the_files_under_the_agent_views_prefix_of_the_gold_bucket():
    sql = bav.create_sql(DOCS["daily_revenue"], "beta")
    assert "location = 's3://edp-beta-gold-496744632397/agent_views/daily_revenue/'" in sql
    assert "table_type = 'ICEBERG'" in sql and "edp_beta_agent_views.daily_revenue" in sql
    assert "'?'" not in sql  # a placeholder, never inside a string literal


def test_refresh_is_delete_then_insert():
    delete, insert = bav.refresh_sql(DOCS["daily_revenue"], "beta")
    assert delete == "DELETE FROM edp_beta_agent_views.daily_revenue"
    assert insert.startswith("INSERT INTO edp_beta_agent_views.daily_revenue")


def test_beta_only_and_a_dry_run_touches_nothing(capsys):
    assert bav.main(["--stage", "prod"]) == 2
    assert bav.main(["--stage", "gamma", "--dry-run"]) == 2
    assert bav.main(["--stage", "beta", "--dry-run", "--tables", "dim_customer"]) == 0
    out = capsys.readouterr().out
    assert "<salt>" in out and "dim_customer" in out


class FakeAthena:
    def __init__(self, fail_parameters=False):
        self.calls, self.fail_parameters, self.n = [], fail_parameters, 0

    def start_query_execution(self, **kw):
        self.n += 1
        self.calls.append(kw)
        return {"QueryExecutionId": f"q{self.n}"}

    def get_query_execution(self, QueryExecutionId):
        first = self.fail_parameters and QueryExecutionId == "q1"
        state = {"State": "FAILED", "StateChangeReason": "bad parameter value"} if first else {
            "State": "SUCCEEDED"}
        return {"QueryExecution": {"Status": state}}


def test_the_salt_travels_as_a_parameter_not_in_the_query_text():
    athena = FakeAthena()
    runner = bav.Runner(athena, "beta", "SECRET", sleep=lambda s: None)
    runner.run(bav.create_sql(DOCS["fact_orders"], "beta"), "edp_beta_agent_views")
    call = athena.calls[0]
    assert "SECRET" not in call["QueryString"]
    assert call["ExecutionParameters"] == ["SECRET"] * call["QueryString"].count("?")
    assert call["WorkGroup"] == "edp-beta-dbt"


def test_if_athena_refuses_parameters_the_literal_is_used_and_reported():
    athena = FakeAthena(fail_parameters=True)
    runner = bav.Runner(athena, "beta", "S'ECRET", sleep=lambda s: None)
    runner.run("SELECT ? || 'a'", "db")
    assert runner.literal_fallback and "'S''ECRET'" in athena.calls[1]["QueryString"]
    assert "ExecutionParameters" not in athena.calls[1]


def test_a_failed_statement_raises_with_the_reason():
    class Failing(FakeAthena):
        def get_query_execution(self, QueryExecutionId):
            return {"QueryExecution": {"Status": {"State": "FAILED", "StateChangeReason": "boom"}}}

    runner = bav.Runner(Failing(), "beta", None, sleep=lambda s: None)
    with pytest.raises(bav.BuildError, match="boom"):
        runner.run("SELECT 1", "db")


def test_the_salt_is_created_once_as_a_secure_string_with_the_tags():
    class Ssm:
        class exceptions:
            class ParameterNotFound(Exception):
                pass

        def __init__(self):
            self.store, self.puts = {}, []

        def get_parameter(self, Name, WithDecryption):
            if Name not in self.store:
                raise self.exceptions.ParameterNotFound()
            return {"Parameter": {"Value": self.store[Name]}}

        def put_parameter(self, **kw):
            self.puts.append(kw)
            self.store[kw["Name"]] = kw["Value"]

    ssm = Ssm()
    first = bav.get_salt(ssm, "beta")
    assert bav.get_salt(ssm, "beta") == first and len(ssm.puts) == 1
    put = ssm.puts[0]
    assert put["Name"] == "/edp/beta/agent/hash-salt" and put["Type"] == "SecureString"
    assert len(first) == 64 and {"Key": "component", "Value": "agent"} in put["Tags"]


def test_the_probe_recognises_a_denial_in_athenas_words():
    import probe_agent_views as probe

    assert probe.is_denied("User: arn:... is not authorized to perform: glue:GetTable on resource")
    assert probe.is_denied("AccessDeniedException: Insufficient permissions to execute the query")
    assert not probe.is_denied("SYNTAX_ERROR: line 1:8: Column 'x' cannot be resolved")
