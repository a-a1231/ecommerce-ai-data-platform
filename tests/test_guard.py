"""agent/guard.py (Day 13, Task 5): the 19 YAML samples pass, the bad set is refused."""
from __future__ import annotations

import sys
from pathlib import Path

import pytest
import sqlglot
import yaml
from sqlglot import exp

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from agent import guard  # noqa: E402

DB = "edp_beta_agent_views"
SEMANTIC = {p.stem: yaml.safe_load(p.read_text())
            for p in sorted((ROOT / "semantic").glob("*.yaml"))}
SAMPLES = [(t, s["sql"]) for t, d in SEMANTIC.items() for s in d["samples"]]


def test_the_guard_knows_the_same_twelve_tables_as_the_semantic_yaml():
    assert guard.AGENT_TABLES == set(SEMANTIC) and len(SAMPLES) == 19


def unqualified(sql: str, limit_added: bool) -> str:
    """The guard's output with its two changes taken back: the database and an added LIMIT."""
    tree = sqlglot.parse_one(sql, read="trino")
    for table in tree.find_all(exp.Table):
        table.set("db", None)
    if limit_added:
        tree.set("limit", None)
    return tree.sql(dialect="trino")


@pytest.mark.parametrize("table,sql", SAMPLES, ids=[f"{t}-{i}" for i, (t, _) in enumerate(SAMPLES)])
def test_every_yaml_sample_passes_unchanged_except_the_qualifier_and_the_limit(table, sql):
    ok, final, reason, limited = guard.check(sql)
    assert ok and reason == "", reason
    original = sqlglot.parse_one(sql, read="trino")
    had_limit = original.args.get("limit") is not None
    assert limited == (not had_limit)
    assert unqualified(final, limited) == original.sql(dialect="trino")
    assert (f"LIMIT {guard.MAX_ROWS}" in final) == (not had_limit)
    for t in sqlglot.parse_one(final, read="trino").find_all(exp.Table):
        assert t.db == DB and t.name in guard.AGENT_TABLES


BAD = [
    ("DROP TABLE daily_revenue", "only SELECT allowed"),
    ("drop table daily_revenue", "only SELECT allowed"),
    ("SELECT 1", "no table used"),
    ("DELETE FROM daily_revenue WHERE 1 = 1", "only SELECT allowed"),
    ("SELECT * FROM daily_revenue -- x\n; DROP TABLE daily_revenue", "one statement only"),
    ("SELECT * FROM daily_revenue; SELECT * FROM dim_date", "one statement only"),
    ("WITH c AS (SELECT * FROM edp_beta_gold.dim_customer) SELECT * FROM c",
     "table not allowed: edp_beta_gold.dim_customer"),
    ("SELECT order_day FROM daily_revenue UNION ALL "
     "SELECT customer_id FROM edp_beta_gold.dim_customer",
     "table not allowed: edp_beta_gold.dim_customer"),
    ("SELECT * FROM information_schema.tables", "table not allowed: information_schema.tables"),
    ("SELECT * FROM edp_beta_agent_views.information_schema.tables",
     "table not allowed: edp_beta_agent_views.information_schema.tables"),
    ("CREATE TABLE x AS SELECT * FROM daily_revenue", "only SELECT allowed"),
    ("INSERT INTO daily_revenue SELECT * FROM daily_revenue", "only SELECT allowed"),
    ("UPDATE daily_revenue SET revenue = 0", "only SELECT allowed"),
    ("MERGE INTO daily_revenue t USING dim_date s ON t.order_day = s.calendar_date "
     "WHEN MATCHED THEN DELETE", "only SELECT allowed"),
    ("ALTER TABLE daily_revenue ADD COLUMNS (x int)", "only SELECT allowed"),
    ("UNLOAD (SELECT * FROM daily_revenue) TO 's3://x/' WITH (format = 'PARQUET')",
     "could not parse"),  # sqlglot has no UNLOAD: fail closed
    ("SHOW TABLES", "only SELECT allowed"),
    ("DESCRIBE daily_revenue", "only SELECT allowed"),
    ("EXPLAIN ANALYZE SELECT * FROM daily_revenue", "only SELECT allowed"),
    ("this is (not sql", "could not parse"),
    ("", "could not parse"),
    ("   ", "could not parse"),
    ("SELECT * FROM daily_revenue /* ; DROP TABLE daily_revenue */", "comments not allowed"),
    ("SELECT * FROM daily_revenue -- ; DROP TABLE daily_revenue", "comments not allowed"),
    ("/* SELECT * FROM daily_revenue */ DROP TABLE daily_revenue", "comments not allowed"),
    ("SELECT * FROM edp_beta_silver.orders", "table not allowed: edp_beta_silver.orders"),
    ("SELECT * FROM awsdatacatalog.edp_beta_agent_views.dim_date",
     "table not allowed: awsdatacatalog.edp_beta_agent_views.dim_date"),
    ("SELECT * FROM edp_beta_agent_views.fact_nothing",
     "table not allowed: edp_beta_agent_views.fact_nothing"),
    ("SELECT * FROM daily_revenue WHERE order_day IN "
     "(SELECT calendar_date FROM edp_beta_gold.dim_date)",
     "table not allowed: edp_beta_gold.dim_date"),
    ("SELECT * FROM (SELECT * FROM secrets) t", "table not allowed: secrets"),
    ("SELECT * FROM TABLE(foo(1))", "table not allowed: TABLE(FOO(1))"),
]


@pytest.mark.parametrize("sql,reason", BAD, ids=[f"bad{i}" for i in range(len(BAD))])
def test_refused_with_the_fixed_reason_and_nothing_to_run(sql, reason):
    ok, final, got, limited = guard.check(sql)
    assert (ok, final, limited) == (False, "", False)
    assert got == reason


def test_non_text_is_refused():
    assert guard.check(None)[:3] == (False, "", "could not parse")
    assert guard.check("SELECT * FROM daily_revenue " + "x" * 25_000)[2] == "could not parse"


def test_other_stage_means_another_database():
    ok, final, *_ = guard.check("SELECT * FROM daily_revenue", stage="gamma")
    assert ok and "edp_gamma_agent_views.daily_revenue" in final
    assert not guard.check("SELECT * FROM edp_beta_agent_views.daily_revenue", stage="gamma")[0]


def test_qualified_agent_tables_and_ctes_and_joins_pass():
    sql = ("WITH r AS (SELECT order_day, revenue FROM edp_beta_agent_views.daily_revenue) "
           "SELECT d.week_start_date, SUM(r.revenue) FROM r JOIN dim_date d "
           "ON d.calendar_date = r.order_day GROUP BY 1")
    ok, final, reason, _ = guard.check(sql)
    assert ok, reason
    assert "WITH r AS" in final and "r JOIN edp_beta_agent_views.dim_date AS d" in final


@pytest.mark.parametrize("sql,real", [
    ("WITH daily_revenue AS (SELECT order_date AS d FROM fact_orders) SELECT d FROM daily_revenue",
     ["fact_orders"]),
    ("WITH fact_orders AS (SELECT * FROM fact_orders) SELECT * FROM fact_orders", ["fact_orders"]),
    ("WITH dim_date AS (SELECT order_day FROM daily_revenue) SELECT * FROM dim_date "
     "WHERE order_day IN (SELECT order_day FROM dim_date)", ["daily_revenue"]),
])
def test_a_cte_named_like_an_agent_table_stays_the_cte(sql, real):
    ok, final, reason, _ = guard.check(sql)
    assert ok, reason
    tables = sqlglot.parse_one(final, read="trino").find_all(exp.Table)
    assert [t.name for t in tables if t.db] == real


def test_a_cte_named_like_an_agent_table_alone_is_still_no_table():
    assert guard.check("WITH fact_orders AS (SELECT 1 AS x) SELECT x FROM fact_orders")[2] == \
        "no table used"


def test_a_cte_only_query_has_no_table():
    assert guard.check("WITH a AS (SELECT 1 AS x) SELECT * FROM a")[2] == "no table used"


@pytest.mark.parametrize("sql,expected", [
    ("SELECT * FROM dim_date", (True, True)),
    ("SELECT * FROM dim_date LIMIT 5000", (True, True)),
    ("SELECT * FROM dim_date LIMIT 1000", (False, True)),  # their own limit, kept
    ("SELECT * FROM dim_date LIMIT 10", (False, False)),
    ("SELECT * FROM dim_date FETCH FIRST 5000 ROWS ONLY", (True, True)),
    ("SELECT * FROM dim_date FETCH FIRST 7 ROWS ONLY", (False, False)),
])
def test_row_limit_is_added_or_lowered_to_1000(sql, expected):
    ok, final, _, limited = guard.check(sql)
    assert ok and limited == expected[0]
    top = sqlglot.parse_one(final, read="trino").args["limit"]
    assert int(top.expression.this) <= 1000
    assert ("LIMIT 1000" in final) == expected[1]


def test_the_limit_goes_on_the_outermost_query_of_a_union_and_not_into_a_branch():
    ok, final, _, limited = guard.check(
        "SELECT order_day FROM daily_revenue UNION ALL SELECT calendar_date FROM dim_date")
    assert ok and limited and final.endswith("LIMIT 1000")
    assert final.count("LIMIT") == 1
    assert isinstance(sqlglot.parse_one(final, read="trino"), exp.Union)


def test_an_inner_limit_does_not_count_as_the_outer_one():
    ok, final, _, limited = guard.check(
        "SELECT * FROM (SELECT * FROM dim_date LIMIT 5) t")
    assert ok and limited and final.endswith("LIMIT 1000")


def test_truncated_means_the_guard_limited_it_and_the_rows_hit_the_limit():
    assert guard.truncated(True, 1000) and not guard.truncated(True, 999)
    assert not guard.truncated(False, 1000)  # the question's own LIMIT 1000
