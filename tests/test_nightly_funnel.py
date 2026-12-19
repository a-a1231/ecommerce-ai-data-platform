"""scripts/nightly_funnel.py (SQL filling, doc update, query waiting) and the cd.yml rule."""

from __future__ import annotations

import fnmatch
import importlib.util
import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("nightly_funnel", ROOT / "scripts/nightly_funnel.py")
nf = importlib.util.module_from_spec(spec)
spec.loader.exec_module(nf)


def test_sql_gets_the_stage_database_and_the_day():
    sql = nf.render_sql("beta", "2026-10-01")
    assert "edp_beta_bronze.funnel_events" in sql
    assert "date '2026-10-01'" in sql
    assert "{" not in sql and "}" not in sql
    assert "edp_beta" not in nf.SQL_FILE.read_text()  # stage only through the placeholder


@pytest.mark.parametrize("stage,day", [("dev", "2026-10-01"), ("beta", "2026-10-1"),
                                       ("beta", "2026-02-30"), ("beta", "x'; drop table t;--")])
def test_bad_stage_or_date_is_refused(stage, day):
    with pytest.raises(ValueError):
        nf.render_sql(stage, day)


def test_sql_rules_match_the_gold_model():
    gold = (ROOT / "dbt/macros/funnel_events_deduped.sql").read_text()
    sql = nf.SQL_FILE.read_text()
    for rule in ("partition by event_id order by _kafka_partition, _kafka_offset",
                 "at_timezone(with_timezone(event_time, 'UTC'), 'America/New_York')"):
        assert re.sub(r"\s+", " ", rule) in re.sub(r"\s+", " ", gold)
        assert re.sub(r"\s+", " ", rule) in re.sub(r"\s+", " ", sql)
    assert "nullif(view_sessions, 0)" in sql and "nullif(checkout_sessions, 0)" in sql


def test_null_and_ratio_formatting():
    assert nf.fmt(None) == "NULL"
    assert nf.fmt("0.3333333333333333") == "0.3333"
    assert nf.fmt("12") == "12"
    assert nf.fmt("web") == "web"


def test_doc_section_is_replaced_not_duplicated_and_sorted():
    rows = [["2026-10-01", "web", "5", "3", "2", "1", "0.6", "0.6666", None]]
    first = nf.update_doc(nf.HEADER, "2026-12-17", nf.markdown_section("2026-12-17", "beta", rows))
    both = nf.update_doc(first, "2026-10-01", nf.markdown_section("2026-10-01", "beta", rows))
    assert both.index("2026-10-01") < both.index("2026-12-17")
    other = nf.markdown_section("2026-10-01", "beta", [["x"] * 9])
    again = nf.update_doc(both, "2026-10-01", other)
    assert again.count("## New York day 2026-10-01 (beta)") == 1
    assert again.count("## New York day 2026-12-17 (beta)") == 1
    # the old row of 10-01 is gone
    assert "0.6666" not in again.split("## New York day 2026-12-17")[0]
    assert again.startswith("# P5 batch funnel")


class FakeAthena:
    def __init__(self, states, rows=None):
        self.states, self.rows, self.calls = list(states), rows or [], 0

    def start_query_execution(self, **kw):
        assert kw["WorkGroup"] == "primary"
        return {"QueryExecutionId": "q1"}

    def get_query_execution(self, **kw):
        self.calls += 1
        state = self.states.pop(0) if len(self.states) > 1 else self.states[0]
        return {"QueryExecution": {"Status": {"State": state, "StateChangeReason": "boom"},
                                   "Statistics": {"DataScannedInBytes": 10}}}

    def get_query_results(self, **kw):
        head = {"Data": [{"VarCharValue": "h"}]}
        body = [{"Data": [{"VarCharValue": v} if v is not None else {}]} for v in self.rows]
        return {"ResultSet": {"Rows": [head, *body]}}


def test_run_query_waits_then_returns_rows_with_null_as_none():
    athena = FakeAthena(["RUNNING", "SUCCEEDED"], rows=["a", None])
    rows, stats = nf.run_query(athena, "select 1", sleep=lambda s: None)
    assert rows == [["a"], [None]] and stats["DataScannedInBytes"] == 10


def test_run_query_failure_and_timeout_raise():
    with pytest.raises(RuntimeError, match="FAILED: boom"):
        nf.run_query(FakeAthena(["FAILED"]), "x", sleep=lambda s: None)
    clock = iter(range(0, 1000, 100)).__next__
    with pytest.raises(RuntimeError, match="still RUNNING"):
        nf.run_query(FakeAthena(["RUNNING"]), "x", timeout=150, sleep=lambda s: None, clock=clock)


# ---- cd.yml: which pushes to main deploy -----------------------------------------------------
CD = yaml.safe_load((ROOT / ".github/workflows/cd.yml").read_text())
PUSH = CD[True]["push"]  # YAML reads the key `on` as True


def deploys(changed_files):
    """GitHub's paths-ignore: a push is skipped when EVERY changed file matches a pattern."""
    def ignored(path):
        return any(
            fnmatch.fnmatch(path, pat.replace("**", "*"))
            or (pat.endswith("/**") and path.startswith(pat[:-2]))
            for pat in PUSH["paths-ignore"]
        )
    return not all(ignored(f) for f in changed_files)


def test_cd_still_runs_on_main_and_by_hand():
    assert PUSH["branches"] == ["main"]
    assert "workflow_dispatch" in CD[True]
    assert "paths" not in PUSH  # paths-ignore only; never an allow-list


def test_cd_ignored_paths_are_exactly_the_agreed_list():
    assert set(PUSH["paths-ignore"]) == {
        "docs/**", "tests/**", "sql/flink/**", "scripts/**", "semantic/**", "agent/**", "eval/**",
        "prompts/text2sql*", "generator/**",
        "docker/kafka/**", "docker/flink/**", "**.md",
    }


@pytest.mark.parametrize("files", [
    ["docs/design.md"], ["README.md"], ["CLAUDE.md", "docs/numbers/p5.md"],
    ["tests/test_x.py", "scripts/nightly_funnel.py", "generator/cli.py"],
    ["sql/flink/funnel.sql"], ["docker/kafka/compose.yml", "docker/flink/Dockerfile"],
    ["infra/README.md"], ["semantic/fact_orders.yaml"],
    ["semantic/daily_revenue.yaml", "docs/text_to_sql.md", "tests/test_semantic.py"],
    ["agent/ask.py", "agent/guard.py", "eval/text2sql_eval.yaml", "eval/REVIEW.md"],
    ["prompts/text2sql_v1.txt", "tests/test_agent.py"],
])
def test_pushes_that_only_touch_ignored_paths_do_not_deploy(files):
    assert not deploys(files)


@pytest.mark.parametrize("files", [
    ["dbt/models/a.sql"], ["infra/stacks/search.py"], ["glue/bronze_load.py"],
    ["config/silver/a.json"],
    ["docs/design.md", "glue/bronze_load.py"],  # one deploying file is enough
    [".github/workflows/cd.yml"], ["docker/spark/Dockerfile"], ["sql/reports/nightly_funnel.sql"],
    ["airflow/dags/x.py"], ["lambdas/f.py"], ["pyproject.toml"],
    ["semantic/fact_orders.yaml", "glue/bronze_load.py"],  # one deploying file is enough
    ["prompts/enrich_v1.txt"],  # only prompts/text2sql* is skipped
])
def test_any_other_file_still_deploys(files):
    assert deploys(files)
