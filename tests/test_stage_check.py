"""scripts/stage_check.py with stubbed Glue and Athena clients: no AWS, no waiting."""

from __future__ import annotations

import sys
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
import stage_check as sc  # noqa: E402


def client_error(code):
    return ClientError({"Error": {"Code": code, "Message": "x"}}, "StartJobRun")


class Clock:
    def __init__(self):
        self.now = 0.0

    def sleep(self, seconds):
        self.now += seconds

    def __call__(self):
        return self.now


STARTED = datetime(2026, 12, 11, 5, 0, 7, 900000, tzinfo=UTC)
PASSING = [("RowCount > 0", "critical", "Passed", None)]


def result_set(rows):
    def cell(value):
        return {} if value is None else {"VarCharValue": value}

    return {"ResultSet": {"Rows": [{"Data": [cell(v) for v in row]} for row in rows]}}


def athena(count="5", state="SUCCEEDED", dq=PASSING):
    """Answers the _dq_results query with dq and the count query with count."""
    a = MagicMock()
    sql = {}

    def start(QueryString, WorkGroup):
        query_id = f"q{len(sql)}"
        sql[query_id] = QueryString
        return {"QueryExecutionId": query_id}

    def results(QueryExecutionId):
        if "_dq_results" in sql[QueryExecutionId]:
            return result_set([("rule", "level", "outcome", "detail"), *dq])
        return result_set([("_col0",), (count,)])

    a.start_query_execution.side_effect = start
    a.get_query_results.side_effect = results
    a.get_query_execution.return_value = {
        "QueryExecution": {"Status": {"State": state, "StateChangeReason": "boom"}}
    }
    return a


def queries(a):
    return [c.kwargs["QueryString"] for c in a.start_query_execution.call_args_list]


def glue(*states, start=None):
    g = MagicMock()
    g.start_job_run.side_effect = start or [{"JobRunId": "jr_1"}]
    g.get_job_run.side_effect = [
        {"JobRun": {"JobRunState": s, "ExecutionTime": 90, "ErrorMessage": "bad script",
                    "StartedOn": STARTED}}
        for s in states
    ]
    return g


@pytest.fixture(autouse=True)
def summary(tmp_path, monkeypatch):
    path = tmp_path / "summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(path))
    return path


def run(stage="gamma", g=None, a=None, clock=None, layer="bronze"):
    clock = clock or Clock()
    return sc.run_check(
        stage,
        "orders",
        g or glue("RUNNING", "SUCCEEDED"),
        a or athena(),
        layer=layer,
        sleep=clock.sleep,
        clock=clock,
    )


@pytest.mark.parametrize("stage", sc.STAGES)
def test_success_runs_the_stage_job_and_counts_the_stage_table(stage):
    g, a = glue("RUNNING", "SUCCEEDED"), athena("42")
    result = run(stage, g, a)
    g.start_job_run.assert_called_once_with(
        JobName=f"edp-{stage}-bronze-load", Arguments={"--source": "orders", "--stage": stage}
    )
    assert queries(a)[-1] == f"SELECT count(*) FROM edp_{stage}_bronze.orders"
    assert {c.kwargs["WorkGroup"] for c in a.start_query_execution.call_args_list} == {"primary"}
    assert result["rows"] == 42 and result["run_id"] == "jr_1"


def test_retries_the_start_while_a_run_is_in_progress():
    g = glue(
        "SUCCEEDED", start=[client_error("ConcurrentRunsExceededException"), {"JobRunId": "jr_2"}]
    )
    clock = Clock()
    assert run(g=g, clock=clock)["run_id"] == "jr_2"
    assert g.start_job_run.call_count == 2 and clock.now >= 60


def test_gives_up_after_the_last_retry():
    g = glue(start=[client_error("ConcurrentRunsExceededException")] * 10)
    with pytest.raises(sc.CheckFailed, match="could not start"):
        run(g=g)
    assert g.start_job_run.call_count == 10


def test_other_start_errors_are_not_retried():
    g = glue(start=[client_error("AccessDeniedException")])
    with pytest.raises(sc.CheckFailed, match="AccessDenied"):
        run(g=g)
    assert g.start_job_run.call_count == 1


@pytest.mark.parametrize("state", ["FAILED", "STOPPED", "ERROR", "TIMEOUT"])
def test_fails_unless_the_run_succeeded(state):
    a = athena()
    with pytest.raises(sc.CheckFailed, match=state):
        run(g=glue(state), a=a)
    assert len(queries(a)) == 1 and "_dq_results" in queries(a)[0]  # reported, not counted


def test_fails_if_the_run_never_finishes():
    g = MagicMock()
    g.start_job_run.return_value = {"JobRunId": "jr_1"}
    g.get_job_run.return_value = {"JobRun": {"JobRunState": "RUNNING"}}
    with pytest.raises(sc.CheckFailed, match="still RUNNING"):
        run(g=g)


@pytest.mark.parametrize("count", ["0", "-1"])
def test_fails_on_an_empty_table(count):
    with pytest.raises(sc.CheckFailed, match="rows"):
        run(a=athena(count))


def test_fails_when_the_athena_query_fails():
    with pytest.raises(sc.CheckFailed, match="FAILED: boom"):
        run(a=athena(state="FAILED"))


def test_main_exit_codes_and_summary(monkeypatch, capsys):
    monkeypatch.setattr(sc.boto3, "client", lambda *a, **k: MagicMock())
    monkeypatch.setattr(
        sc,
        "run_check",
        lambda *a, **k: {
            "stage": "beta",
            "job": "j",
            "run_id": "r",
            "seconds": 5,
            "table": "t",
            "rows": 3,
        },
    )
    assert sc.main(["--stage", "beta"]) == 0
    assert "OK: stage=beta" in capsys.readouterr().out

    def boom(*a, **k):
        raise sc.CheckFailed("nope")

    monkeypatch.setattr(sc, "run_check", boom)
    assert sc.main(["--stage", "beta"]) == 1
    assert "FAIL: nope" in capsys.readouterr().out


def test_stage_must_be_one_of_the_three():
    with pytest.raises(SystemExit):
        sc.main(["--stage", "dev"])


def test_silver_runs_the_silver_job_and_reads_that_runs_rows():
    g, a = glue("SUCCEEDED"), athena("7")
    result = run("gamma", g, a, layer="silver")
    g.start_job_run.assert_called_once_with(
        JobName="edp-gamma-silver-load", Arguments={"--table": "orders", "--stage": "gamma"}
    )
    dq, count = queries(a)
    assert "FROM edp_gamma_silver._dq_results" in dq and """WHERE "table" = 'orders'""" in dq
    assert "run_ts >= from_iso8601_timestamp('2026-12-11T05:00:07Z')" in dq
    assert count == "SELECT count(*) FROM edp_gamma_silver.orders"
    assert result["table"] == "edp_gamma_silver.orders"


def test_bronze_results_are_read_by_source():
    a = athena()
    run(a=a)
    assert "FROM edp_gamma_bronze._dq_results WHERE source = 'orders'" in queries(a)[0]


def test_warnings_are_listed_and_do_not_fail(summary):
    dq = [*PASSING, ("Freshness <= 26h", "warning", "Failed", "last load 77.9 h ago")]
    assert run(a=athena(dq=dq))["rows"] == 5
    text = summary.read_text()
    assert "2 rules, 0 critical failed, 1 warnings." in text
    assert "| rule | level | outcome | detail |" in text
    assert "| Freshness <= 26h | warning | Failed | last load 77.9 h ago |" in text
    assert "| RowCount > 0 | critical | Passed |  |" in text


def test_a_critical_failure_fails_even_if_the_job_succeeded(summary):
    a = athena(dq=[("IsUnique", "critical", "Failed", "a|b")])
    with pytest.raises(sc.CheckFailed, match="critical data quality failure: IsUnique"):
        run(a=a)
    assert "a\\|b" in summary.read_text()  # a pipe must not split the table
    assert len(queries(a)) == 1


def test_a_failed_job_still_writes_its_results(summary):
    a = athena(dq=[("AllowedValues", "critical", "Failed", "x")])
    with pytest.raises(sc.CheckFailed, match="ended FAILED: bad script . critical: AllowedValues"):
        run(g=glue("FAILED"), a=a, layer="silver")
    assert "(FAILED)" in summary.read_text() and "AllowedValues" in summary.read_text()


def test_a_run_without_results_fails(summary):
    with pytest.raises(sc.CheckFailed, match="wrote no data quality results"):
        run(a=athena(dq=[]))
    assert "No data quality results" in summary.read_text()


def test_unreadable_results_do_not_hide_the_job_failure(summary):
    with pytest.raises(sc.CheckFailed, match="ended FAILED"):
        run(g=glue("FAILED"), a=athena(state="FAILED"))
    assert "could not be read" in summary.read_text()


def test_critical_means_a_critical_rule_that_did_not_pass():
    rows = [("a", "critical", "Passed", None), ("b", "warning", "Failed", None),
            ("c", "critical", "Failed", None), ("d", "critical", None, None)]
    assert [r[0] for r in sc.critical_failures(rows)] == ["c", "d"]


def test_without_a_summary_file_the_table_is_printed(monkeypatch, capsys):
    monkeypatch.delenv("GITHUB_STEP_SUMMARY")
    run()
    assert "| RowCount > 0 | critical | Passed |" in capsys.readouterr().out


def test_main_passes_the_layer(monkeypatch):
    monkeypatch.setattr(sc.boto3, "client", lambda *a, **k: MagicMock())
    check = MagicMock(side_effect=sc.CheckFailed("nope"))
    monkeypatch.setattr(sc, "run_check", check)
    sc.main(["--stage", "gamma", "--layer", "silver"])
    assert check.call_args.kwargs["layer"] == "silver"


def test_bronze_table_follows_the_source_config():
    assert sc.bronze_table("orders") == "orders"  # has a table of that name (and order_items)
    assert sc.bronze_table("returns") == "returns_refunds"  # the source's only table
    assert sc.bronze_table("catalog") == "products"
    assert sc.bronze_table("no_such_source") == "no_such_source"


def test_the_count_uses_the_given_table(monkeypatch):
    seen = []
    monkeypatch.setattr(
        sc, "count_rows", lambda athena, db, table, **kw: seen.append((db, table)) or 5
    )
    result = sc.run_check(
        "gamma", "returns", glue("SUCCEEDED"), athena(), table="returns_refunds",
        sleep=Clock().sleep, clock=Clock(),
    )
    assert seen == [("edp_gamma_bronze", "returns_refunds")]
    assert result["table"] == "edp_gamma_bronze.returns_refunds"


def test_main_resolves_the_bronze_table(monkeypatch):
    monkeypatch.setattr(sc.boto3, "client", lambda *a, **k: MagicMock())
    check = MagicMock(side_effect=sc.CheckFailed("nope"))
    monkeypatch.setattr(sc, "run_check", check)
    sc.main(["--stage", "beta", "--source", "returns"])
    assert check.call_args.kwargs["table"] == "returns_refunds"
    sc.main(["--stage", "beta", "--layer", "silver", "--source", "returns_refunds"])
    assert check.call_args.kwargs["table"] is None
