"""scripts/stage_check.py with stubbed Glue and Athena clients: no AWS, no waiting."""

from __future__ import annotations

import sys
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


def athena(count="5", state="SUCCEEDED"):
    a = MagicMock()
    a.start_query_execution.return_value = {"QueryExecutionId": "q1"}
    a.get_query_execution.return_value = {
        "QueryExecution": {"Status": {"State": state, "StateChangeReason": "boom"}}
    }
    a.get_query_results.return_value = {
        "ResultSet": {
            "Rows": [{"Data": [{"VarCharValue": "_col0"}]}, {"Data": [{"VarCharValue": count}]}]
        }
    }
    return a


def glue(*states, start=None):
    g = MagicMock()
    g.start_job_run.side_effect = start or [{"JobRunId": "jr_1"}]
    g.get_job_run.side_effect = [
        {"JobRun": {"JobRunState": s, "ExecutionTime": 90, "ErrorMessage": "bad script"}}
        for s in states
    ]
    return g


def run(stage="gamma", g=None, a=None, clock=None):
    clock = clock or Clock()
    return sc.run_check(
        stage,
        "orders",
        g or glue("RUNNING", "SUCCEEDED"),
        a or athena(),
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
    a.start_query_execution.assert_called_once_with(
        QueryString=f"SELECT count(*) FROM edp_{stage}_bronze.orders", WorkGroup="primary"
    )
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
    a.start_query_execution.assert_not_called()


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
