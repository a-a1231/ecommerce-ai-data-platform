"""The nightly loads wait for their Step Functions execution by polling (Airflow's deferrable wait
cannot read the laptop's aws login session). Airflow is not installed locally, so the operator is
read as text and the polling function is run."""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, "airflow/dags")
import edp_sfn_wait as w  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
GLUE_RUN = (ROOT / "airflow/dags/edp_glue_run.py").read_text()
ARN = "arn:aws:states:us-east-1:1:execution:edp-beta-glue-run:x"


def describe_in_order(*runs):
    seen = iter(runs)
    return lambda executionArn: next(seen)


def test_it_polls_until_the_execution_succeeds():
    sleeps = []
    describe = describe_in_order(
        {"status": "RUNNING"}, {"status": "RUNNING"}, {"status": "SUCCEEDED"})
    assert w.wait_for_execution(describe, ARN, 30, 10, sleep=sleeps.append) == ARN
    assert sleeps == [30, 30]


@pytest.mark.parametrize("status", ["FAILED", "TIMED_OUT", "ABORTED"])
def test_a_failed_execution_fails_the_task_with_its_error(status):
    describe = describe_in_order(
        {"status": status, "error": "GlueJobFailed", "cause": "alert sent"})
    with pytest.raises(RuntimeError, match=f"{status}: GlueJobFailed alert sent"):
        w.wait_for_execution(describe, ARN, 30, 10, sleep=lambda s: None)


def test_it_gives_up_after_max_attempts_and_does_not_sleep_after_the_last_poll():
    sleeps = []
    with pytest.raises(RuntimeError, match="still RUNNING after 3 polls"):
        w.wait_for_execution(lambda executionArn: {"status": "RUNNING"}, ARN, 30, 3,
                             sleep=sleeps.append)
    assert sleeps == [30, 30]


def test_the_operator_is_not_deferrable_and_waits_with_the_polling_function():
    assert "deferrable=False" in GLUE_RUN and "deferrable=True" not in GLUE_RUN
    assert "class GlueRunOperator(StepFunctionStartExecutionOperator)" in GLUE_RUN
    assert "wait_for_execution(" in GLUE_RUN and "describe_execution" in GLUE_RUN
    assert "retries=0" in GLUE_RUN  # retries stay in the state machine
    assert "MWAA the deferrable operator works" in GLUE_RUN
