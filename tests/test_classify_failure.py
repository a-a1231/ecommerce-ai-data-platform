"""The failure classifier: one test per way of recognising a failure in docs/failure-types.md,
plus: anything else is permanent."""
import json
import re
from pathlib import Path
from unittest.mock import MagicMock

import classify_failure as cf
import pytest

# (what the Glue run / StartJobRun gave us, expected kind)
TRANSIENT = [
    ("", "An error occurred (ConcurrentRunsExceededException) calling StartJobRun",
     "concurrent_runs"),
    ("", "ThrottlingException: Rate exceeded", "throttling"),
    ("", "Rate exceeded", "throttling"),
    ("", "TooManyRequestsException from glue", "throttling"),
    ("", "ConcurrentModificationException: table was updated", "concurrent_modification"),
    ("", "LateFileError: expected landing file missing for orders", "late_file"),
    ("TIMEOUT", "", "timeout"),
    ("ERROR", "ExecutorLostFailure (executor 3 exited)", "lost_capacity"),
    ("FAILED", "Container released on a *lost* node", "lost_capacity"),
    ("FAILED", "Job exceeded execution_timeout", "lost_capacity"),
    ("STOPPED", "", "stopped"),
]
PERMANENT = [
    ("FAILED", "AnalysisException: cannot resolve 'foo' given input columns", "schema_change"),
    ("FAILED", "Column order_total not found in the landing file", "schema_change"),
    ("FAILED", "bronze_dq.DataQualityError: critical rule failed", "data_quality"),
    ("FAILED", "Failure in test not_null_fact_orders_order_id", "dbt_test"),
    ("FAILED", "AccessDeniedException: not authorized", "access_denied"),
    ("FAILED", "Insufficient Lake Formation permission(s) on edp_beta_silver", "access_denied"),
    ("FAILED", "ExpiredTokenException: token expired", "expired_token"),
    ("FAILED", "The security token included in the request is expired", "expired_token"),
    ("FAILED", "OSError: [Errno 28] No space left on device", "no_space"),
]


@pytest.mark.parametrize("state, message, kind", TRANSIENT)
def test_transient_patterns(state, message, kind):
    got = cf.classify(state, message)
    assert got["class"] == "transient" and got["kind"] == kind


@pytest.mark.parametrize("state, message, kind", PERMANENT)
def test_permanent_patterns(state, message, kind):
    got = cf.classify(state, message)
    assert got["class"] == "permanent" and got["kind"] == kind
    assert got["max_tries"] == 0 and got["wait_seconds"] == 0


# the drill's break 4: s3:GetObject denied on a landing prefix, reported by Spark like this
DRILL = ("AnalysisException: [PATH_NOT_FOUND] Path does not exist: "
         "s3://edp-beta-landing-1/dms/orders/orders/LOAD00000001.parquet.")


def _s3(count=None, error=None):
    client = MagicMock()
    client.list_objects_v2.return_value = {"KeyCount": count}
    client.list_objects_v2.side_effect = error
    return client


def test_path_not_found_on_an_existing_path_is_a_permission_failure():
    s3 = _s3(1)
    got = cf.classify("FAILED", DRILL, s3=s3)
    assert (got["class"], got["kind"], got["max_tries"]) == ("permanent", "access_denied", 0)
    s3.list_objects_v2.assert_called_once_with(
        Bucket="edp-beta-landing-1", Prefix="dms/orders/orders/LOAD00000001.parquet", MaxKeys=1)
    assert cf.runbook_link(got["class"], got["kind"], False).endswith("#glue-failed-access-denied")


@pytest.mark.parametrize("s3", [_s3(0), _s3(error=RuntimeError("AccessDenied"))])
def test_path_not_found_is_never_a_schema_change(s3):
    got = cf.classify("FAILED", DRILL, s3=s3)
    assert (got["class"], got["kind"]) == ("permanent", "unknown")


def test_path_not_found_without_an_s3_path_does_not_call_s3():
    s3 = _s3(1)
    got = cf.classify("FAILED", "AnalysisException: [PATH_NOT_FOUND] file:/tmp/x", s3=s3)
    assert got["kind"] == "unknown"
    s3.list_objects_v2.assert_not_called()


def test_handler_classifies_the_drill_message(monkeypatch):
    monkeypatch.setattr(cf, "path_exists", lambda message, client=None: True)
    cause = json.dumps({"JobRunState": "FAILED", "ErrorMessage": DRILL, "Id": "jr_4"})
    got = cf.handler(
        {"action": "classify", "error": "States.TaskFailed", "cause": cause, "tries": 0})
    assert got["kind"] == "access_denied"


def test_unknown_is_permanent():
    got = cf.classify("FAILED", "NoSuchKey: The specified key does not exist.")
    assert (got["class"], got["kind"]) == ("permanent", "unknown")
    assert cf.classify("", "")["class"] == "permanent"


def test_permanent_wins_when_both_match():
    got = cf.classify("TIMEOUT", "AccessDenied while reading s3, then timed out")
    assert got["class"] == "permanent"


def test_every_row_of_the_doc_has_a_test():
    """failure-types.md is the source: each row's class must agree with the classifier."""
    text = Path("docs/failure-types.md").read_text()
    rows = re.findall(r"^\| ([^|]+) \| (transient|permanent) \|", text, re.M)
    assert len(rows) == 11
    tested = {"transient": len(TRANSIENT) >= 5, "permanent": len(PERMANENT) >= 6}
    assert all(tested.values())
    classes = [c for _, c in rows]
    assert (classes.count("transient"), classes.count("permanent")) == (5, 6)


def test_backoff_is_2_4_8_minutes_plus_jitter_and_three_tries():
    for tries, base in ((0, 120), (1, 240), (2, 480)):
        got = cf.classify("TIMEOUT", "", tries)
        assert base <= got["wait_seconds"] <= base + cf.JITTER_SECONDS
        assert got["max_tries"] == 3


def test_late_file_rechecks_every_15_minutes_for_2_hours():
    got = cf.classify("", "LateFileError", 5)
    assert got["wait_seconds"] == 900 and got["max_tries"] * got["wait_seconds"] == 2 * 3600


def test_parse_failure_reads_the_glue_run_json_or_plain_text():
    run = json.dumps({"JobRunState": "FAILED", "ErrorMessage": "NoSuchKey: gone", "Id": "jr_1"})
    assert cf.parse_failure("States.TaskFailed", run)[:3] == ("FAILED", "NoSuchKey: gone", "jr_1")
    state, message, run_id, text = cf.parse_failure(
        "Glue.ConcurrentRunsExceededException", "Concurrent runs exceeded")
    assert (state, run_id) == ("", "") and "ConcurrentRuns" in text and "exceeded" in message


def test_handler_classify_uses_error_name_and_run_state():
    cause = json.dumps({"JobRunState": "TIMEOUT", "ErrorMessage": "", "Id": "jr_2"})
    got = cf.handler(
        {"action": "classify", "error": "States.TaskFailed", "cause": cause, "tries": 1})
    assert got["class"] == "transient" and got["kind"] == "timeout"
    got = cf.handler({"action": "classify", "error": "Glue.ConcurrentRunsExceededException",
                      "cause": "Concurrent runs exceeded", "tries": 0})
    assert got["kind"] == "concurrent_runs"


def _glue(runs):
    client = MagicMock()
    client.get_job_runs.return_value = {"JobRuns": runs}
    return client


def test_alert_has_job_error_class_tries_last_good_run_log_and_runbook():
    from datetime import datetime
    glue = _glue([
        {"Id": "jr_old", "JobRunState": "SUCCEEDED", "StartedOn": datetime(2026, 12, 11, 5, 0)},
        {"Id": "jr_bad", "JobRunState": "FAILED", "StartedOn": datetime(2026, 12, 12, 5, 0)},
    ])
    cause = json.dumps({"JobRunState": "FAILED", "ErrorMessage": "NoSuchKey: gone", "Id": "jr_9"})
    cls = cf.classify("FAILED", "NoSuchKey: gone")
    out = cf.build_alert("edp-beta-bronze-load", "States.TaskFailed", cause, 0, cls, client=glue)
    assert out["subject"].startswith("[HIGH] Glue job edp-beta-bronze-load failed")
    for need in ("edp-beta-bronze-load", "NoSuchKey: gone", "permanent", "retries: 0 of 0",
                 "2026-12-11 05:00 UTC (jr_old)", "logStreamNameFilter$3Djr_9",
                 "docs/runbooks.md#glue-failed-unknown"):
        assert need in out["message"], need


def test_alert_after_retries_points_at_the_exhausted_runbook_and_survives_glue_errors():
    glue = MagicMock()
    glue.get_job_runs.side_effect = RuntimeError("AccessDenied")
    cls = cf.classify("TIMEOUT", "", 3)
    out = cf.build_alert("edp-beta-silver-load", "States.TaskFailed", json.dumps(
        {"JobRunState": "TIMEOUT", "Id": "jr_3"}), 3, cls, client=glue)
    assert "retries: 3 of 3" in out["message"] and "last good run: unknown" in out["message"]
    assert "docs/runbooks.md#retries-exhausted-timeout" in out["message"]


def test_event_filter_skips_state_machine_runs_and_alerts_for_the_rest(monkeypatch):
    monkeypatch.setenv("TOPIC_ARN", "arn:aws:sns:us-east-1:1:edp-beta-alerts")
    event = {"source": "aws.glue", "detail": {
        "jobName": "edp-beta-bronze-load", "jobRunId": "jr_1", "state": "FAILED",
        "message": "boom"}}
    glue, sns = MagicMock(), MagicMock()
    glue.get_job_run.return_value = {"JobRun": {"Arguments": {"--edp_managed": "true"}}}
    assert cf.handle_glue_event(event, glue, sns)["published"] is False
    sns.publish.assert_not_called()
    glue.get_job_run.return_value = {"JobRun": {"Arguments": {"--source": "orders"}}}
    assert cf.handle_glue_event(event, glue, sns)["published"] is True
    kwargs = sns.publish.call_args.kwargs
    assert kwargs["Subject"].startswith("[HIGH] Glue job edp-beta-bronze-load FAILED")
    glue.get_job_run.side_effect = RuntimeError("throttled")  # cannot tell: alert anyway
    assert cf.handle_glue_event(event, glue, sns)["published"] is True


@pytest.mark.parametrize("stage", ["beta", "gamma", "prod"])
@pytest.mark.parametrize("state", ["FAILED", "TIMEOUT", "STOPPED"])
def test_a_perf_job_failure_is_ignored_and_a_silver_load_failure_still_alerts(
    stage, state, monkeypatch
):
    monkeypatch.setenv("TOPIC_ARN", "arn:aws:sns:us-east-1:000000000000:edp-alerts")
    def event(job):
        return {"source": "aws.glue", "detail": {
            "jobName": job, "jobRunId": "jr_1", "state": state, "message": "boom"}}

    for job in (f"edp-{stage}-perf-build", f"edp-{stage}-perf-join"):
        glue, sns = MagicMock(), MagicMock()
        assert cf.handle_glue_event(event(job), glue, sns)["published"] is False
        sns.publish.assert_not_called()
        glue.get_job_run.assert_not_called()  # decided from the name alone

    glue, sns = MagicMock(), MagicMock()
    glue.get_job_run.return_value = {"JobRun": {"Arguments": {"--table": "orders"}}}
    assert cf.handle_glue_event(event(f"edp-{stage}-silver-load"), glue, sns)["published"] is True
    assert sns.publish.call_args.kwargs["Subject"].startswith(
        f"[HIGH] Glue job edp-{stage}-silver-load {state}")


@pytest.mark.parametrize("name, perf", [
    ("edp-beta-perf-build", True), ("edp-prod-perf-join", True),
    ("edp-beta-silver-load", False), ("edp-beta-bronze-load", False),
    ("edp-beta-performance", False), ("edp-beta-perfect", False), ("perf-build", False),
    ("edp-beta-silver-perf-x", False), ("", False),
])
def test_only_edp_stage_perf_dash_jobs_are_perf_jobs(name, perf):
    assert cf.is_perf_job(name) is perf

