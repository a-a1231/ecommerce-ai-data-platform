"""agent/athena.py (fake client, timeout path included) and agent/log.py (Day 13, Task 5)."""
from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from agent import athena, log


class Clock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t

    def sleep(self, s):
        self.t += s


class FakeAthena:
    def __init__(self, states=("RUNNING", "SUCCEEDED"), rows=None, scanned=1234, reason=""):
        self.states, self.calls, self.stopped = list(states), [], []
        self.rows, self.scanned, self.reason, self.polls = rows or [], scanned, reason, 0

    def start_query_execution(self, **kw):
        self.calls.append(kw)
        return {"QueryExecutionId": "q1"}

    def get_query_execution(self, QueryExecutionId):
        state = self.states[min(self.polls, len(self.states) - 1)]
        self.polls += 1
        status = {"State": state, **({"StateChangeReason": self.reason} if self.reason else {})}
        return {"QueryExecution": {"Status": status,
                                   "Statistics": {"DataScannedInBytes": self.scanned}}}

    def stop_query_execution(self, QueryExecutionId):
        self.stopped.append(QueryExecutionId)

    def get_query_results(self, QueryExecutionId, MaxResults, NextToken=None):
        header = {"Data": [{"VarCharValue": "a"}, {"VarCharValue": "b"}]}
        body = [{"Data": [{"VarCharValue": str(i)}, {}]} for i in self.rows]
        return {"ResultSet": {"ResultSetMetadata": {"ColumnInfo": [{"Name": "a"}, {"Name": "b"}]},
                              "Rows": [header, *body]}}


def go(fake, **kw):
    clock = Clock()
    return athena.run("SELECT 1", athena=fake, sleep=clock.sleep, clock=clock, **kw)


def test_ok_returns_rows_columns_bytes_and_latency_in_the_agent_workgroup():
    fake = FakeAthena(rows=[1, 2])
    result = go(fake)
    assert result.status == "ok" and result.columns == ["a", "b"]
    assert result.rows == [["1", None], ["2", None]]
    assert result.bytes_scanned == 1234 and result.latency_ms == 500  # one poll of 0.5 s
    call = fake.calls[0]
    assert call["WorkGroup"] == "edp-beta-agent"
    assert call["QueryExecutionContext"] == {"Database": "edp_beta_agent_views"}


def test_a_query_past_30_seconds_is_stopped_and_reported_as_timeout():
    fake = FakeAthena(states=("RUNNING",))
    result = go(fake)
    assert result.status == "timeout" and fake.stopped == ["q1"]
    assert result.latency_ms >= 30_000 and "30" in result.error
    assert result.rows == []


def test_the_timeout_can_be_changed():
    fake = FakeAthena(states=("QUEUED",))
    assert go(fake, timeout=2).latency_ms < 3000


def test_a_failed_query_is_an_error_with_athenas_reason_and_the_bytes_it_scanned():
    fake = FakeAthena(states=("FAILED",), reason="Query exhausted resources: bytes scanned limit")
    result = go(fake)
    assert result.status == "error" and "bytes scanned limit" in result.error
    assert result.bytes_scanned == 1234


def test_a_cancelled_query_is_an_error():
    assert go(FakeAthena(states=("CANCELLED",))).status == "error"


def test_a_refused_start_is_an_error_not_an_exception():
    class Denied(FakeAthena):
        def start_query_execution(self, **kw):
            raise RuntimeError("AccessDeniedException: not authorized")

    result = go(Denied())
    assert result.status == "error" and "AccessDenied" in result.error


def test_no_rows_is_still_ok_the_caller_decides_what_empty_means():
    result = go(FakeAthena(rows=[]))
    assert result.status == "ok" and result.rows == []


# ---------- the log ----------
def rec(**kw):
    base = dict(question="q?", status="ok", ts=datetime(2026, 12, 18, 23, 59, 59, tzinfo=UTC))
    return log.record(**{**base, **kw})


def test_the_record_has_exactly_the_agreed_fields_in_order_and_no_result_rows():
    r = rec()
    assert log.FIELDS == (
        "ts", "question", "retrieved_tables", "sql_generated", "sql_final", "guard_ok",
        "guard_reason", "status", "rows_returned", "truncated", "bytes_scanned",
        "latency_llm_ms", "latency_athena_ms", "model_id", "prompt_version", "error")
    assert tuple(r) == log.FIELDS + log.EXTRA_FIELDS and log.EXTRA_FIELDS == (
        "attempt", "answer_model_id", "input_tokens", "output_tokens", "out_of_scope",
        "source")
    assert not {"rows", "result", "results", "columns"} & set(r)
    with pytest.raises(TypeError):
        log.record(question="q", status="ok", rows=[[1]])


@pytest.mark.parametrize("status", log.STATUSES)
def test_the_five_statuses_are_accepted(status):
    assert rec(status=status)["status"] == status


def test_an_unknown_status_is_refused():
    with pytest.raises(ValueError):
        rec(status="success")


class FakeS3:
    def __init__(self):
        self.puts = []

    def put_object(self, **kw):
        self.puts.append(kw)


def test_write_puts_one_json_line_under_the_date_partition_of_the_gold_bucket():
    s3 = FakeS3()
    key = log.write(rec(retrieved_tables=["daily_revenue"], bytes_scanned=7), s3)
    (put,) = s3.puts
    assert put["Bucket"] == "edp-beta-gold-496744632397" and put["Key"] == key
    assert key.startswith("agent_logs/date=2026-12-18/") and key.endswith(".json")
    body = put["Body"].decode()
    assert body.endswith("\n") and body.count("\n") == 1
    parsed = json.loads(body)
    assert parsed["retrieved_tables"] == ["daily_revenue"] and parsed["bytes_scanned"] == 7
    assert parsed["ts"] == "2026-12-18T23:59:59.000+00:00"


def test_the_partition_is_the_utc_day_of_ts_whatever_the_zone():
    from datetime import timedelta, timezone

    ny = timezone(timedelta(hours=-5))
    r = rec(ts=datetime(2026, 12, 18, 21, 0, tzinfo=ny))  # 02:00 UTC the next day
    assert log.key_for(r).startswith("agent_logs/date=2026-12-19/")


def test_write_refuses_a_record_with_an_extra_key():
    r = {**rec(), "rows": [["secret"]]}
    with pytest.raises(ValueError):
        log.write(r, FakeS3())


def test_keys_are_unique_per_question():
    r = rec()
    assert log.key_for(r) != log.key_for(r)
