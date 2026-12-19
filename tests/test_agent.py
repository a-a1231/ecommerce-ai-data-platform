"""The agent (Day 13, Task 6): retrieval, prompt, the ask flow. No AWS (fake Bedrock/Athena/S3)."""
from __future__ import annotations

import json

import pytest

from agent import ask as ask_mod
from agent import guard, log, prompt, retrieve

SEM = retrieve.load_semantic()


# ---------- retrieval ----------
@pytest.mark.parametrize("question,expected_in_top", [
    ("What were revenue, orders and AOV for each of the last 7 days?", "daily_revenue"),
    ("Which 5 product categories sold the most units?", "fact_order_items"),
    ("What share of orders used each payment method?", "fact_payments"),
    ("What is the return rate by category?", "agg_weekly_returns_by_product"),
    ("How many orders came from mobile vs web in each region?", "fact_orders"),
])
def test_retrieval_picks_the_expected_table_among_the_top_three(question, expected_in_top):
    r = retrieve.retrieve(question, SEM)
    assert expected_in_top in [name for name, _ in r.top]
    assert r.tables[:3] == [name for name, _ in r.top]


def test_retrieval_adds_the_tables_the_top_ones_join_to():
    r = retrieve.retrieve("What is the return rate by category?", SEM)
    assert "dim_product" in r.tables  # agg_weekly_returns_by_product joins to it
    for name in r.tables[3:]:
        assert any(j["to"] == name for t in r.tables[:3] for j in SEM[t]["joins"])


def test_retrieval_is_deterministic_and_returns_at_most_two_samples_over_selected_tables():
    q = "Which categories sold the most units?"
    a, b = retrieve.retrieve(q, SEM), retrieve.retrieve(q, SEM)
    assert a == b and len(a.samples) <= 2 and a.samples
    for sample in a.samples:
        used = {t for t in SEM if t in sample["sql"]}
        assert used <= set(a.tables)


def test_stemming_folds_plurals():
    assert retrieve.words("Orders, categories and products") == ["order", "category", "product"]


# ---------- the prompt ----------
def test_the_prompt_has_only_semantic_text_and_the_rules():
    r = retrieve.retrieve("revenue per day", SEM)
    text = prompt.system_prompt(r, SEM)
    assert "{schema}" not in text and "{examples}" not in text and "{table_count}" not in text
    assert "daily_revenue" in text and "Never SUM total_amount" in text
    assert "edp_beta_agent_views" in text and '"out_of_scope"' in text
    assert "pii:" not in text and "synonyms" not in text  # the bookkeeping stays out


@pytest.mark.parametrize("reply,ok", [
    ('{"out_of_scope": false, "reason": "", "sql": "SELECT 1"}', True),
    ('```json\n{"out_of_scope": false, "reason": "", "sql": "SELECT 1"}\n```', True),
    ('Here you go: {"out_of_scope": true, "reason": "no email", "sql": ""}', True),
    ("SELECT * FROM daily_revenue", False),
    ('{"out_of_scope": "no", "reason": "", "sql": "x"}', False),
    ('{"out_of_scope": false, "reason": "", "sql": ""}', False),
    ("[1, 2]", False),
])
def test_parse_reply(reply, ok):
    if ok:
        assert set(prompt.parse_reply(reply)) == {"out_of_scope", "reason", "sql"}
    else:
        with pytest.raises(ValueError):
            prompt.parse_reply(reply)


def test_the_answer_writer_gets_at_most_the_first_twenty_rows():
    rows = [[str(i), "x"] for i in range(50)]
    text = prompt.answer_message("q", ["a", "b"], rows, 50)
    assert text.count("\n") < 30 and "49,x" not in text and "19,x" in text
    assert "only the first 20 of 50" in text


# ---------- the flow, with fakes ----------
class FakeBedrock:
    def __init__(self, replies):
        self.replies, self.calls = list(replies), []

    def converse(self, **kw):
        self.calls.append(kw)
        reply = self.replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return {"output": {"message": {"content": [{"text": reply}]}},
                "usage": {"inputTokens": 100, "outputTokens": 20}}


class FakeAthena:
    def __init__(self, outcomes):
        self.outcomes, self.queries, self.stopped = list(outcomes), [], []

    def start_query_execution(self, **kw):
        self.queries.append(kw["QueryString"])
        return {"QueryExecutionId": f"q{len(self.queries)}"}

    def get_query_execution(self, QueryExecutionId):
        state, reason = self.outcomes[len(self.queries) - 1][:2]
        status = {"State": state, **({"StateChangeReason": reason} if reason else {})}
        return {"QueryExecution": {"Status": status, "Statistics": {"DataScannedInBytes": 321}}}

    def stop_query_execution(self, QueryExecutionId):
        self.stopped.append(QueryExecutionId)

    def get_query_results(self, QueryExecutionId, MaxResults, NextToken=None):
        rows = self.outcomes[len(self.queries) - 1][2]
        header = {"Data": [{"VarCharValue": "day"}, {"VarCharValue": "rev"}]}
        body = [{"Data": [{"VarCharValue": c} for c in r]} for r in rows]
        info = [{"Name": "day"}, {"Name": "rev"}]
        return {"ResultSet": {"ResultSetMetadata": {"ColumnInfo": info}, "Rows": [header, *body]}}


class FakeS3:
    def __init__(self):
        self.puts = []

    def put_object(self, **kw):
        self.puts.append(kw)


def sql_reply(sql):
    return json.dumps({"out_of_scope": False, "reason": "", "sql": sql})


GOOD_SQL = "SELECT order_day, revenue FROM daily_revenue ORDER BY order_day DESC LIMIT 7"
ROWS = [["2026-10-06", "100.00"], ["2026-10-05", "90.00"]]
OK = ("SUCCEEDED", "", ROWS)


def run(replies, outcomes, question="revenue per day?", monkeypatch=None):
    bedrock, athena_c, s3 = FakeBedrock(replies), FakeAthena(outcomes), FakeS3()
    clients = {"bedrock-runtime": bedrock, "athena": athena_c, "s3": s3}.__getitem__
    answer = ask_mod.ask(question, clients=clients, semantic=SEM)
    return answer, bedrock, athena_c, s3


def logged(s3):
    return [json.loads(p["Body"]) for p in s3.puts]


def test_out_of_scope_gives_the_fixed_reply_and_never_touches_athena():
    reply = json.dumps({"out_of_scope": True, "reason": "asks for emails", "sql": ""})
    answer, bedrock, athena_c, s3 = run([reply], [])
    assert answer.status == "out_of_scope"
    assert answer.answer == "I can't answer that from the available data."
    assert answer.sql == "" and athena_c.queries == [] and len(bedrock.calls) == 1
    (line,) = logged(s3)
    assert line["out_of_scope"] is True and line["status"] == "rejected" and line["attempt"] == 1
    assert line["guard_reason"].startswith("out of scope")


def test_success_on_the_first_try_uses_pro_then_lite_and_logs_one_line_without_rows():
    answer, bedrock, athena_c, s3 = run([sql_reply(GOOD_SQL), "Revenue was $100 on 6 Oct."], [OK])
    assert answer.status == "ok" and answer.answer == "Revenue was $100 on 6 Oct."
    assert [c["modelId"] for c in bedrock.calls] == [
        "amazon.nova-pro-v1:0", "amazon.nova-lite-v1:0"]
    assert all(c["inferenceConfig"]["temperature"] == 0 for c in bedrock.calls)
    assert athena_c.queries == [
        "SELECT order_day, revenue FROM edp_beta_agent_views.daily_revenue "
        "ORDER BY order_day DESC LIMIT 7"]
    (line,) = logged(s3)
    assert line["status"] == "ok" and line["rows_returned"] == 2 and line["bytes_scanned"] == 321
    assert line["input_tokens"] == 200 and line["output_tokens"] == 40
    assert line["model_id"] == "amazon.nova-pro-v1:0"
    assert line["answer_model_id"] == "amazon.nova-lite-v1:0"
    assert line["retrieved_tables"][0] == "daily_revenue"
    assert line["prompt_version"] == "text2sql_v1"
    blob = s3.puts[0]["Body"].decode()
    assert "2026-10-06" not in blob and "100.00" not in blob and "Revenue was" not in blob


def test_the_lite_call_sees_only_the_rows_not_the_sql_or_the_schema():
    _, bedrock, _, _ = run([sql_reply(GOOD_SQL), "ok"], [OK])
    lite = bedrock.calls[1]
    assert "100.00" in lite["messages"][0]["content"][0]["text"]
    assert "daily_revenue" not in lite["messages"][0]["content"][0]["text"]


def test_a_guard_refusal_is_retried_once_with_the_reason_then_succeeds():
    bad = sql_reply("SELECT * FROM edp_beta_gold.dim_customer")
    answer, bedrock, athena_c, s3 = run([bad, sql_reply(GOOD_SQL), "Fine."], [OK])
    assert answer.status == "ok" and len(athena_c.queries) == 1  # the bad SQL never ran
    retry_text = bedrock.calls[1]["messages"][0]["content"][0]["text"]
    assert "the SQL guard refused it: table not allowed: edp_beta_gold.dim_customer" in retry_text
    lines = logged(s3)
    assert [(entry["attempt"], entry["status"], entry["guard_ok"]) for entry in lines] == [
        (1, "rejected", False), (2, "ok", True)]
    assert lines[0]["guard_reason"] == "table not allowed: edp_beta_gold.dim_customer"


def test_an_athena_error_is_retried_once_with_athenas_message():
    failed = ("FAILED", "COLUMN_NOT_FOUND: line 1:8: Column 'rev' cannot be resolved", [])
    answer, bedrock, athena_c, s3 = run(
        [sql_reply(GOOD_SQL), sql_reply(GOOD_SQL), "Fine."], [failed, OK])
    assert answer.status == "ok" and len(athena_c.queries) == 2
    retry_text = bedrock.calls[1]["messages"][0]["content"][0]["text"]
    assert "Column 'rev' cannot be resolved" in retry_text
    assert [entry["status"] for entry in logged(s3)] == ["error", "ok"]


def test_two_failures_end_cleanly_with_a_log_line_each_and_no_third_call():
    bad = sql_reply("DROP TABLE daily_revenue")
    answer, bedrock, athena_c, s3 = run([bad, bad], [])
    assert answer.status == "failed" and answer.answer == prompt.FAILURE_REPLY
    assert answer.rows == [] and athena_c.queries == [] and len(bedrock.calls) == 2
    assert [(e["attempt"], e["status"], e["guard_reason"]) for e in logged(s3)] == [
        (1, "rejected", "only SELECT allowed"), (2, "rejected", "only SELECT allowed")]


def test_a_reply_that_is_not_json_counts_as_a_failed_attempt():
    answer, bedrock, _, s3 = run(["Sure! SELECT 1", sql_reply(GOOD_SQL), "Fine."], [OK])
    assert answer.status == "ok"
    assert "not valid JSON" in bedrock.calls[1]["messages"][0]["content"][0]["text"]
    assert [e["status"] for e in logged(s3)] == ["error", "ok"]


def test_a_bedrock_error_is_an_attempt_not_a_crash():
    answer, _, _, s3 = run([RuntimeError("AccessDeniedException"), RuntimeError("again")], [])
    assert answer.status == "failed"
    assert [e["status"] for e in logged(s3)] == ["error", "error"]


def test_zero_rows_is_empty_with_a_fixed_reply_and_no_answer_model_call():
    answer, bedrock, _, s3 = run([sql_reply(GOOD_SQL)], [("SUCCEEDED", "", [])])
    assert answer.status == "empty" and answer.answer == prompt.EMPTY_REPLY
    assert len(bedrock.calls) == 1 and logged(s3)[0]["status"] == "empty"


def test_a_timeout_is_logged_and_retried():
    clock_calls = {"n": 0}

    def clock():
        clock_calls["n"] += 1
        return clock_calls["n"] * 20.0  # every look at the clock is 20 s later

    bedrock = FakeBedrock([sql_reply(GOOD_SQL), sql_reply(GOOD_SQL), "Fine."])
    athena_c = FakeAthena([("RUNNING", "", []), OK])
    s3 = FakeS3()
    clients = {"bedrock-runtime": bedrock, "athena": athena_c, "s3": s3}.__getitem__
    answer = ask_mod.ask("q", clients=clients, semantic=SEM, clock=clock, sleep=lambda s: None)
    assert answer.attempts[0]["status"] == "timeout" and athena_c.stopped == ["q1"]
    assert "30 seconds" in bedrock.calls[1]["messages"][0]["content"][0]["text"]
    assert answer.status == "ok"


def test_a_log_failure_does_not_lose_the_answer(capsys):
    class Broken(FakeS3):
        def put_object(self, **kw):
            raise RuntimeError("AccessDenied")

    bedrock, athena_c = FakeBedrock([sql_reply(GOOD_SQL), "Fine."]), FakeAthena([OK])
    clients = {"bedrock-runtime": bedrock, "athena": athena_c, "s3": Broken()}.__getitem__
    answer = ask_mod.ask("q", clients=clients, semantic=SEM)
    assert answer.status == "ok" and "could not write the log line" in capsys.readouterr().err


def test_write_log_false_writes_nothing():
    bedrock, athena_c, s3 = FakeBedrock([sql_reply(GOOD_SQL), "Fine."]), FakeAthena([OK]), FakeS3()
    clients = {"bedrock-runtime": bedrock, "athena": athena_c, "s3": s3}.__getitem__
    ask_mod.ask("q", clients=clients, semantic=SEM, write_log=False)
    assert s3.puts == []


def test_every_logged_line_has_only_known_fields_and_no_rows():
    answer, _, _, s3 = run([sql_reply(GOOD_SQL), "Fine."], [OK])
    for line in logged(s3):
        assert set(line) == set(log.FIELDS) | set(log.EXTRA_FIELDS)
    assert "rows" not in json.loads(s3.puts[0]["Body"])


def test_cost_uses_the_published_prices():
    usage = [("amazon.nova-pro-v1:0", 1000, 1000), ("amazon.nova-lite-v1:0", 1000, 1000)]
    assert ask_mod.cost_usd(usage) == pytest.approx(0.0008 + 0.0032 + 0.00006 + 0.00024)


def test_the_role_session_is_assumed_again_after_fifty_minutes(monkeypatch):
    sessions = []

    class S:
        def client(self, name, **kw):
            return (name, kw)

    monkeypatch.setattr(ask_mod.athena, "agent_session", lambda stage: sessions.append(1) or S())
    now = {"t": 0.0}
    rs = ask_mod.RoleSession("beta", clock=lambda: now["t"])
    rs.client("athena")
    now["t"] = 49 * 60
    rs.client("athena")
    assert len(sessions) == 1
    now["t"] = 51 * 60
    rs.client("bedrock-runtime")
    assert len(sessions) == 2


def test_the_cli_refuses_other_stages(capsys):
    assert ask_mod.main(["q", "--stage", "prod"]) == 2


def test_the_guard_is_what_decides_what_runs():
    # a statement the model "approved" but the guard refuses never reaches Athena
    answer, _, athena_c, _ = run([sql_reply("SELECT 1; DROP TABLE x")] * 2, [])
    assert athena_c.queries == [] and answer.status == "failed"
    assert guard.check("SELECT 1; DROP TABLE x")[2] == "one statement only"


def test_eval_mode_pins_the_sql_skips_the_answer_model_and_logs_its_source():
    bedrock, athena_c, s3 = FakeBedrock([sql_reply(GOOD_SQL)]), FakeAthena([OK]), FakeS3()
    clients = {"bedrock-runtime": bedrock, "athena": athena_c, "s3": s3}.__getitem__
    answer = ask_mod.ask("revenue per day?", clients=clients, semantic=SEM, source="eval",
                         answer_line=False, transform_sql=lambda sql: sql + " /* pinned */")
    assert answer.status == "ok" and answer.answer == "" and len(answer.rows) == 2
    assert [c["modelId"] for c in bedrock.calls] == ["amazon.nova-pro-v1:0"]
    assert athena_c.queries == [answer.sql] and answer.sql.endswith("/* pinned */")
    assert answer.attempts[0]["sql_generated"] == GOOD_SQL
    (line,) = logged(s3)
    assert line["source"] == "eval" and line["answer_model_id"] == ""
