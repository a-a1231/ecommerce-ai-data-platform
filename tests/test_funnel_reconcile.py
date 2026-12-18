"""scripts/funnel_reconcile.py: stream rows, day bounds, batch sets, causes, verdicts, exit code."""

from __future__ import annotations

import importlib.util
import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location(
    "funnel_reconcile", ROOT / "scripts" / "funnel_reconcile.py"
)
fr = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fr)

D5, D6 = date(2026, 10, 5), date(2026, 10, 6)


def msg(start, end, device="web", view=0, add=0, chk=0, order=0, grain="day_device"):
    return json.dumps({
        "grain": grain, "window_start": start, "window_end": end, "device": device,
        "category": None,
        "region": None, "view_sessions": view, "add_cart_sessions": add, "checkout_sessions": chk,
        "order_sessions": order, "add_cart_rate": None, "checkout_rate": None, "order_rate": None,
    })


def test_day_bounds_are_new_york_midnights_and_dst_days_are_not_24_hours():
    s, e = fr.day_bounds(D5)
    assert s == datetime(2026, 10, 5, 4, tzinfo=UTC) and e == datetime(2026, 10, 6, 4, tzinfo=UTC)
    s, e = fr.day_bounds(date(2026, 11, 1))
    assert e - s == timedelta(hours=25)
    s, e = fr.day_bounds(date(2026, 3, 8))
    assert e - s == timedelta(hours=23)


def test_ny_date_of_an_instant_near_midnight():
    assert fr.ny_date(datetime(2026, 10, 6, 3, 59, tzinfo=UTC)) == D5
    assert fr.ny_date(datetime(2026, 10, 6, 4, 0, tzinfo=UTC)) == D6


def test_only_day_device_rows_are_read_and_the_latest_wins():
    rows = [fr.parse_metric(m) for m in (
        msg("2026-10-05T04:00:00Z", "2026-10-05T04:01:00Z", view=1),
        msg("2026-10-05T04:00:00Z", "2026-10-05T04:03:00Z", view=3),
        msg("2026-10-05T04:00:00Z", "2026-10-05T04:02:00Z", view=2),
        msg("2026-10-05T04:00:00Z", "2026-10-05T04:01:00Z", view=9, grain="device"),
        msg("2026-10-05T04:00:00Z", "2026-10-05T04:01:00Z", device="mobile", view=5),
    )]
    assert rows.count(None) == 1
    best = fr.latest_rows(r for r in rows if r)
    assert best[(D5, "web")]["view_sessions"] == 3
    assert best[(D5, "mobile")]["view_sessions"] == 5


def test_read_stream_uses_the_consumer_and_skips_other_grains():
    class Msg:
        def __init__(self, v):
            self.value = v.encode()

    class Consumer(list):
        closed = False

        def close(self):
            self.closed = True

    c = Consumer([Msg(msg("2026-10-05T04:00:00Z", "2026-10-05T04:01:00Z", view=1)),
                  Msg(msg("2026-10-05T04:00:00Z", "2026-10-05T04:01:00Z", grain="device"))])
    assert len(fr.read_stream("x", consumer=c)) == 1 and c.closed


def ev(eid, typ, sid, t, device="web", ing=None, part=0, off=0):
    base = datetime(2026, 10, 6, 3, 50, tzinfo=UTC)
    time = base + timedelta(seconds=t)
    arrived = time if ing is None else base + timedelta(seconds=ing)
    return {"event_id": eid, "event_type": typ, "session_id": sid, "event_time": time,
            "device": device, "ingested_at": arrived, "partition": part, "offset": off}


def test_dedupe_keeps_the_lowest_partition_offset():
    a, b = ev("e1", "view", "s", 0, part=1, off=5), ev("e1", "view", "s", 0, part=0, off=9)
    assert fr.dedupe([a, b]) == [b]


def test_batch_sets_count_distinct_sessions_per_ny_day_and_device_up_to_a_time():
    events = [ev("e1", "view", "s1", 0), ev("e2", "view", "s1", 10), ev("e3", "add_cart", "s1", 20),
              ev("e4", "view", "s2", 400, off=1), ev("e5", "view", "m1", 0, device="mobile")]
    sets = fr.session_sets(events, D5, "web")  # 03:50 UTC is New York 23:50 of Oct 5
    assert sets["view"] == {"s1", "s2"} and sets["add_cart"] == {"s1"}
    until = datetime(2026, 10, 6, 3, 51, tzinfo=UTC)
    assert fr.session_sets(events, D5, "web", until)["view"] == {"s1"}
    assert fr.session_sets(events, D6, "web")["view"] == set()  # 03:50 is still the 5th


def test_after_watermark_events_are_found_by_arrival_order():
    events = [ev("a", "view", "s1", 0, ing=0), ev("b", "view", "s2", 600, ing=600),
              ev("late", "view", "s3", 5, ing=610),  # arrives when the newest event is +600 s
              ev("ok", "view", "s4", 590, ing=620)]
    assert fr.after_watermark_ids(events) == {"late"}


def test_late_duplicate_rows_are_counted():
    assert fr.late_duplicate_rows([ev("a", "view", "s", 0), ev("a", "view", "s", 0, off=1),
                                   ev("b", "view", "s", 1)]) == 1


def test_verdicts_and_percentages():
    assert fr.verdict(100, 100) == "PASS" and fr.verdict(0, 0) == "PASS"
    assert fr.verdict(199, 200) == "PASS"  # exactly 0.5 %
    assert fr.verdict(198, 200) == "FAIL"
    assert fr.verdict(1, 0) == "FAIL" and fr.diff_pct(1, 0) is None
    assert fr.fmt_pct(None) == "inf" and fr.fmt_pct(-0.5) == "-0.50%"


def test_compare_explains_a_difference_by_lateness():
    events = [ev("a", "view", "s1", 0, ing=0), ev("b", "view", "s2", 600, ing=600),
              ev("late", "view", "s3", 5, ing=610)]
    stream = {(D5, "web"): fr.parse_metric(msg("2026-10-05T04:00:00Z", "2026-10-06T04:00:00Z",
                                                 view=2))}
    batch = {"web": {"view": 3, "add_cart": 0, "checkout": 0, "order": 0}}
    res = {r["stage"]: r for r in fr.compare_day(D5, stream, batch, events)}
    assert res["view"]["diff"] == -1 and res["view"]["verdict"] == "FAIL"
    assert "1 session(s)" in res["view"]["cause"] and "not explained" not in res["view"]["cause"]
    assert res["order"]["verdict"] == "PASS" and res["order"]["cause"] == ""


def test_an_unexplained_difference_says_so():
    events = [ev("a", "view", "s1", 0, ing=0)]
    stream = {(D5, "web"): fr.parse_metric(msg("2026-10-05T04:00:00Z", "2026-10-06T04:00:00Z",
                                                 view=0))}
    res = fr.compare_day(D5, stream, {"web": {"view": 1, "add_cart": 0, "checkout": 0, "order": 0}},
                         events)[0]
    assert "-1 not explained" in res["cause"]


class FakeQuery:
    """run_query stand-in: Gold counts and Bronze rows."""

    def __init__(self, gold, bronze):
        self.gold, self.bronze, self.sql = gold, bronze, []

    def __call__(self, athena, sql):
        self.sql.append(sql)
        return (self.gold if "agg_daily_funnel_by_device" in sql else self.bronze), {}


def bronze_rows(events):
    f = "%Y-%m-%d %H:%M:%S.%f"
    return [[e["event_id"], e["event_type"], e["session_id"], e["event_time"].strftime(f),
             e["device"], e["ingested_at"].strftime(f), str(e["partition"]), str(e["offset"])]
            for e in events]


def test_closed_day_uses_gold_and_a_partial_day_counts_bronze_up_to_window_end():
    events = [ev("a", "view", "s1", 0, ing=0), ev("b", "view", "s2", 120, ing=120)]
    q = FakeQuery([["web", "2", "0", "0", "0"]], bronze_rows(events))
    closed = {(D5, "web"): fr.parse_metric(msg("2026-10-05T04:00:00Z", "2026-10-06T04:00:00Z",
                                                 view=2))}
    text, results, is_closed = fr.reconcile_day(D5, "beta", closed, None, q)
    assert is_closed and "CLOSED" in text and all(r["verdict"] == "PASS" for r in results)
    assert any("edp_beta_gold.agg_daily_funnel_by_device" in s for s in q.sql)
    partial = {(D5, "web"): fr.parse_metric(msg("2026-10-05T04:00:00Z", "2026-10-06T03:51:00Z",
                                                  view=1))}  # up to 03:51: only event a
    text, results, is_closed = fr.reconcile_day(D5, "beta", partial, None, q)
    assert not is_closed and "PARTIAL" in text
    assert {r["stage"]: r["batch"] for r in results}["view"] == 1
    assert all(r["verdict"] == "PASS" for r in results)


def test_update_doc_replaces_a_day_and_keeps_order():
    a = fr.update_doc("", D6, "## New York day 2026-10-06 (beta): PARTIAL\nold\n")
    b = fr.update_doc(a, D5, "## New York day 2026-10-05 (beta): CLOSED\nx\n")
    c = fr.update_doc(b, D6, "## New York day 2026-10-06 (beta): CLOSED\nnew\n")
    assert c.index("10-05") < c.index("10-06") and "\nold\n" not in c and "\nnew\n" in c


def test_exit_code_is_1_on_a_fail_or_a_missing_day(monkeypatch, tmp_path):
    import sys
    import types

    rows = [fr.parse_metric(msg("2026-10-05T04:00:00Z", "2026-10-06T04:00:00Z", view=1))]
    monkeypatch.setattr(fr, "read_stream", lambda bootstrap: rows)
    fake_boto3 = types.SimpleNamespace(client=lambda *a, **k: None)
    monkeypatch.setitem(sys.modules, "boto3", fake_boto3)
    gold_pass = [["web", "1", "0", "0", "0"]]
    gold_fail = [["web", "9", "0", "0", "0"]]
    for gold, expected in ((gold_pass, 0), (gold_fail, 1)):
        fake = FakeQuery(gold, [])
        monkeypatch.setattr(fr, "_nightly", lambda fake=fake: types.SimpleNamespace(run_query=fake))
        doc = tmp_path / f"d{expected}.md"
        assert fr.main(["--date", "2026-10-05", "--doc", str(doc)]) == expected
        assert "2026-10-05" in doc.read_text()
    assert fr.main(["--date", "2026-10-09", "--doc", str(tmp_path / "x.md")]) == 1
