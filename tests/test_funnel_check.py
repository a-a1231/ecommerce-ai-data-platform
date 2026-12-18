"""scripts/funnel_check.py: contract parsing, dedupe, windows, comparison. No Kafka, no Flink."""

from __future__ import annotations

import importlib.util
import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("funnel_check", ROOT / "scripts/funnel_check.py")
fc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fc)


def ev(eid, typ, sid, t, device="web"):
    return {
        "event_id": eid,
        "event_type": typ,
        "session_id": sid,
        "event_time": t,
        "device": device,
        "category": "home",
        "region": "south",
    }


W = datetime(2026, 10, 1, 12, 0, tzinfo=UTC)


def test_parse_event_accepts_the_contract():
    raw = json.dumps(ev("E1", "view", "S1", "2026-10-01T12:00:03.481920Z"))
    assert fc.parse_event(raw)["event_id"] == "E1"


@pytest.mark.parametrize(
    "change",
    [{"event_id": ""}, {"event_type": "click"}, {"event_time": "yesterday"}, {"product": "p1"}],
)
def test_parse_event_rejects_contract_breaks(change):
    rec = {**ev("E1", "view", "S1", "2026-10-01T12:00:03Z"), **change}
    with pytest.raises(ValueError):
        fc.parse_event(json.dumps(rec))


def test_missing_field_is_rejected():
    rec = ev("E1", "view", "S1", "2026-10-01T12:00:03Z")
    del rec["region"]
    with pytest.raises(ValueError):
        fc.parse_event(json.dumps(rec))


def test_minute_bucket():
    assert fc.window_start("2026-10-01T12:00:59.999999Z") == W
    assert fc.window_start("2026-10-01T12:01:00.000000Z") == W.replace(minute=1)


def test_expected_counts_dedupes_by_event_id_and_counts_distinct_sessions():
    events = [
        ev("E1", "view", "S1", "2026-10-01T12:00:03Z"),
        ev("E1", "view", "S1", "2026-10-01T12:00:03Z"),  # duplicate delivery
        ev("E2", "view", "S1", "2026-10-01T12:00:40Z"),  # same session again: still 1 session
        ev("E3", "view", "S2", "2026-10-01T12:00:50Z"),
        ev("E4", "order", "S2", "2026-10-01T12:01:05Z"),  # next window
        ev("E5", "view", "S9", "2026-10-01T12:00:10Z", device="mobile"),
    ]
    got = fc.expected_counts(events)
    assert got[(W, "web")] == {"view": 2, "add_cart": 0, "checkout": 0, "order": 0}
    assert got[(W.replace(minute=1), "web")]["order"] == 1
    assert got[(W, "mobile")]["view"] == 1


def test_late_event_goes_to_its_event_time_window():
    late = ev("E1", "view", "S1", "2026-10-01T11:59:50Z")  # arrives later, belongs to 11:59
    assert (W.replace(hour=11, minute=59), "web") in fc.expected_counts([late])


def metric(grain, ws, device, v, a, c, o):
    return {
        "grain": grain,
        "window_start": ws,
        "device": device,
        "view_sessions": v,
        "add_cart_sessions": a,
        "checkout_sessions": c,
        "order_sessions": o,
    }


def test_flink_counts_reads_only_the_device_grain():
    rows = [
        metric("device", "2026-10-01T12:00:00Z", "web", 5, 2, 1, 1),
        metric("device_category_region", "2026-10-01T12:00:00Z", "web", 1, 0, 0, 0),
    ]
    assert fc.flink_counts(rows) == {
        (W, "web"): {"view": 5, "add_cart": 2, "checkout": 1, "order": 1}
    }


def test_compare_exact_and_different():
    exp = {(W, "web"): {"view": 5, "add_cart": 2, "checkout": 1, "order": 1}}
    same = {(W, "web"): {"view": 5, "add_cart": 2, "checkout": 1, "order": 1}}
    assert fc.compare(exp, same, [W]) == []
    off = {(W, "web"): {"view": 4, "add_cart": 2, "checkout": 1, "order": 1}}
    assert len(fc.compare(exp, off, [W])) == 1
    assert "only in check" in fc.compare(exp, {}, [W])[0]


def test_pick_windows_skips_the_newest():
    actual = {(W.replace(minute=m), "web"): {} for m in range(6)}
    assert [w.minute for w in fc.pick_windows(actual, 3)] == [2, 3, 4]
