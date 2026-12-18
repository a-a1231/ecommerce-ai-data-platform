"""generator/kafka_sender.py: contract fields, key = session_id, pacing, stats. No Kafka needed."""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from generator import kafka_sender as ks
from generator.cli import main
from generator.config import SCALES, GeneratorConfig


class FakeFuture:
    def __init__(self, partition):
        self.partition = partition

    def add_callback(self, fn):
        fn(SimpleNamespace(partition=self.partition))


class FakeProducer:
    def __init__(self):
        self.sent = []
        self.flushed = False

    def send(self, topic, key, value):
        self.sent.append((topic, key, value))
        return FakeFuture(hash(key) % 3)

    def flush(self):
        self.flushed = True


@pytest.fixture(scope="module")
def cfg():
    return GeneratorConfig(days=1, scale=SCALES["tiny"])


@pytest.fixture(scope="module")
def events(cfg):
    return list(ks.iter_events(cfg, 0, ks.parse_start("12:00"), 60))


def test_events_exist_in_the_window(events):
    assert events
    assert all(0 <= e.sim_s < 3600 for e in events)
    assert [e.sim_s for e in events] == sorted(e.sim_s for e in events)  # arrival order


def test_record_has_exactly_the_contract_fields(events):
    for e in events:
        assert tuple(e.record) == ks.CONTRACT_FIELDS
        assert e.record["event_type"] in {"view", "add_cart", "checkout", "order"}
        assert e.record["device"] in {"web", "mobile"}
        assert e.record["event_time"].endswith("Z") and "T" in e.record["event_time"]
        assert "product" not in e.record and "arrival_time" not in e.record


def test_key_is_session_id_and_value_is_the_json(events):
    key, value = ks.encode(events[0].record)
    assert key == events[0].record["session_id"].encode()
    assert json.loads(value) == events[0].record


def test_send_uses_session_id_key_and_counts(events):
    producer = FakeProducer()
    stats = ks.send(producer, events)
    assert producer.flushed
    assert stats.sent == len(events) == len(producer.sent)
    assert sum(stats.per_partition.values()) == len(events)
    for (topic, key, value), e in zip(producer.sent, events, strict=True):
        assert topic == "funnel_events"
        assert key.decode() == json.loads(value)["session_id"] == e.record["session_id"]


def test_duplicates_and_late_are_kept_and_counted(cfg):
    evs = list(ks.iter_events(cfg, 0, 0, None))
    stats = ks.send(FakeProducer(), evs)
    ids = [e.record["event_id"] for e in evs]
    assert stats.duplicates == len(ids) - len(set(ids)) > 0
    assert stats.late > 0


def test_pacing_waits_in_proportion(events):
    now = [0.0]
    slept = []

    def sleep(s):
        slept.append(s)
        now[0] += s

    ks.send(FakeProducer(), events, seconds_per_minute=5, clock=lambda: now[0], sleep=sleep)
    # the last event is at sim_s seconds; 5 real seconds per simulated minute
    assert now[0] == pytest.approx(events[-1].sim_s * 5 / 60)


def test_no_sleep_at_full_speed(events):
    slept = []
    ks.send(FakeProducer(), events, seconds_per_minute=0, sleep=slept.append)
    assert slept == []


def test_parse_start():
    assert ks.parse_start("12:30") == 45000
    assert ks.parse_start("00:00") == 0


def test_bad_day_is_a_clean_error(cfg):
    with pytest.raises(ValueError):
        list(ks.iter_events(cfg, 5))


def test_cli_kafka_mode(monkeypatch, capsys):
    producer = FakeProducer()
    monkeypatch.setattr(ks, "make_producer", lambda bootstrap: producer)
    args = ["--kafka", "--scale", "tiny", "--days", "1", "--minutes", "30"]
    rc = main([*args, "--seconds-per-minute", "0"])
    assert rc == 0 and producer.sent
    assert "duplicates" in capsys.readouterr().out


def test_cli_refuses_two_modes(capsys):
    assert main(["--kafka", "--dry-run"]) == 2


# ---------- live clock and the mobile-order drop ----------
def test_live_clock_event_time_is_now_plus_the_offset(events):
    from datetime import UTC, datetime, timedelta

    t0 = datetime(2030, 1, 1, 8, 0, tzinfo=UTC)
    producer = FakeProducer()
    ks.send(producer, events, live=True, wall=lambda: t0)
    for (_, _, value), e in zip(producer.sent, events, strict=True):
        sent = json.loads(value)
        assert sent["event_time"] == ks.iso_utc(t0 + timedelta(seconds=e.event_s))
        assert sent["event_time"].startswith("2030-01-01")
        assert tuple(sent) == ks.CONTRACT_FIELDS


def test_live_clock_keeps_duplicates_and_late_events(cfg):
    from datetime import UTC, datetime

    evs = list(ks.iter_events(cfg, 0, 0, None))
    producer = FakeProducer()
    stats = ks.send(producer, evs, live=True, wall=lambda: datetime(2030, 1, 1, tzinfo=UTC))
    assert stats.duplicates > 0 and stats.late > 0
    by_id = {}
    for _, _, value in producer.sent:
        rec = json.loads(value)
        by_id.setdefault(rec["event_id"], set()).add(rec["event_time"])
    assert all(len(times) == 1 for times in by_id.values())  # a duplicate has its first copy's time


def test_late_event_in_live_mode_is_older_than_its_send_time(cfg):
    evs = list(ks.iter_events(cfg, 0, 0, None))
    late = [e for e in evs if e.lag_s > ks.LATE_AFTER_S]
    assert late and all(e.event_s < e.sim_s - ks.LATE_AFTER_S for e in late)


def test_drop_mobile_orders_removes_only_those_in_the_window(cfg):
    base = list(ks.iter_events(cfg, 0, 0, 24 * 60))
    dropped = list(ks.iter_events(cfg, 0, 0, 24 * 60, drop_mobile_orders=600, drop_from=300))

    def is_mobile_order(e):
        return e.record["event_type"] == "order" and e.record["device"] == "mobile"

    lo, hi = 300 * 60, 900 * 60
    gone = [e for e in base if is_mobile_order(e) and lo <= e.sim_s < hi]
    assert gone  # the test day has mobile orders in that window
    kept_ids = {e.record["event_id"] for e in dropped}
    assert not any(e.record["event_id"] in kept_ids for e in gone)
    assert len(base) - len(dropped) == len(gone)
    # everything else is untouched
    assert [e.record for e in base if e not in gone] == [e.record for e in dropped]


def test_cli_live_and_drop_flags(monkeypatch, capsys):
    producer = FakeProducer()
    monkeypatch.setattr(ks, "make_producer", lambda bootstrap: producer)
    monkeypatch.setattr(ks.time, "sleep", lambda s: None)  # live mode would wait 60 s per minute
    rc = main(
        [
            "--kafka",
            "--live",
            "--scale",
            "tiny",
            "--days",
            "1",
            "--minutes",
            "1",
            "--drop-mobile-orders",
            "1",
        ]
    )
    assert rc == 0
    assert all(json.loads(v)["event_time"].startswith("20") for _, _, v in producer.sent)
