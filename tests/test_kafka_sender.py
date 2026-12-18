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


# ---- very late events and late duplicates (Day 12 Task 7) ------------------------------------
def big_events(cfg):
    return list(ks.iter_events(cfg, 0, ks.parse_start("12:00"), 120))


def test_defaults_change_nothing(cfg):
    base = big_events(cfg)
    assert list(ks.apply_very_late(base, 0, 180, 600)) == base
    assert ks.pick_late_duplicates([(e, e.record) for e in base], 0) == []


def test_very_late_events_keep_their_time_and_arrive_after_min_s(cfg):
    base = big_events(cfg)
    out = list(ks.apply_very_late(base, 10, 180, 600, seed=1))
    assert len(out) == len(base)  # nothing lost, nothing added
    assert [e.sim_s for e in out] == sorted(e.sim_s for e in out)  # still in arrival order
    held = [e for e in out if e.very_late]
    assert 0 < len(held) < len(base) * 0.3
    for e in held:
        assert 180 <= e.sim_s - e.event_s <= 600 + 1e-6
        assert e.lag_s == pytest.approx(e.sim_s - e.event_s)
    by_id = {e.record["event_id"]: e for e in base}
    for e in held:  # the record (event_time) is untouched
        assert e.record == by_id[e.record["event_id"]].record


def test_very_late_is_reproducible_and_depends_on_the_seed(cfg):
    base = big_events(cfg)
    a = [e.record["event_id"] for e in ks.apply_very_late(base, 5, 180, 600, seed=7) if e.very_late]
    b = [e.record["event_id"] for e in ks.apply_very_late(base, 5, 180, 600, seed=7) if e.very_late]
    c = [e.record["event_id"] for e in ks.apply_very_late(base, 5, 180, 600, seed=8) if e.very_late]
    assert a == b and a != c


def test_a_held_event_past_the_end_still_comes_out_last():
    ev = [ks.FunnelEvent(float(i), 0.5, {"event_id": f"e{i}"}, i - 0.5) for i in range(5)]
    out = list(ks.apply_very_late(ev, 100, 1000, 1000))  # every event held 1000 s
    assert [e.record["event_id"] for e in out] == [f"e{i}" for i in range(5)]
    assert all(e.very_late and e.sim_s > 999 for e in out)


def test_late_duplicates_wait_wall_clock_seconds_after_the_main_run(cfg):
    base = big_events(cfg)
    producer, naps = FakeProducer(), []
    stats = ks.send(producer, base, seconds_per_minute=0, sleep=naps.append,
                    late_dup_pct=2, late_dup_after_s=960, seed=3)
    assert naps == [960]  # one wait, after everything else
    n = len(stats.late_dup_ids)
    assert 0 < n < len(base) * 0.1
    assert len(producer.sent) == len(base) + n
    assert stats.sent == len(base) + n and stats.duplicates >= n
    tail = producer.sent[len(base):]
    first = set(producer.sent[: len(base)])
    for item in tail:  # same topic, key and bytes as the first copy
        assert item in first
    sent_ids = {json.loads(v)["event_id"] for _, _, v in tail}
    assert sent_ids == set(stats.late_dup_ids)


def test_no_late_duplicates_means_no_extra_wait(cfg):
    naps = []
    ks.send(FakeProducer(), big_events(cfg)[:50], seconds_per_minute=0, sleep=naps.append)
    assert naps == []


def test_cli_very_late_and_late_dup_flags_and_manifest(monkeypatch, capsys, tmp_path):
    producer = FakeProducer()
    monkeypatch.setattr(ks, "make_producer", lambda bootstrap: producer)
    monkeypatch.setattr(ks.time, "sleep", lambda s: None)
    manifest = tmp_path / "m.json"
    code = main(["--kafka", "--days", "1", "--scale", "tiny", "--day", "0", "--start-time",
                 "12:00", "--minutes", "60", "--seconds-per-minute", "0", "--very-late-pct", "5",
                 "--very-late-min-s", "180", "--very-late-max-s", "600", "--late-dup-pct", "3",
                 "--late-dup-after-s", "960", "--manifest", str(manifest)])
    assert code == 0
    data = json.loads(manifest.read_text())
    assert data["very_late"] and data["late_dup"]
    assert "very late" in capsys.readouterr().out


@pytest.mark.parametrize("flags", [["--very-late-pct", "101"], ["--late-dup-pct", "-1"],
                                   ["--very-late-min-s", "700", "--very-late-max-s", "600"],
                                   ["--late-dup-after-s", "-5"]])
def test_cli_refuses_bad_values(flags, capsys, monkeypatch):
    monkeypatch.setattr(ks, "make_producer", lambda bootstrap: FakeProducer())
    code = main(["--kafka", "--days", "1", "--scale", "tiny", "--day", "0", "--minutes", "5",
                 "--seconds-per-minute", "0", *flags])
    assert code == 2
