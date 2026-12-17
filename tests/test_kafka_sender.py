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
