"""Send the generator's funnel events to a Kafka topic (local Docker, docs/funnel.md).

Events go out in arrival order (`arrival_time`), so the duplicates (~2%) and late events (~3%)
the generator builds in reach the topic as they are: they are the test for the Flink job.
Key = session_id; value = JSON of the contract fields. `arrival_time` is not sent.
"""

from __future__ import annotations

import json
import time
from collections import Counter
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from datetime import time as dtime

from generator.config import GeneratorConfig
from generator.simulate import simulate

TOPIC = "funnel_events"
CONTRACT_FIELDS = (
    "event_id",
    "event_type",
    "session_id",
    "event_time",
    "device",
    "category",
    "region",
)
LATE_AFTER_S = 2.0  # normal delivery lag is under 2 s; more than that is a late event
DAY_S = 86400


@dataclass(frozen=True)
class FunnelEvent:
    """One event to send. `sim_s` = simulated seconds since the start of the stream."""

    sim_s: float
    lag_s: float  # arrival_time - event_time
    record: dict[str, str]
    event_s: float = 0.0  # event_time in simulated seconds since the start of the stream


def iso_utc(ts: datetime) -> str:
    return ts.strftime("%Y-%m-%dT%H:%M:%S.%f") + "Z"


def to_record(row: dict) -> dict[str, str]:
    """The contract fields of one funnel_events row (event_time as UTC ISO-8601)."""
    rec = {k: row[k] for k in CONTRACT_FIELDS if k != "event_time"}
    rec["event_time"] = iso_utc(row["event_time"])
    return {k: rec[k] for k in CONTRACT_FIELDS}


def encode(record: dict[str, str]) -> tuple[bytes, bytes]:
    """(key, value) bytes: key = session_id, value = JSON of the contract fields."""
    return record["session_id"].encode(), json.dumps(record, separators=(",", ":")).encode()


def parse_start(text: str) -> int:
    """'HH:MM' (or 'HH:MM:SS') -> seconds since midnight."""
    t = dtime.fromisoformat(text)
    return t.hour * 3600 + t.minute * 60 + t.second


def iter_events(
    cfg: GeneratorConfig,
    day: int,
    start_s: int = 0,
    minutes: float | None = None,
    drop_mobile_orders: float = 0.0,
    drop_from: float = 0.0,
) -> Iterator[FunnelEvent]:
    """Funnel events from `day` on, in arrival order, from `start_s` (seconds after midnight).

    `minutes` = how many simulated minutes to cover; None = until the last simulated day ends.
    `drop_mobile_orders` = for that many minutes, starting `drop_from` minutes into the stream, no
    mobile `order` event is sent (a duplicate of a dropped event goes too). For the alarm test.
    """
    if not 0 <= day < cfg.days:
        raise ValueError(f"day {day} is outside 0..{cfg.days - 1}")
    end_s = None if minutes is None else start_s + minutes * 60
    for i, d, changesets in simulate(cfg):
        if i < day:
            continue
        midnight = datetime(d.year, d.month, d.day)
        for cs in changesets:
            if cs.table != "funnel_events":
                continue
            for row in cs.inserts.to_pylist():  # sorted by arrival_time
                # seconds since the start of `day`, then since the start of the stream
                arr = (row["arrival_time"] - midnight).total_seconds() + (i - day) * DAY_S
                if arr < start_s:
                    continue
                if end_s is not None and arr >= end_s:
                    return
                lag = (row["arrival_time"] - row["event_time"]).total_seconds()
                sim_s = arr - start_s
                if (
                    drop_mobile_orders > 0
                    and row["event_type"] == "order"
                    and row["device"] == "mobile"
                    and drop_from * 60 <= sim_s < (drop_from + drop_mobile_orders) * 60
                ):
                    continue
                yield FunnelEvent(sim_s, lag, to_record(row), sim_s - lag)


@dataclass
class SendStats:
    sent: int = 0
    duplicates: int = 0  # event_id seen before
    late: int = 0  # first copy that arrived more than LATE_AFTER_S after event_time
    per_partition: Counter = field(default_factory=Counter)
    seen: set = field(default_factory=set)

    def record_event(self, ev: FunnelEvent) -> None:
        self.sent += 1
        eid = ev.record["event_id"]
        if eid in self.seen:
            self.duplicates += 1
        else:
            self.seen.add(eid)
            if ev.lag_s > LATE_AFTER_S:
                self.late += 1

    def summary(self) -> str:
        n = max(self.sent, 1)
        unique = self.sent - self.duplicates
        lines = [f"sent {self.sent} events ({unique} unique)"]
        lines.append(f"  duplicates {self.duplicates} ({self.duplicates / n:.1%} of sent)")
        late_share = self.late / max(unique, 1)
        lines.append(f"  late (>{LATE_AFTER_S:g}s) {self.late} ({late_share:.1%} of unique)")
        for p in sorted(self.per_partition):
            lines.append(f"  partition {p}: {self.per_partition[p]}")
        return "\n".join(lines)


def make_producer(bootstrap: str):
    """A KafkaProducer (pip install -e '.[kafka]'). acks=all, a little batching."""
    try:
        from kafka import KafkaProducer
    except ImportError as e:  # pragma: no cover - needs the optional extra
        raise SystemExit("kafka-python is missing: pip install -e '.[kafka]'") from e
    return KafkaProducer(bootstrap_servers=bootstrap, acks="all", linger_ms=20)


def send(
    producer,
    events: Iterable[FunnelEvent],
    topic: str = TOPIC,
    seconds_per_minute: float = 0.0,
    stats: SendStats | None = None,
    clock: Callable[[], float] | None = None,
    sleep: Callable[[float], None] | None = None,
    progress: Callable[[SendStats], None] | None = None,
    live: bool = False,
    wall: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> SendStats:
    """Send events; real time = simulated seconds * seconds_per_minute / 60 (0 = no waiting).

    live=True: event_time is the wall clock instead of the simulated day: the stream's start is
    "now" and an event's time is that start plus its simulated offset, so a late event is really
    late and a duplicate keeps the time of its first copy. Use it with seconds_per_minute=60.
    """
    stats = stats or SendStats()
    clock = clock or time.monotonic
    sleep = sleep or time.sleep
    t0_wall = wall()
    t0 = clock()
    last_report = t0
    for ev in events:
        if seconds_per_minute > 0:
            wait = t0 + ev.sim_s * seconds_per_minute / 60 - clock()
            if wait > 0:
                sleep(wait)
        record = ev.record
        if live:
            event_time = t0_wall + timedelta(seconds=ev.event_s)
            record = {**record, "event_time": iso_utc(event_time)}
        key, value = encode(record)
        fut = producer.send(topic, key=key, value=value)
        fut.add_callback(lambda md: stats.per_partition.update([md.partition]))
        stats.record_event(ev)
        if progress and clock() - last_report >= 10:
            last_report = clock()
            progress(stats)
    producer.flush()
    return stats
