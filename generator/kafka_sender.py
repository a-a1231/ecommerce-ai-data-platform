"""Send the generator's funnel events to a Kafka topic (local Docker, docs/funnel.md).

Events go out in arrival order (`arrival_time`), so the duplicates (~2%) and late events (~3%)
the generator builds in reach the topic as they are: they are the test for the Flink job.
Key = session_id; value = JSON of the contract fields. `arrival_time` is not sent.
"""

from __future__ import annotations

import heapq
import json
import random
import time
from collections import Counter
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field, replace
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
    very_late: bool = False  # held back on purpose by apply_very_late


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


def apply_very_late(
    events: Iterable[FunnelEvent], pct: float, min_s: float, max_s: float, seed: int = 42
) -> Iterator[FunnelEvent]:
    """Hold back pct % of the events: each arrives min_s..max_s seconds after its event_time.

    The event keeps its event_time; only its arrival moves, so the stream stays in arrival order
    (the held events are merged back in at their new arrival time). pct 0 returns the events as
    they are. Events whose new arrival lies past the end of the stream come out at the end.
    """
    if pct <= 0:
        yield from events
        return
    rng = random.Random(f"{seed}-very-late")
    held: list[tuple[float, int, FunnelEvent]] = []
    n = 0
    for ev in events:
        while held and held[0][0] <= ev.sim_s:
            yield heapq.heappop(held)[2]
        if rng.random() * 100 < pct:
            sim_s = ev.event_s + rng.uniform(min_s, max_s)
            n += 1
            heapq.heappush(
                held,
                (sim_s, n, replace(ev, sim_s=sim_s, lag_s=sim_s - ev.event_s, very_late=True)),
            )
        else:
            yield ev
    while held:
        yield heapq.heappop(held)[2]


def pick_late_duplicates(sent: list, pct: float, seed: int = 42) -> list:
    """The pct % of the (first-copy) sent items to send a second time, in their original order."""
    if pct <= 0:
        return []
    rng = random.Random(f"{seed}-late-dup")
    return [item for item in sent if rng.random() * 100 < pct]


@dataclass
class SendStats:
    sent: int = 0
    duplicates: int = 0  # event_id seen before
    late: int = 0  # first copy that arrived more than LATE_AFTER_S after event_time
    very_late_ids: list = field(default_factory=list)  # held back on purpose (apply_very_late)
    late_dup_ids: list = field(default_factory=list)  # second copies sent after the main run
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
            if ev.very_late:
                self.very_late_ids.append(eid)

    def summary(self) -> str:
        n = max(self.sent, 1)
        unique = self.sent - self.duplicates
        lines = [f"sent {self.sent} events ({unique} unique)"]
        lines.append(f"  duplicates {self.duplicates} ({self.duplicates / n:.1%} of sent)")
        late_share = self.late / max(unique, 1)
        lines.append(f"  late (>{LATE_AFTER_S:g}s) {self.late} ({late_share:.1%} of unique)")
        if self.very_late_ids:
            lines.append(f"  very late (held back on purpose) {len(self.very_late_ids)}")
        if self.late_dup_ids:
            lines.append(f"  late duplicates (after the main run) {len(self.late_dup_ids)}")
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
    late_dup_pct: float = 0.0,
    late_dup_after_s: float = 960.0,
    seed: int = 42,
) -> SendStats:
    """Send events; real time = simulated seconds * seconds_per_minute / 60 (0 = no waiting).

    live=True: event_time is the wall clock instead of the simulated day: the stream's start is
    "now" and an event's time is that start plus its simulated offset, so a late event is really
    late and a duplicate keeps the time of its first copy. Use it with seconds_per_minute=60.

    late_dup_pct > 0: after the last event, wait late_dup_after_s seconds of WALL CLOCK, then send a
    second copy (same event_id, same content, same key) of that share of the events. Make it longer
    than the Flink dedupe state TTL (15 min) so the job has forgotten the event_id.
    """
    stats = stats or SendStats()
    clock = clock or time.monotonic
    sleep = sleep or time.sleep
    t0_wall = wall()
    t0 = clock()
    last_report = t0
    first_copies: list[tuple[FunnelEvent, dict]] = []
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
        if record["event_id"] not in stats.seen:
            first_copies.append((ev, record))
        stats.record_event(ev)
        if progress and clock() - last_report >= 10:
            last_report = clock()
            progress(stats)
    producer.flush()
    dups = pick_late_duplicates(first_copies, late_dup_pct, seed)
    if dups:
        if progress:
            print(f"  main run done; {len(dups)} late duplicates in {late_dup_after_s:g} s",
                  flush=True)
        sleep(late_dup_after_s)
        for ev, record in dups:
            key, value = encode(record)
            fut = producer.send(topic, key=key, value=value)
            fut.add_callback(lambda md: stats.per_partition.update([md.partition]))
            stats.record_event(replace(ev, very_late=False))
            stats.late_dup_ids.append(record["event_id"])
        producer.flush()
    return stats
