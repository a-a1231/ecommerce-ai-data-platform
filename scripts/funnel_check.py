"""Independent check of the Flink funnel job (docs/funnel.md, "The Flink job"). Local only.

Reads Kafka funnel_events, drops duplicate event_ids, buckets by event_time minute and counts
distinct sessions per stage per device. Then compares that with the `device` rows Flink wrote to
funnel_metrics, for N closed windows. Exact match expected.

    .venv/bin/python scripts/funnel_check.py [--windows 3] [--bootstrap localhost:9092]
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import defaultdict
from datetime import UTC, datetime

STAGES = ("view", "add_cart", "checkout", "order")
CONTRACT_FIELDS = (
    "event_id",
    "event_type",
    "session_id",
    "event_time",
    "device",
    "category",
    "region",
)
COUNT_COLUMNS = {
    "view": "view_sessions",
    "add_cart": "add_cart_sessions",
    "checkout": "checkout_sessions",
    "order": "order_sessions",
}


def parse_ts(text: str) -> datetime:
    """UTC ISO-8601 ('2026-10-01T12:00:03.481920Z' or '...Z' without fraction) -> aware datetime."""
    return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(UTC)


def parse_event(raw: bytes | str) -> dict:
    """One funnel_events message value -> dict, checked against the contract."""
    rec = json.loads(raw)
    missing = [f for f in CONTRACT_FIELDS if rec.get(f) in (None, "")]
    if missing:
        raise ValueError(f"missing contract fields: {missing}")
    extra = set(rec) - set(CONTRACT_FIELDS)
    if extra:
        raise ValueError(f"fields outside the contract: {sorted(extra)}")
    if rec["event_type"] not in STAGES:
        raise ValueError(f"unknown event_type {rec['event_type']!r}")
    parse_ts(rec["event_time"])
    return rec


def window_start(event_time: str) -> datetime:
    return parse_ts(event_time).replace(second=0, microsecond=0)


def expected_counts(events) -> dict[tuple[datetime, str], dict[str, int]]:
    """{(window_start, device): {stage: distinct sessions}}; the first row per event_id wins."""
    seen: set[str] = set()
    sessions: dict[tuple[datetime, str], dict[str, set[str]]] = defaultdict(
        lambda: {s: set() for s in STAGES}
    )
    for e in events:
        if e["event_id"] in seen:
            continue
        seen.add(e["event_id"])
        sessions[(window_start(e["event_time"]), e["device"])][e["event_type"]].add(e["session_id"])
    return {k: {s: len(v[s]) for s in STAGES} for k, v in sessions.items()}


def flink_counts(rows) -> dict[tuple[datetime, str], dict[str, int]]:
    """The grain = 'device' rows of funnel_metrics -> the same shape as expected_counts."""
    out = {}
    for r in rows:
        if r["grain"] != "device":
            continue
        out[(parse_ts(r["window_start"]), r["device"])] = {
            s: r[col] for s, col in COUNT_COLUMNS.items()
        }
    return out


def compare(expected, actual, windows: list[datetime]) -> list[str]:
    """Differences for the given windows (empty list = exact match)."""
    diffs = []
    keys = {k for k in list(expected) + list(actual) if k[0] in windows}
    for key in sorted(keys):
        e, a = expected.get(key), actual.get(key)
        if e is None or a is None:
            diffs.append(f"{key[0]:%H:%M} {key[1]}: only in {'flink' if e is None else 'check'}")
        elif e != a:
            diffs.append(f"{key[0]:%H:%M} {key[1]}: check {e} flink {a}")
    return diffs


def pick_windows(actual, n: int) -> list[datetime]:
    """The n newest windows Flink wrote, leaving out the very newest (it may still be filling)."""
    starts = sorted({k[0] for k in actual})
    return starts[-(n + 1) : -1] if len(starts) > n else starts[:n]


def read_topic(bootstrap: str, topic: str, committed: bool = False) -> list[bytes]:
    """All message values of a topic up to its end offsets now."""
    from kafka import KafkaConsumer, TopicPartition

    c = KafkaConsumer(
        bootstrap_servers=bootstrap,
        isolation_level="read_committed" if committed else "read_uncommitted",
        enable_auto_commit=False,
        consumer_timeout_ms=5000,
    )
    parts = [TopicPartition(topic, p) for p in c.partitions_for_topic(topic) or []]
    c.assign(parts)
    c.seek_to_beginning(*parts)
    end = c.end_offsets(parts)
    values: list[bytes] = []
    for p in parts:
        while c.position(p) < end[p]:
            batch = c.poll(timeout_ms=2000, max_records=5000)
            if not batch and c.position(p) < end[p]:
                if committed:  # the end offset can be a transaction marker
                    break
            for recs in batch.values():
                values.extend(r.value for r in recs)
    c.close()
    return values


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--windows", type=int, default=3)
    args = ap.parse_args(argv)
    events = [parse_event(v) for v in read_topic(args.bootstrap, "funnel_events")]
    metrics = [json.loads(v) for v in read_topic(args.bootstrap, "funnel_metrics", committed=True)]
    expected, actual = expected_counts(events), flink_counts(metrics)
    wins = pick_windows(actual, args.windows)
    ids = [e["event_id"] for e in events]
    print(f"funnel_events: {len(ids)} messages, {len(set(ids))} unique ids")
    print(f"funnel_metrics: {len(metrics)} rows, {len(actual)} device rows")
    for w in wins:
        for dev in sorted({k[1] for k in actual if k[0] == w}):
            print(f"  {w:%H:%M} {dev:<7} flink {actual[(w, dev)]}")
    diffs = compare(expected, actual, wins)
    print(f"{len(wins)} windows checked: " + ("EXACT MATCH" if not diffs else "DIFFERENCES"))
    for d in diffs:
        print("  " + d)
    return 1 if diffs or not wins else 0


if __name__ == "__main__":
    sys.exit(main())
