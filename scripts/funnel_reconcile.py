"""Reconcile the live funnel (Flink day_device rows) with the batch funnel (Gold), per New York day.

    .venv/bin/python scripts/funnel_reconcile.py --date 2026-10-05 [--date 2026-10-06 ...]
        [--stage beta] [--bootstrap localhost:9092] [--doc docs/numbers/p5-parallel-run.md]

Stream: the latest `day_device` row per (New York date, device) in Kafka funnel_metrics, read with
isolation read_committed (only checkpointed rows). Batch: Gold agg_daily_funnel_by_device (Athena)
for a closed day. A day is CLOSED when the stream's latest row ends at the next New York midnight;
otherwise it is PARTIAL and the batch side is counted from Bronze only up to that row's window_end
(same dedupe rule as the Gold model), because Gold has the whole day.
Per device and stage: stream, batch, diff, diff %, PASS when |diff %| <= 0.5. Every difference is
explained from Bronze: events that arrived after the watermark, and late duplicates. Writes
docs/numbers/p5-parallel-run.md. Exit code 1 when any row FAILs (or a day has no stream row).
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import re
import sys
from collections import defaultdict
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parent.parent
NY = ZoneInfo("America/New_York")
STAGES = ("view", "add_cart", "checkout", "order")
COUNT_COLUMNS = {s: f"{s}_sessions" for s in STAGES}
TOLERANCE_PCT = 0.5
WATERMARK_DELAY_S = 120  # sql/flink/funnel.sql: event_time - 2 minutes
DOC = ROOT / "docs" / "numbers" / "p5-parallel-run.md"
TOPIC = "funnel_metrics"


def _nightly():
    path = ROOT / "scripts" / "nightly_funnel.py"
    spec = importlib.util.spec_from_file_location("nightly_funnel", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# ---- time ------------------------------------------------------------------------------------
def parse_iso(text: str) -> datetime:
    """'2026-10-06T03:50:00Z' (or with fraction) -> aware UTC datetime."""
    return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(UTC)


def parse_athena_ts(text: str) -> datetime:
    """'2026-10-06 03:50:00.123000' (a Bronze timestamp, UTC wall clock) -> aware UTC datetime."""
    return datetime.fromisoformat(text).replace(tzinfo=UTC)


def ny_date(ts: datetime) -> date:
    return ts.astimezone(NY).date()


def day_bounds(day: date) -> tuple[datetime, datetime]:
    """(start, end) of a New York day as UTC instants; a DST day is 23 or 25 hours."""
    start = datetime(day.year, day.month, day.day, tzinfo=NY).astimezone(UTC)
    nxt = day + timedelta(days=1)
    return start, datetime(nxt.year, nxt.month, nxt.day, tzinfo=NY).astimezone(UTC)


# ---- stream side -----------------------------------------------------------------------------
def parse_metric(value: bytes | str) -> dict | None:
    """A funnel_metrics message -> row dict, or None when it is not a day_device row."""
    row = json.loads(value)
    if row.get("grain") != "day_device":
        return None
    row["window_start"] = parse_iso(row["window_start"])
    row["window_end"] = parse_iso(row["window_end"])
    return row


def latest_rows(rows) -> dict[tuple[date, str], dict]:
    """{(New York date, device): the row with the largest window_end}."""
    best: dict[tuple[date, str], dict] = {}
    for row in rows:
        key = (ny_date(row["window_start"]), row["device"])
        if key not in best or row["window_end"] > best[key]["window_end"]:
            best[key] = row
    return best


def read_stream(bootstrap: str, topic: str = TOPIC, consumer=None) -> list[dict]:
    """Every committed day_device row in the topic (read_committed), up to the end at call time."""
    if consumer is None:
        try:
            from kafka import KafkaConsumer, TopicPartition
        except ImportError as e:  # pragma: no cover
            raise SystemExit("kafka-python is missing: pip install -e '.[kafka]'") from e
        consumer = KafkaConsumer(
            bootstrap_servers=bootstrap, isolation_level="read_committed",
            enable_auto_commit=False, consumer_timeout_ms=5000,
        )
        parts = [TopicPartition(topic, p) for p in consumer.partitions_for_topic(topic) or []]
        consumer.assign(parts)
        consumer.seek_to_beginning(*parts)
    rows = []
    for msg in consumer:
        row = parse_metric(msg.value)
        if row:
            rows.append(row)
    consumer.close()
    return rows


# ---- batch side ------------------------------------------------------------------------------
def dedupe(events: list[dict]) -> list[dict]:
    """One row per event_id: the lowest (_kafka_partition, _kafka_offset), as in the Gold model."""
    best: dict[str, dict] = {}
    for ev in events:
        cur = best.get(ev["event_id"])
        if cur is None or (ev["partition"], ev["offset"]) < (cur["partition"], cur["offset"]):
            best[ev["event_id"]] = ev
    return list(best.values())


def session_sets(events: list[dict], day: date, device: str, until: datetime | None = None):
    """{stage: set of session_id} of the deduped events of that New York day and device."""
    out: dict[str, set] = {s: set() for s in STAGES}
    for ev in dedupe(events):
        if ev["device"] != device or ny_date(ev["event_time"]) != day:
            continue
        if until is not None and ev["event_time"] >= until:
            continue
        out[ev["event_type"]].add(ev["session_id"])
    return out


def bronze_events(athena, stage: str, day: date, run_query) -> list[dict]:
    """The Bronze rows around a New York day (UTC day -1 to +2: enough to hold it)."""
    start, end = day_bounds(day)
    lo = (start - timedelta(days=1)).strftime("%Y-%m-%d %H:%M:%S")
    hi = (end + timedelta(days=1)).strftime("%Y-%m-%d %H:%M:%S")
    sql = (
        "SELECT event_id, event_type, session_id, event_time, device, _ingested_at, "
        f"_kafka_partition, _kafka_offset FROM edp_{stage}_bronze.funnel_events "
        f"WHERE event_time >= timestamp '{lo}' AND event_time < timestamp '{hi}'"
    )
    rows, _ = run_query(athena, sql)
    return [
        {"event_id": r[0], "event_type": r[1], "session_id": r[2],
         "event_time": parse_athena_ts(r[3]), "device": r[4],
         "ingested_at": parse_athena_ts(r[5]), "partition": int(r[6]), "offset": int(r[7])}
        for r in rows
    ]


def gold_counts(athena, stage: str, day: date, run_query) -> dict[str, dict[str, int]]:
    cols = ", ".join(COUNT_COLUMNS.values())
    sql = (f"SELECT device, {cols} FROM edp_{stage}_gold.agg_daily_funnel_by_device "
           f"WHERE funnel_date = date '{day.isoformat()}'")
    rows, _ = run_query(athena, sql)
    return {r[0]: dict(zip(STAGES, map(int, r[1:]), strict=True)) for r in rows}


# ---- causes ----------------------------------------------------------------------------------
def after_watermark_ids(events: list[dict]) -> set[str]:
    """event_ids the stream could not count: at their first arrival the watermark had passed the end
    of the minute they belong to (watermark = newest event_time seen so far minus 2 minutes; one
    running maximum over all partitions, so an approximation of Flink's per-partition minimum)."""
    late: set[str] = set()
    newest = None
    for ev in sorted(dedupe(events), key=lambda e: (e["ingested_at"], e["partition"], e["offset"])):
        minute_end = ev["event_time"].replace(second=0, microsecond=0) + timedelta(minutes=1)
        if newest is not None and newest - timedelta(seconds=WATERMARK_DELAY_S) >= minute_end:
            late.add(ev["event_id"])
        newest = ev["event_time"] if newest is None else max(newest, ev["event_time"])
    return late


def late_duplicate_rows(events: list[dict]) -> int:
    """Rows in Bronze beyond the first copy of an event_id (the dedupe state had forgotten them)."""
    counts: dict[str, int] = defaultdict(int)
    for ev in events:
        counts[ev["event_id"]] += 1
    return sum(n - 1 for n in counts.values())


def explain(events, day, device, stage, until) -> dict:
    """What explains stream - batch for one stage: sessions whose every event of that stage
    arrived after the watermark (the stream misses them), and the duplicate rows (no effect)."""
    late = after_watermark_ids(events)
    kept, missed = defaultdict(set), defaultdict(set)
    for ev in dedupe(events):
        if ev["device"] != device or ev["event_type"] != stage or ny_date(ev["event_time"]) != day:
            continue
        if until is not None and ev["event_time"] >= until:
            continue
        (missed if ev["event_id"] in late else kept)[ev["session_id"]].add(ev["event_id"])
    only_late = [s for s in missed if s not in kept]
    return {"late_sessions": len(only_late), "late_events": sum(len(v) for v in missed.values())}


# ---- compare and render ----------------------------------------------------------------------
def diff_pct(stream: int, batch: int) -> float | None:
    if batch == 0:
        return 0.0 if stream == 0 else None  # None = infinite
    return (stream - batch) / batch * 100


def verdict(stream: int, batch: int) -> str:
    pct = diff_pct(stream, batch)
    return "PASS" if pct is not None and abs(pct) <= TOLERANCE_PCT else "FAIL"


def compare_day(day, stream_rows, batch_by_device, events=None, until_by_device=None) -> list[dict]:
    """One result per device and stage."""
    out = []
    for device in sorted(batch_by_device):
        row = stream_rows.get((day, device))
        until = (until_by_device or {}).get(device)
        for stage in STAGES:
            batch = batch_by_device[device][stage]
            stream = int(row[COUNT_COLUMNS[stage]]) if row else 0
            res = {"day": day, "device": device, "stage": stage, "stream": stream, "batch": batch,
                   "diff": stream - batch, "pct": diff_pct(stream, batch),
                   "verdict": verdict(stream, batch), "cause": ""}
            if events is not None and res["diff"] != 0:
                why = explain(events, day, device, stage, until)
                left = res["diff"] + why["late_sessions"]
                res["cause"] = (
                    f"{why['late_sessions']} session(s) whose {stage} event(s) "
                    f"({why['late_events']} event(s)) arrived after the watermark"
                    + ("" if left == 0 else f"; {left:+d} not explained by lateness")
                )
            out.append(res)
    return out


def fmt_pct(pct: float | None) -> str:
    return "inf" if pct is None else f"{pct:+.2f}%"


def render_day(day, closed: bool, stream_rows, results, events, stage_name) -> str:
    state = "CLOSED" if closed else "PARTIAL"
    lines = [f"## New York day {day.isoformat()} ({stage_name}): {state}", ""]
    for device in sorted({r["device"] for r in results}):
        row = stream_rows.get((day, device))
        end = row["window_end"].strftime("%Y-%m-%dT%H:%M:%SZ") if row else "no stream row"
        lines.append(f"- {device}: latest stream row ends {end}")
    if not closed:
        lines += ["", "PARTIAL: the daily window has not closed, so the batch side is Bronze "
                  "counted only up to that window_end."]
    lines += ["", "| device | stage | stream | batch | diff | diff % | result | cause |",
              "|---|---|---|---|---|---|---|---|"]
    for r in results:
        lines.append(
            f"| {r['device']} | {r['stage']} | {r['stream']} | {r['batch']} | {r['diff']:+d} "
            f"| {fmt_pct(r['pct'])} | {r['verdict']} | {r['cause'] or '-'} |"
        )
    if events is not None:
        start, end = day_bounds(day)
        day_events = [e for e in events if start <= e["event_time"] < end]
        near = [e for e in day_events
                if e["event_time"] < start + timedelta(minutes=2)
                or e["event_time"] >= end - timedelta(minutes=2)]
        ids = {e["event_id"] for e in day_events}
        late = len(after_watermark_ids(events) & ids)
        lines += ["", f"Bronze rows of this day: {len(day_events)} "
                  f"({len({e['event_id'] for e in day_events})} distinct event ids; "
                  f"{late_duplicate_rows(day_events)} duplicate rows); "
                  f"{len(near)} within 2 minutes of New York midnight; "
                  f"{late} arrived after the watermark."]
    return "\n".join(lines) + "\n"


HEADER = ("# P5 parallel run: live funnel against batch funnel\n\n"
          "`scripts/funnel_reconcile.py`. Stream = latest `day_device` row per New York day and "
          "device in `funnel_metrics` (read_committed). Batch = Gold `agg_daily_funnel_by_device` "
          "(closed day) or Bronze up to the stream row's window_end (PARTIAL day). PASS = within "
          f"{TOLERANCE_PCT}%. One section per day; a rerun replaces its section.\n")


def update_doc(text: str, day: date, section: str) -> str:
    head, *parts = re.split(r"(?m)^(?=## New York day )", text or HEADER)
    sections = {re.match(r"## New York day (\S+)", p).group(1): p for p in parts}
    sections[day.isoformat()] = section
    body = "\n".join(sections[k].rstrip("\n") + "\n" for k in sorted(sections))
    return head.rstrip("\n") + "\n\n" + body


def reconcile_day(day, stage, stream_rows, athena, run_query):
    """(section markdown, results, closed)."""
    _, end = day_bounds(day)
    devices = sorted({d for (dd, d) in stream_rows if dd == day})
    rows = {d: stream_rows[(day, d)] for d in devices}
    closed = bool(rows) and all(r["window_end"] >= end for r in rows.values())
    events = bronze_events(athena, stage, day, run_query)
    if closed:
        batch = gold_counts(athena, stage, day, run_query)
        until = None
    else:
        until = {d: r["window_end"] for d, r in rows.items()}
        batch = {d: {s: len(v) for s, v in session_sets(events, day, d, until[d]).items()}
                 for d in devices}
    until_by_device = None if closed else until
    results = compare_day(day, stream_rows, batch, events, until_by_device)
    return render_day(day, closed, stream_rows, results, events, stage), results, closed


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--date", action="append", required=True, help="New York day YYYY-MM-DD")
    parser.add_argument("--stage", default="beta", choices=("beta", "gamma", "prod"))
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--doc", type=Path, default=DOC)
    args = parser.parse_args(argv)
    days = [date.fromisoformat(d) for d in args.date]
    import boto3

    athena = boto3.client("athena", region_name="us-east-1")
    run_query = _nightly().run_query
    stream_rows = latest_rows(read_stream(args.bootstrap))
    text = args.doc.read_text() if args.doc.exists() else HEADER
    failed = False
    for day in days:
        if not any(d == day for d, _ in stream_rows):
            print(f"{day}: no day_device row in {TOPIC}", file=sys.stderr)
            failed = True
            continue
        section, results, closed = reconcile_day(day, args.stage, stream_rows, athena, run_query)
        print(section)
        failed |= any(r["verdict"] == "FAIL" for r in results)
        text = update_doc(text, day, section)
    args.doc.parent.mkdir(parents=True, exist_ok=True)
    args.doc.write_text(text)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
