"""Command line: python -m generator --dry-run --days 45 --seed 42 --scale small"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections import defaultdict
from collections.abc import Sequence
from datetime import date
from pathlib import Path

from generator.changes import ChangeSet
from generator.config import DEFAULT_START, SCALES, BadSwitch, GeneratorConfig
from generator.runner import run, run_day
from generator.writers import DynamoDBWriter, MySQLWriter, ParquetWriter, PostgresWriter, Writer


def format_counts(day_index: int, day: date, changesets: list[ChangeSet]) -> str:
    lines = [
        f"day {day_index} ({day})",
        f"  {'table':<17}{'inserts':>9}{'updates':>9}{'deletes':>9}",
    ]
    for cs in changesets:
        ins, upd, dele = cs.counts()
        lines.append(f"  {cs.table:<17}{ins:>9}{upd:>9}{dele:>9}")
    return "\n".join(lines)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="generator", description="Synthetic e-commerce source data")
    p.add_argument("--dry-run", action="store_true", help="write local Parquet files")
    p.add_argument("--write", action="store_true", help="write one day to the beta sources")
    p.add_argument("--day", type=int, help="0-based day to write (with --write or --kafka)")
    p.add_argument("--kafka", action="store_true", help="send funnel events to Kafka")
    p.add_argument(
        "--shipments",
        action="store_true",
        help="one shipments landing file for --day: local (--dry-run) or beta (--write)",
    )
    p.add_argument("--bootstrap", default="localhost:9092", help="Kafka address (with --kafka)")
    p.add_argument("--topic", default="funnel_events", help="Kafka topic (with --kafka)")
    p.add_argument("--start-time", default="12:00", help="HH:MM on --day to start from (--kafka)")
    p.add_argument("--minutes", type=float, default=10, help="simulated minutes to send (--kafka)")
    p.add_argument(
        "--seconds-per-minute",
        type=float,
        default=5,
        help="real seconds per simulated minute; 0 = as fast as possible (--kafka)",
    )
    p.add_argument(
        "--continuous", action="store_true", help="keep sending until the last day (--kafka)"
    )
    p.add_argument(
        "--live",
        action="store_true",
        help="event_time = the wall clock, real speed (60 s per simulated minute) (--kafka)",
    )
    p.add_argument(
        "--drop-mobile-orders",
        type=float,
        default=0,
        metavar="N",
        help="send no mobile order events for N minutes (--kafka)",
    )
    p.add_argument(
        "--drop-from",
        type=float,
        default=0,
        metavar="M",
        help="the drop starts M minutes into the stream (--kafka, default 0)",
    )
    p.add_argument(
        "--very-late-pct",
        type=float,
        default=0,
        metavar="P",
        help="P%% of the events arrive far after their event_time (--kafka, default 0)",
    )
    p.add_argument("--very-late-min-s", type=float, default=180, help="least delay, seconds")
    p.add_argument("--very-late-max-s", type=float, default=600, help="most delay, seconds")
    p.add_argument(
        "--late-dup-pct",
        type=float,
        default=0,
        metavar="P",
        help="send a second copy of P%% of the events after the run ends (--kafka, default 0)",
    )
    p.add_argument(
        "--late-dup-after-s",
        type=float,
        default=960,
        help="wall-clock seconds after the run ends to send those copies (default 960)",
    )
    p.add_argument("--manifest", help="write the ids of the very late and late duplicate events")
    p.add_argument("--days", type=int, default=45)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--scale", choices=sorted(SCALES), default="small")
    p.add_argument("--start-date", type=date.fromisoformat, default=DEFAULT_START)
    p.add_argument("--out", default="data/generated", help="Parquet output folder")
    p.add_argument(
        "--bad-data",
        action="append",
        default=[],
        choices=[b.value for b in BadSwitch],
        help="turn on a bad-data case (repeatable)",
    )
    p.add_argument("--bad-day", type=int, default=40, help="0-based day the bad data fires on")
    p.add_argument("--funnel-anomaly-day", type=int, default=30)
    p.add_argument("--quiet", action="store_true", help="print only the totals")
    return p.parse_args(argv)


def build_cloud_writers() -> list[Writer]:
    """The three real writers (beta only). funnel_events goes to Kafka with --kafka."""
    return [PostgresWriter(), MySQLWriter(), DynamoDBWriter()]


def make_config(args: argparse.Namespace) -> GeneratorConfig:
    return GeneratorConfig(
        seed=args.seed,
        days=args.days,
        scale=SCALES[args.scale],
        start_date=args.start_date,
        bad_data=frozenset(BadSwitch(b) for b in args.bad_data),
        bad_day=args.bad_day,
        funnel_anomaly_day=args.funnel_anomaly_day,
    )


def main_write(args: argparse.Namespace) -> int:
    if args.day is None:
        print("--write needs --day N", file=sys.stderr)
        return 2
    cfg = make_config(args)
    if not 0 <= args.day < cfg.days:
        print(f"--day must be between 0 and {cfg.days - 1}", file=sys.stderr)
        return 2

    def on_day(i: int, day: date, changesets: list[ChangeSet]) -> None:
        print(format_counts(i, day, changesets))
        print("  (funnel_events is not written here: use --kafka)")

    started = time.perf_counter()
    run_day(cfg, args.day, build_cloud_writers(), on_day)
    print(f"\nwrote day {args.day} to the beta sources in {time.perf_counter() - started:.1f}s")
    return 0


def main_kafka(args: argparse.Namespace, producer=None) -> int:
    from generator import kafka_sender as ks

    cfg = make_config(args)
    day = 0 if args.day is None else args.day
    try:
        start_s = ks.parse_start(args.start_time)
        events = ks.iter_events(
            cfg,
            day,
            start_s,
            None if args.continuous else args.minutes,
            args.drop_mobile_orders,
            args.drop_from,
        )
        if not (0 <= args.very_late_pct <= 100 and 0 <= args.late_dup_pct <= 100):
            raise ValueError("--very-late-pct and --late-dup-pct must be between 0 and 100")
        if not 0 <= args.very_late_min_s <= args.very_late_max_s:
            raise ValueError("need 0 <= --very-late-min-s <= --very-late-max-s")
        if args.late_dup_after_s < 0:
            raise ValueError("--late-dup-after-s must be 0 or more")
        events = ks.apply_very_late(
            events, args.very_late_pct, args.very_late_min_s, args.very_late_max_s, cfg.seed
        )
        if args.live:
            args.seconds_per_minute = 60  # event_time is the wall clock, so no other speed fits
        producer = producer or ks.make_producer(args.bootstrap)
        what = "until the last day" if args.continuous else f"{args.minutes:g} simulated minutes"
        print(f"sending day {day} from {args.start_time}, {what}, to {args.topic}")
        started = time.perf_counter()
        stats = ks.SendStats()
        try:
            ks.send(
                producer,
                events,
                args.topic,
                args.seconds_per_minute,
                stats,
                live=args.live,
                progress=lambda s: print(f"  ... {s.sent} events", flush=True),
                late_dup_pct=args.late_dup_pct,
                late_dup_after_s=args.late_dup_after_s,
                seed=cfg.seed,
            )
        except KeyboardInterrupt:
            producer.flush()
            print("stopped")
    except ValueError as e:
        print(e, file=sys.stderr)
        return 2
    print(stats.summary())
    if args.manifest:
        Path(args.manifest).write_text(
            json.dumps({"very_late": stats.very_late_ids, "late_dup": stats.late_dup_ids}, indent=1)
        )
        print(f"manifest: {args.manifest}")
    print(f"in {time.perf_counter() - started:.1f}s")
    return 0


def main_shipments(args: argparse.Namespace) -> int:
    from generator import shipments

    if args.kafka or args.dry_run == args.write:
        print("--shipments needs exactly one of --dry-run or --write", file=sys.stderr)
        return 2
    day = 0 if args.day is None else args.day
    if not 0 <= day < args.days:
        print(f"--day must be between 0 and {args.days - 1}", file=sys.stderr)
        return 2
    table = shipments.shipments_table(args.seed, day, args.start_date)
    if args.write:
        where = shipments.land(table, day)
    else:
        where = shipments.write_local(table, day, args.out)
    print(f"shipments: {table.num_rows} rows -> {where}")
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    if args.shipments:
        return main_shipments(args)
    if sum([args.dry_run, args.write, args.kafka]) > 1:
        print("choose one of --dry-run, --write, --kafka", file=sys.stderr)
        return 2
    if args.kafka:
        return main_kafka(args)
    if args.write:
        return main_write(args)
    if not args.dry_run:
        print("Use --dry-run, --write --day N (beta sources) or --kafka.", file=sys.stderr)
        return 2
    cfg = make_config(args)
    totals: dict[str, list[int]] = defaultdict(lambda: [0, 0, 0])

    def on_day(i: int, day: date, changesets: list[ChangeSet]) -> None:
        for cs in changesets:
            for k, n in enumerate(cs.counts()):
                totals[cs.table][k] += n
        if not args.quiet:
            print(format_counts(i, day, changesets))

    started = time.perf_counter()
    run(cfg, [ParquetWriter(args.out)], on_day)
    print(f"\ntotals over {cfg.days} days ({time.perf_counter() - started:.1f}s) -> {args.out}")
    print(f"  {'table':<17}{'inserts':>9}{'updates':>9}{'deletes':>9}")
    for table, (a, b, c) in totals.items():
        print(f"  {table:<17}{a:>9}{b:>9}{c:>9}")
    return 0
