"""Command line: python -m generator --dry-run --days 45 --seed 42 --scale small"""

from __future__ import annotations

import argparse
import sys
import time
from collections import defaultdict
from collections.abc import Sequence
from datetime import date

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
    p.add_argument("--day", type=int, help="0-based day to write (with --write)")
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
    """The three real writers (beta only). funnel_events has none: Kafka comes later."""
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
        print("  (funnel_events is not written: Kafka comes later)")

    started = time.perf_counter()
    run_day(cfg, args.day, build_cloud_writers(), on_day)
    print(f"\nwrote day {args.day} to the beta sources in {time.perf_counter() - started:.1f}s")
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    if args.dry_run and args.write:
        print("choose --dry-run or --write, not both", file=sys.stderr)
        return 2
    if args.write:
        return main_write(args)
    if not args.dry_run:
        print("Use --dry-run (local Parquet) or --write --day N (beta sources).", file=sys.stderr)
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
