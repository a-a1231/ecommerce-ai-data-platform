"""Land the generator's returns_refunds in beta landing as DMS-format Parquet (test tooling).

    python scripts/land_returns.py --dry-run      # prints the plan, writes nothing
    python scripts/land_returns.py --write

Writes one CDC-style file per simulated day beta already has, under dms/returns/returns_refunds/,
laid out like the real MySQL DMS files (schema copied from the newest real dms/accounts/customers
file: same Op / _dms_change_ts / _dms_change_seq columns, MySQL types). Beta has days 0..N from the
normal loads plus the two injected days (N+1, N+2, see inject_bad_day.py). The simulation is the one
beta's orders came from (round 1 switches on N+1), so a return's order and order line exist in
beta; the returns rows themselves carry no bad data.
No RDS and no DMS are involved. Reads from S3 only; writes only with --write.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import inject_bad_day as ib  # noqa: E402

from generator import sources  # noqa: E402
from generator.config import DEFAULT_START, SCALES  # noqa: E402
from generator.simulate import simulate  # noqa: E402

TABLE = "returns_refunds"
PREFIX = "dms/returns/returns_refunds/"
REFERENCE = (
    "dms/accounts/customers/",
    "customers",
)  # a real MySQL DMS table to copy the layout from


def returns_schema():
    return ib.dms_schema(TABLE, engine="mysql")


def check_against_real(s3: Any, bucket: str) -> str:
    """The MySQL mapping must reproduce the real customers file schema; else stop."""
    prefix, table = REFERENCE
    files = [o for o in ib.real_files(ib.list_keys(s3, bucket, prefix)) if "LOAD" not in o["Key"]]
    key = files[-1]["Key"]
    import io

    real = pq.read_schema(io.BytesIO(s3.get_object(Bucket=bucket, Key=key)["Body"].read()))
    mine = ib.dms_schema(table, engine="mysql")
    if [(f.name, f.type, f.nullable) for f in real] != [(f.name, f.type, f.nullable) for f in mine]:
        raise RuntimeError(f"MySQL layout differs from the real file {key}\n{real}\n{mine}")
    return key


def day_files(
    base_day: int,
    *,
    seed: int,
    scale: str,
    start: date,
    days: int,
    now: datetime,
    only_day: int | None = None,
):
    """[(day, key, table, counts)] for every day 0..base_day+2 that has returns changes.

    only_day: keep just that day (it may be past base_day+2; the simulation is the same one).
    """
    cfg, last_day = ib.make_config(
        2, base_day, seed=seed, scale=scale, start=start, days=days, corrected=True
    )
    if only_day is not None:
        last_day = max(last_day, only_day)
    out = []
    for i, _, changesets in simulate(cfg):
        if i > last_day:
            break
        if only_day is not None and i != only_day:
            continue
        cs = next(c for c in changesets if c.table == TABLE)
        if sum(cs.counts()) == 0:
            continue
        moment = now + timedelta(seconds=i)  # later days carry later change times
        key = (
            f"{PREFIX}{moment:%Y%m%d-%H%M%S}{moment.microsecond // 1000:03d}-landed-day{i}.parquet"
        )
        out.append((i, key, ib.to_dms_table(cs, moment, returns_schema()), cs.counts()))
    return out


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Land returns_refunds as DMS-format Parquet (beta)")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--write", action="store_true")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--scale", choices=sorted(SCALES), default="small")
    p.add_argument("--days", type=int, default=45)
    p.add_argument("--day", type=int, help="land only this simulated day (one file)")
    p.add_argument("--start-date", type=date.fromisoformat, default=DEFAULT_START)
    args = p.parse_args(argv)
    if args.dry_run == args.write:
        print("choose exactly one of --dry-run or --write", file=sys.stderr)
        return 2
    s3 = sources.client("s3")
    bucket = ib.landing_bucket()
    last = ib.detect_last_day(s3, bucket, args.start_date)
    ref = check_against_real(s3, bucket)
    existing = ib.list_keys(s3, bucket, PREFIX)
    if args.day is None and existing:
        print(f"{PREFIX} already has files; not writing again", file=sys.stderr)
        return 1
    if args.day is not None and any(f"-landed-day{args.day}.parquet" in o["Key"] for o in existing):
        print(f"day {args.day} is already landed; not writing again", file=sys.stderr)
        return 1
    now = datetime.now(UTC).replace(tzinfo=None)
    files = day_files(
        last,
        seed=args.seed,
        scale=args.scale,
        start=args.start_date,
        days=args.days,
        now=now,
        only_day=args.day,
    )
    if args.day is not None and not files:
        print(f"day {args.day} has no returns changes; nothing to land", file=sys.stderr)
        return 1
    print(f"beta's newest day: {last}; layout checked against s3://{bucket}/{ref}")
    print(f"  {'day':>3}{'rows':>7}{'I':>6}{'U':>5}{'D':>4}  key")
    for day, key, table, (i, u, d) in files:
        print(f"  {day:>3}{table.num_rows:>7}{i:>6}{u:>5}{d:>4}  s3://{bucket}/{key}")
    if args.dry_run:
        print("\ndry run: nothing written")
        return 0
    for _, key, table, _ in files:
        s3.put_object(Bucket=bucket, Key=key, Body=ib.to_parquet_bytes(table))
    print(f"\nwrote {len(files)} files")
    return 0


if __name__ == "__main__":
    sys.exit(main())
