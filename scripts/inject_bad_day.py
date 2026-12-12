"""Inject a bad day into beta (test tooling, beta only).

    python scripts/inject_bad_day.py --round 1 --dry-run   # prints the plan, writes nothing
    python scripts/inject_bad_day.py --round 1 --write
    python scripts/inject_bad_day.py --round 2 --write

The day is the NEXT simulated day after what beta already has (found from the newest
non-injected DMS orders file), made with the generator's bad-data switches and the same
seed/scale as beta:

  round 1: half_volume, new_status_value, duplicate_id, empty_customer_id on day N+1
  round 2: renamed_column on day N+2 (the simulation also keeps round 1's switches on N+1,
           so order ids continue exactly as they did after round 1)

order_status changes go to the beta DynamoDB table through DynamoDBWriter (stream -> Lambda ->
landing). orders, order_items and payments changes go to the beta landing bucket as Parquet
files laid out like the DMS CDC files (same key prefix, columns, types), with `injected` in the
file name. No RDS and no DMS are involved. Reads from S3 only; writes only with --write.
"""

from __future__ import annotations

import argparse
import io
import sys
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from generator import bad_data, sources  # noqa: E402
from generator.changes import OPS, ChangeSet  # noqa: E402
from generator.config import DEFAULT_START, SCALES, BadSwitch, GeneratorConfig  # noqa: E402
from generator.schemas import CHANGE_TS, SCHEMAS  # noqa: E402
from generator.simulate import simulate  # noqa: E402
from generator.writers.sql import ordered_rows  # noqa: E402

ROUND_SWITCHES: dict[int, tuple[BadSwitch, ...]] = {
    1: (
        BadSwitch.HALF_VOLUME,
        BadSwitch.NEW_STATUS_VALUE,
        BadSwitch.DUPLICATE_ID,
        BadSwitch.EMPTY_CUSTOMER_ID,
    ),
    2: (BadSwitch.RENAMED_COLUMN,),
}
# table -> DMS landing prefix (matches config/sources/*.json)
DMS_PREFIX = {
    "orders": "dms/orders/orders/",
    "order_items": "dms/orders/order_items/",
    "payments": "dms/payments/payments/",
}
DDB_TABLE = "order_status"
INJECTED = "injected"
SEQ_COUNTER_DIGITS = 19


# ---------- file layout ----------


def _dms_type(t: pa.DataType, engine: str = "postgres") -> pa.DataType:
    """How DMS lands a source type in Parquet (copied from the real files).

    PostgreSQL smallint becomes int16; MySQL tinyint stays int8 (checked on dms/accounts/customers).
    """
    if pa.types.is_boolean(t):
        return pa.string()  # 'true' / 'false'
    if pa.types.is_int8(t):
        return pa.int8() if engine == "mysql" else pa.int16()
    if pa.types.is_timestamp(t):
        return pa.timestamp("us", tz="UTC")
    return t


def dms_schema(
    table: str, renamed: tuple[str, str] | None = None, engine: str = "postgres"
) -> pa.Schema:
    """Op, _dms_change_ts, the table's columns, _dms_change_seq: the DMS CDC file schema."""
    fields = [pa.field("Op", pa.string()), pa.field("_dms_change_ts", pa.string(), nullable=False)]
    for f in SCHEMAS[table]:
        name = renamed[1] if renamed and f.name == renamed[0] else f.name
        fields.append(pa.field(name, _dms_type(f.type, engine)))
    fields.append(pa.field("_dms_change_seq", pa.string()))
    return pa.schema(fields)


def dms_ts(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%d %H:%M:%S.%f")


def dms_seq(moment: datetime, counter: int) -> str:
    """16-digit time (to hundredths) + 19-digit counter, like the real _dms_change_seq."""
    return f"{moment:%Y%m%d%H%M%S}{moment.microsecond // 10000:02d}" + str(counter).zfill(
        SEQ_COUNTER_DIGITS
    )


def to_dms_table(cs: ChangeSet, now: datetime, schema: pa.Schema | None = None) -> pa.Table:
    """One ChangeSet -> the rows of one DMS CDC file.

    Rows are in change order. The DMS change time is wall-clock `now` plus one microsecond per
    distinct simulated change time, so order (and a duplicate's +1 s) survives and every row is
    newer than anything already landed.
    """
    rows = ordered_rows(cs)
    ranks = {ts: i for i, ts in enumerate(sorted({r[CHANGE_TS] for _, r in rows}))}
    renamed = next(
        (
            (old, new)
            for old, new in [bad_data.RENAMED]
            if new in cs.inserts.column_names and old not in cs.inserts.column_names
        ),
        None,
    )
    schema = schema or dms_schema(cs.table, renamed)
    data: dict[str, list[Any]] = {n: [] for n in schema.names}
    for counter, (op, row) in enumerate(rows, start=1):
        moment = now + timedelta(microseconds=ranks[row[CHANGE_TS]])
        data["Op"].append(op)
        data["_dms_change_ts"].append(dms_ts(moment))
        data["_dms_change_seq"].append(dms_seq(moment, counter))
        for name in schema.names[2:-1]:
            data[name].append(row[name])
    columns = {
        n: pa.array(
            data[n],
            type=cs.inserts.schema.field(n).type if n in cs.inserts.column_names else pa.string(),
        )
        for n in schema.names
    }
    return pa.table(columns).cast(schema)


def file_key(table: str, now: datetime, round_no: int, corrected: bool = False) -> str:
    stamp = f"{now:%Y%m%d-%H%M%S}{now.microsecond // 1000:03d}"
    tag = f"round{round_no}-corrected" if corrected else f"round{round_no}"
    return f"{DMS_PREFIX[table]}{stamp}-{INJECTED}-{tag}.parquet"


def to_parquet_bytes(t: pa.Table) -> bytes:
    """Uncompressed, format 2.6, no Arrow schema metadata: what the DMS files are."""
    buf = io.BytesIO()
    pq.write_table(t, buf, compression="none", version="2.6", store_schema=False)
    return buf.getvalue()


# ---------- simulation and switch counts ----------


@dataclass
class Plan:
    round_no: int
    day: int
    day_date: date
    changesets: dict[str, ChangeSet]
    touched: dict[BadSwitch, int]
    notes: list[str] = field(default_factory=list)


def make_config(
    round_no: int,
    base_day: int,
    *,
    seed: int,
    scale: str,
    start: date,
    days: int,
    corrected: bool = False,
) -> tuple[GeneratorConfig, int]:
    """(config, the day to write). Round 2 keeps round 1's switches on their day.

    corrected: round 2 without renamed_column (the same day's data, columns as normal).
    """
    r1_day = base_day + 1
    pairs = [(s, r1_day) for s in ROUND_SWITCHES[1]]
    if round_no == 2 and not corrected:
        pairs += [(s, base_day + 2) for s in ROUND_SWITCHES[2]]
    target = base_day + round_no
    switches = frozenset(s for s, _ in pairs)
    cfg = GeneratorConfig(
        seed=seed,
        days=days,
        scale=SCALES[scale],
        start_date=start,
        bad_data=switches,
        bad_day=r1_day,
        bad_days=tuple(pairs),
    )
    return cfg, target


def _day_changes(cfg: GeneratorConfig, day: int) -> dict[str, ChangeSet]:
    for i, _, changesets in simulate(cfg):
        if i == day:
            return {cs.table: cs for cs in changesets}
    raise ValueError(f"day {day} not simulated")


def count_touched(round_no: int, cs: dict[str, ChangeSet], baseline_orders: int) -> dict:
    """Rows each switch touches on the written day, counted from the data itself."""
    out: dict[BadSwitch, int] = {}
    orders, status = cs["orders"], cs["order_status"]
    if round_no == 1:
        ids = orders.inserts.column("order_id").to_pylist()
        out[BadSwitch.HALF_VOLUME] = baseline_orders - len(set(ids))  # orders removed
        out[BadSwitch.NEW_STATUS_VALUE] = (
            status.inserts.column("status").to_pylist().count(bad_data.UNKNOWN_STATUS)
        )
        out[BadSwitch.DUPLICATE_ID] = len(ids) - len(set(ids))  # extra copies
        out[BadSwitch.EMPTY_CUSTOMER_ID] = (
            orders.inserts.column("customer_id").to_pylist().count("")
        )
    else:
        old, new = bad_data.RENAMED
        out[BadSwitch.RENAMED_COLUMN] = sum(
            orders.by_op(op).num_rows for op in OPS if new in orders.by_op(op).column_names
        )
    return out


def build_plan(
    round_no: int,
    base_day: int,
    *,
    seed: int = 42,
    scale: str = "small",
    start: date = DEFAULT_START,
    days: int = 45,
    corrected: bool = False,
) -> Plan:
    cfg, target = make_config(
        round_no, base_day, seed=seed, scale=scale, start=start, days=days, corrected=corrected
    )
    cs = _day_changes(cfg, target)
    baseline = 0
    if round_no == 1:
        clean = GeneratorConfig(seed=seed, days=days, scale=SCALES[scale], start_date=start)
        baseline = _day_changes(clean, target)["orders"].inserts.num_rows
    touched = {} if corrected else count_touched(round_no, cs, baseline)
    return Plan(round_no, target, cfg.date_of(target), cs, touched)


# ---------- reading beta (read-only) ----------


def landing_bucket(sts: Any = None) -> str:
    account = (sts or sources.client("sts")).get_caller_identity()["Account"]
    return sources.require_beta(f"edp-beta-landing-{account}")


def list_keys(s3: Any, bucket: str, prefix: str) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        out += page.get("Contents", [])
    return out


def real_files(objs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return sorted((o for o in objs if INJECTED not in o["Key"]), key=lambda o: o["Key"])


def read_parquet(s3: Any, bucket: str, key: str, columns: list[str] | None = None) -> pa.Table:
    body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    return pq.read_table(io.BytesIO(body), columns=columns)


def detect_last_day(s3: Any, bucket: str, start: date) -> int:
    """Newest day beta's orders cover = latest order_ts day in the newest real CDC file."""
    files = [
        o for o in real_files(list_keys(s3, bucket, DMS_PREFIX["orders"])) if "LOAD" not in o["Key"]
    ] or real_files(list_keys(s3, bucket, DMS_PREFIX["orders"]))
    if not files:
        raise RuntimeError("no real DMS orders files in the landing bucket")
    t = read_parquet(s3, bucket, files[-1]["Key"], ["order_ts"])
    last = max(v for v in t.column("order_ts").to_pylist() if v is not None)
    return (last.date() - start).days


def check_real_schemas(s3: Any, bucket: str) -> dict[str, str]:
    """Each table's built schema must equal the newest real CDC file's schema (else stop)."""
    seen = {}
    for table, prefix in DMS_PREFIX.items():
        files = [o for o in real_files(list_keys(s3, bucket, prefix)) if "LOAD" not in o["Key"]]
        key = files[-1]["Key"]
        body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
        real = pq.read_schema(io.BytesIO(body))
        mine = dms_schema(table)
        if [(f.name, f.type) for f in real] != [(f.name, f.type) for f in mine]:
            raise RuntimeError(
                f"{table}: real file schema differs from the built one\n{real}\n{mine}"
            )
        seen[table] = key
    return seen


def existing_injected(s3: Any, bucket: str, round_no: int, corrected: bool = False) -> list[str]:
    tag = f"{INJECTED}-round{round_no}" + ("-corrected" if corrected else ".parquet")
    return [
        o["Key"] for p in DMS_PREFIX.values() for o in list_keys(s3, bucket, p) if tag in o["Key"]
    ]


# ---------- output ----------


def describe(plan: Plan, bucket: str, now: datetime) -> str:
    lines = [
        f"round {plan.round_no}: simulated day {plan.day} ({plan.day_date}), "
        f"switches: {', '.join(s.value for s in ROUND_SWITCHES[plan.round_no])}",
        f"landing bucket: {bucket}",
        "",
        f"  {'table':<14}{'rows':>7}{'I':>7}{'U':>6}{'D':>5}  target",
    ]
    for table in (*DMS_PREFIX, DDB_TABLE):
        cs = plan.changesets[table]
        i, u, d = cs.counts()
        if table == DDB_TABLE:
            target = (
                f"DynamoDB {sources.TARGETS[table].name} via DynamoDBWriter "
                f"({i + u} PutItem, {d} DeleteItem); stream -> Lambda -> "
                f"s3://{bucket}/ddb/{sources.TARGETS[table].name}/{now:%Y/%m/%d}/<time>-<id>.jsonl"
            )
        else:
            target = f"1 file: s3://{bucket}/{file_key(table, now, plan.round_no)}"
        lines.append(f"  {table:<14}{i + u + d:>7}{i:>7}{u:>6}{d:>5}  {target}")
    lines += ["", "rows touched per switch:"]
    for sw, n in plan.touched.items():
        lines.append(f"  {sw.value:<20}{n:>6}  {SWITCH_MEANING[sw]}")
    lines += [f"  {n}" for n in plan.notes]
    return "\n".join(lines)


SWITCH_MEANING = {
    BadSwitch.HALF_VOLUME: "orders missing against a normal day (volume halved)",
    BadSwitch.NEW_STATUS_VALUE: f"order_status inserts set to status {bad_data.UNKNOWN_STATUS!r}",
    BadSwitch.DUPLICATE_ID: "extra copies of an order_id (orders inserts)",
    BadSwitch.EMPTY_CUSTOMER_ID: "orders inserts with customer_id = ''",
    BadSwitch.RENAMED_COLUMN: f"orders rows with {bad_data.RENAMED[0]} named {bad_data.RENAMED[1]}",
}


def write_all(
    plan: Plan, s3: Any, bucket: str, now: datetime, corrected: bool = False
) -> list[str]:
    """Land the three Parquet files, then write order_status to DynamoDB.

    corrected: only the orders file (columns as normal); order_status and the others are left.
    """
    from generator.writers import DynamoDBWriter

    keys = []
    for table in ("orders",) if corrected else DMS_PREFIX:
        key = file_key(table, now, plan.round_no, corrected)
        body = to_parquet_bytes(to_dms_table(plan.changesets[table], now))
        s3.put_object(Bucket=bucket, Key=key, Body=body)
        keys.append(key)
    if corrected:
        return keys
    w = DynamoDBWriter()
    try:
        w.write(plan.changesets[DDB_TABLE])
    finally:
        w.close()
    return keys


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Inject a bad day into beta (test tooling)")
    p.add_argument("--round", type=int, choices=(1, 2), required=True)
    p.add_argument("--dry-run", action="store_true", help="print the plan, write nothing")
    p.add_argument(
        "--write", action="store_true", help="write to the beta landing bucket + DynamoDB"
    )
    p.add_argument(
        "--corrected-orders",
        action="store_true",
        help="round 2 only: write just the orders file with total_amount (no rename)",
    )
    p.add_argument("--last-day", type=int, help="beta's newest day (default: read from landing)")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--scale", choices=sorted(SCALES), default="small")
    p.add_argument("--days", type=int, default=45)
    p.add_argument("--start-date", type=date.fromisoformat, default=DEFAULT_START)
    return p.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    if args.dry_run == args.write:
        print("choose exactly one of --dry-run or --write", file=sys.stderr)
        return 2
    if args.corrected_orders and args.round != 2:
        print("--corrected-orders is for --round 2", file=sys.stderr)
        return 2
    s3 = sources.client("s3")
    bucket = landing_bucket()
    base = args.last_day
    if base is None:
        base = detect_last_day(s3, bucket, args.start_date)
    check_real_schemas(s3, bucket)
    plan = build_plan(
        args.round,
        base,
        seed=args.seed,
        scale=args.scale,
        start=args.start_date,
        days=args.days,
        corrected=args.corrected_orders,
    )
    now = datetime.now(UTC).replace(tzinfo=None)
    plan.notes.append(f"beta's newest day: {base} ({args.start_date + timedelta(days=base)})")
    already = existing_injected(s3, bucket, args.round, corrected=args.corrected_orders)
    if already:
        print(f"round {args.round} is already injected: {already}", file=sys.stderr)
        return 1
    r1 = existing_injected(s3, bucket, 1)
    if args.round == 2 and not r1:
        msg = "round 1 is not injected yet (round 2 needs it before --write)"
        if args.write:
            print(msg, file=sys.stderr)
            return 1
        plan.notes.append(f"note: {msg}")
    print(describe(plan, bucket, now))
    if args.dry_run:
        print("\ndry run: nothing written")
        return 0
    keys = write_all(plan, s3, bucket, now, corrected=args.corrected_orders)
    print("\nwritten:", *keys, sep="\n  ")
    return 0


if __name__ == "__main__":
    sys.exit(main())
