"""One small landing file for the `shipments` source (config/sources/shipments.json).

    python -m generator --shipments --dry-run [--day N]   # local file under --out
    python -m generator --shipments --write [--day N]     # one file into beta's landing bucket

Synthetic: SHIPMENTS_PER_FILE shipments of one day, the same for the same seed and day.
"""

from __future__ import annotations

import io
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from generator import sources

PREFIX = "files/shipping/shipments/"  # the input path in config/sources/shipments.json
SHIPMENTS_PER_FILE = 100
CARRIERS = ("northwind", "bluecrate", "parcelfox")  # made-up carriers
_TS = pa.timestamp("us", tz="UTC")
SCHEMA = pa.schema(
    [
        ("op", pa.string()),
        ("changed_at", _TS),
        ("change_seq", pa.string()),
        ("shipment_id", pa.int64()),
        ("order_id", pa.int64()),
        ("carrier", pa.string()),
        ("shipped_at", _TS),
        ("delivered_at", _TS),  # NULL while in transit
        ("status", pa.string()),  # in_transit, delivered
    ]
)


def shipments_table(seed: int, day_index: int, start: date) -> pa.Table:
    rng = np.random.default_rng([seed, day_index])
    midnight = datetime.combine(start + timedelta(days=day_index), time(), tzinfo=UTC)
    rows = []
    for i in range(SHIPMENTS_PER_FILE):
        number = day_index * SHIPMENTS_PER_FILE + i + 1
        shipped = midnight + timedelta(seconds=int(rng.integers(0, 86_400)))
        delivered = None
        if rng.random() < 0.7:
            delivered = shipped + timedelta(hours=int(rng.integers(12, 96)))
        rows.append(
            {
                "op": "I",
                "changed_at": delivered or shipped,
                "change_seq": str(number),
                "shipment_id": number,
                "order_id": number,
                "carrier": CARRIERS[int(rng.integers(len(CARRIERS)))],
                "shipped_at": shipped,
                "delivered_at": delivered,
                "status": "delivered" if delivered else "in_transit",
            }
        )
    return pa.Table.from_pylist(rows, schema=SCHEMA)


def file_key(day_index: int) -> str:
    return f"{PREFIX}shipments-day{day_index:03d}.parquet"


def to_parquet_bytes(table: pa.Table) -> bytes:
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def write_local(table: pa.Table, day_index: int, out: str) -> Path:
    path = Path(out) / "landing" / file_key(day_index)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(to_parquet_bytes(table))
    return path


def land(table: pa.Table, day_index: int, s3: Any = None, sts: Any = None) -> str:
    """Put the file into beta's landing bucket; returns its s3:// path. Beta only."""
    account = (sts or sources.client("sts")).get_caller_identity()["Account"]
    bucket = sources.require_beta(f"edp-beta-landing-{account}")
    key = file_key(day_index)
    (s3 or sources.client("s3")).put_object(Bucket=bucket, Key=key, Body=to_parquet_bytes(table))
    return f"s3://{bucket}/{key}"
