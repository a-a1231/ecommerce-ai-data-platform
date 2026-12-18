"""Write funnel_metrics messages to DynamoDB (edp-<stage>-funnel-live) and one CloudWatch metric.

Invoked synchronously by scripts/lambda_forwarder.py with a batch of Kafka messages:
    {"records": [{"topic": ..., "partition": 0, "offset": 12, "key": "...", "value": "<JSON>"}]}
The value is a row Flink wrote (sql/flink/funnel.sql). For each row:
- PutItem (an upsert, so a replayed message changes nothing): pk = "<grain>#<group>",
  sk = window_start (ISO-8601), the four counts, the three conversions, expires_at = window_start
  plus 7 days (the table's TTL). group = device for grain "device", else device|category|region.
- Only for grain "device", device "mobile": metric EDP/Funnel MobileCheckoutToOrder (no
  dimensions) = order_rate (order / checkout), at the window's start time. A NULL rate gives no
  datapoint. CloudWatch takes timestamps from 14 days back to 2 hours ahead; others are skipped.
Any error is raised, so the forwarder does not commit the batch and sends it again.
boto3 is only imported inside the handler's helpers.
"""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime, timedelta
from decimal import Decimal

REGION = os.environ.get("AWS_REGION", "us-east-1")
TABLE = os.environ.get("FUNNEL_TABLE", "edp-beta-funnel-live")
NAMESPACE = "EDP/Funnel"  # keep in step with stacks/funnel.py
METRIC = "MobileCheckoutToOrder"
TTL_DAYS = 7
COUNTS = ("view_sessions", "add_cart_sessions", "checkout_sessions", "order_sessions")
RATES = ("add_cart_rate", "checkout_rate", "order_rate")
METRIC_MAX_AGE = timedelta(days=14)
METRIC_MAX_AHEAD = timedelta(hours=2)


def parse_ts(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(UTC)


def group_of(row: dict) -> str:
    if row["grain"] == "device":
        return row["device"]
    return f"{row['device']}|{row['category']}|{row['region']}"


def to_item(row: dict) -> dict:
    """The DynamoDB item of one funnel_metrics row (rates as Decimal; a NULL rate stays NULL)."""
    start = parse_ts(row["window_start"])
    item = {
        "pk": f"{row['grain']}#{group_of(row)}",
        "sk": row["window_start"],
        "grain": row["grain"],
        "window_end": row["window_end"],
        "device": row["device"],
        "expires_at": int((start + timedelta(days=TTL_DAYS)).timestamp()),
    }
    if row.get("category") is not None:
        item["category"] = row["category"]
    if row.get("region") is not None:
        item["region"] = row["region"]
    for name in COUNTS:
        item[name] = int(row[name])
    for name in RATES:
        item[name] = None if row.get(name) is None else Decimal(str(row[name]))
    return item


def metric_datum(row: dict, now: datetime) -> dict | None:
    """MobileCheckoutToOrder for a device/mobile row with a conversion, else None."""
    if row["grain"] != "device" or row["device"] != "mobile" or row.get("order_rate") is None:
        return None
    ts = parse_ts(row["window_start"])
    if ts < now - METRIC_MAX_AGE or ts > now + METRIC_MAX_AHEAD:
        return None
    return {
        "MetricName": METRIC,
        "Timestamp": ts,
        "Value": float(row["order_rate"]),
        "Unit": "None",
    }


def handle(event: dict, table=None, cloudwatch=None, now: datetime | None = None) -> dict:
    rows = [json.loads(r["value"]) for r in event.get("records", [])]
    if table is None:
        import boto3
        from botocore.config import Config

        cfg = Config(retries={"max_attempts": 10, "mode": "adaptive"})
        table = boto3.resource("dynamodb", region_name=REGION, config=cfg).Table(TABLE)
    now = now or datetime.now(UTC)
    for row in rows:
        table.put_item(Item=to_item(row))
    data = [d for d in (metric_datum(r, now) for r in rows) if d]
    if data:
        if cloudwatch is None:
            import boto3

            cloudwatch = boto3.client("cloudwatch", region_name=REGION)
        cloudwatch.put_metric_data(Namespace=NAMESPACE, MetricData=data)
    return {"written": len(rows), "metrics": len(data)}


def handler(event, context=None):
    result = handle(event)
    print(json.dumps(result))
    return result
