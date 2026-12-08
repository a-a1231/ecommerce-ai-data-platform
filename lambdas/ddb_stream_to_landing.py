"""DynamoDB Streams -> landing: one JSON Lines file per batch of changes."""
import datetime as dt
import json
import os
import uuid
from decimal import Decimal

import boto3
from boto3.dynamodb.types import TypeDeserializer

S3 = boto3.client("s3")
BUCKET = os.environ["LANDING_BUCKET"]
OPS = {"INSERT": "I", "MODIFY": "U", "REMOVE": "D"}
_unwrapper = TypeDeserializer()


def unwrap(image):
    """DynamoDB JSON {"items": {"N": "3"}} -> plain {"items": 3}."""
    return {name: _unwrapper.deserialize(value) for name, value in (image or {}).items()}


def _plain(value):
    """JSON can't write Decimal: whole numbers -> int, others -> float."""
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    return str(value)


def to_row(record):
    """One stream record -> one landing row."""
    change = record["dynamodb"]
    op = OPS[record["eventName"]]
    row = unwrap(change["Keys"] if op == "D" else change["NewImage"])
    row["Op"] = op
    row["_change_ts"] = dt.datetime.fromtimestamp(
        change["ApproximateCreationDateTime"], dt.timezone.utc
    ).isoformat()
    row["_seq"] = change["SequenceNumber"]
    return row


def handler(event, context):
    """Called by AWS with a batch of stream records from one table."""
    records = event["Records"]
    table = records[0]["eventSourceARN"].split("/")[1]
    rows = [to_row(r) for r in records]
    now = dt.datetime.now(dt.timezone.utc)
    key = f"ddb/{table}/{now:%Y/%m/%d}/{now:%H%M%S}-{uuid.uuid4().hex[:8]}.jsonl"
    body = "\n".join(json.dumps(r, default=_plain) for r in rows)
    S3.put_object(Bucket=BUCKET, Key=key, Body=body.encode("utf-8"))
    return {"table": table, "rows": len(rows), "key": key}
