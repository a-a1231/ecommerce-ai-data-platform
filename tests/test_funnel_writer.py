"""lambdas/funnel_writer.py with a fake table and CloudWatch client. No AWS."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import funnel_writer as fw
import pytest

NOW = datetime(2026, 12, 18, 3, 0, tzinfo=UTC)
WINDOW = "2026-12-18T02:58:00Z"


def row(grain="device", device="mobile", category=None, region=None, window=WINDOW, **kw):
    base = {
        "grain": grain,
        "window_start": window,
        "window_end": "2026-12-18T02:59:00Z",
        "device": device,
        "category": category,
        "region": region,
        "view_sessions": 9,
        "add_cart_sessions": 5,
        "checkout_sessions": 4,
        "order_sessions": 3,
        "add_cart_rate": 5 / 9,
        "checkout_rate": 0.8,
        "order_rate": 0.75,
    }
    return base | kw


def event(*rows):
    return {
        "records": [
            {
                "topic": "funnel_metrics",
                "partition": 0,
                "offset": i,
                "key": "k",
                "value": json.dumps(r),
            }
            for i, r in enumerate(rows)
        ]
    }


class Table:
    def __init__(self):
        self.items = []

    def put_item(self, Item):
        self.items.append(Item)


class CW:
    def __init__(self):
        self.calls = []

    def put_metric_data(self, Namespace, MetricData):
        self.calls.append((Namespace, MetricData))


def run(*rows, now=NOW):
    t, cw = Table(), CW()
    out = fw.handle(event(*rows), table=t, cloudwatch=cw, now=now)
    return out, t, cw


def test_item_keys_counts_rates_and_ttl():
    _, t, _ = run(row())
    item = t.items[0]
    assert item["pk"] == "device#mobile" and item["sk"] == WINDOW
    assert (
        item["view_sessions"],
        item["add_cart_sessions"],
        item["checkout_sessions"],
        item["order_sessions"],
    ) == (9, 5, 4, 3)
    assert item["order_rate"] == Decimal("0.75") and isinstance(item["add_cart_rate"], Decimal)
    start = datetime(2026, 12, 18, 2, 58, tzinfo=UTC)
    assert item["expires_at"] == int((start + timedelta(days=7)).timestamp())
    assert "category" not in item and "region" not in item


def test_second_grain_pk_has_device_category_region():
    _, t, _ = run(row(grain="device_category_region", category="toys", region="west"))
    assert t.items[0]["pk"] == "device_category_region#mobile|toys|west"
    assert t.items[0]["category"] == "toys"


def test_null_rate_is_stored_as_null():
    _, t, _ = run(row(order_rate=None, checkout_sessions=0))
    assert t.items[0]["order_rate"] is None


def test_metric_only_for_device_grain_mobile():
    _, _, cw = run(
        row(),
        row(device="web"),
        row(grain="device_category_region", category="toys", region="west"),
    )
    assert len(cw.calls) == 1
    ns, data = cw.calls[0]
    assert ns == "EDP/Funnel" and len(data) == 1
    d = data[0]
    assert d["MetricName"] == "MobileCheckoutToOrder" and d["Value"] == 0.75
    assert d["Timestamp"] == datetime(2026, 12, 18, 2, 58, tzinfo=UTC)
    assert "Dimensions" not in d  # no extra dimensions


def test_null_conversion_gives_no_datapoint_but_the_item_is_written():
    out, t, cw = run(row(order_rate=None))
    assert out == {"written": 1, "metrics": 0} and len(t.items) == 1 and cw.calls == []


def test_old_or_future_windows_skip_the_metric_only():
    out, t, cw = run(row(window="2026-10-01T12:00:00Z"), row(window="2026-12-18T09:00:00Z"))
    assert out == {"written": 2, "metrics": 0} and cw.calls == []
    assert len(t.items) == 2


def test_every_message_is_written_again_on_a_replay():
    _, t, _ = run(row(), row())  # an upsert: the same key twice is fine for DynamoDB
    assert t.items[0] == t.items[1]


def test_errors_are_raised():
    class Boom(Table):
        def put_item(self, Item):
            raise RuntimeError("throttled")

    with pytest.raises(RuntimeError):
        fw.handle(event(row()), table=Boom(), cloudwatch=CW(), now=NOW)
