"""Table schemas, owning sources and keys.

Key columns keep clear names (order_id, customer_id). Less-used columns carry
unclear source-style names (ord_sts_cd, cust_flg_2, ...) on purpose, so the
Nova enrichment step later has something to decode.
"""

from __future__ import annotations

import pyarrow as pa

TS = pa.timestamp("us")
CHANGE_TS = "_change_ts"  # change time of each row; the writers add `_op` themselves

_f = pa.field

SCHEMAS: dict[str, pa.Schema] = {
    # --- Aurora PostgreSQL ---
    "orders": pa.schema(
        [
            _f("order_id", pa.int64(), nullable=False),
            _f("customer_id", pa.string()),
            _f("order_ts", TS),
            _f("total_amount", pa.float64()),  # gross item amount, before discount
            _f("discount_amount", pa.float64()),
            _f("tax_amount", pa.float64()),
            _f("shipping_amount", pa.float64()),
            _f("is_test", pa.bool_()),
            _f("ord_sts_cd", pa.string()),  # O open, C complete, X cancelled, R refunded
            _f("ord_chan_cd", pa.string()),  # W web, M mobile
            _f("ord_ref_2", pa.string()),  # promo code
            _f("updated_at", TS),
        ]
    ),
    "order_items": pa.schema(
        [
            _f("order_item_id", pa.int64(), nullable=False),
            _f("order_id", pa.int64(), nullable=False),
            _f("product_id", pa.int64()),
            _f("quantity", pa.int32()),
            _f("unit_price", pa.float64()),
            _f("item_disc_amt", pa.float64()),
            _f("line_flg_1", pa.int8()),  # gift flag
            _f("created_at", TS),
        ]
    ),
    "payments": pa.schema(
        [
            _f("payment_id", pa.int64(), nullable=False),
            _f("order_id", pa.int64(), nullable=False),
            _f("amount", pa.float64()),
            _f("payment_status", pa.string()),  # captured, failed, partially_refunded, refunded
            _f("payment_ts", TS),
            _f("refund_amount", pa.float64()),
            _f("pmt_mthd_cd", pa.string()),
            _f("pmt_rsp_cd", pa.string()),
            _f("updated_at", TS),
        ]
    ),
    "products": pa.schema(
        [
            _f("product_id", pa.int64(), nullable=False),
            _f("name", pa.string()),
            _f("category", pa.string()),
            _f("price", pa.float64()),
            _f("created_at", TS),
            _f("updated_at", TS),
            _f("prod_attr_1", pa.string()),  # brand code
            _f("prod_flg_2", pa.int8()),  # active flag
            _f("prod_wt_g", pa.int32()),
        ]
    ),
    # --- RDS MySQL ---
    "customers": pa.schema(
        [
            _f("customer_id", pa.string(), nullable=False),
            _f("full_name", pa.string()),  # PII
            _f("email", pa.string()),  # PII
            _f("phone", pa.string()),  # PII
            _f("address", pa.string()),  # PII
            _f("region", pa.string()),
            _f("segment", pa.string()),
            _f("account_status", pa.string()),  # open, closed
            _f("created_at", TS),
            _f("updated_at", TS),
            _f("cust_flg_2", pa.int8()),  # marketing opt-in
            _f("cust_src_cd", pa.string()),  # acquisition channel
        ]
    ),
    "returns_refunds": pa.schema(
        [
            _f("return_id", pa.int64(), nullable=False),
            _f("order_id", pa.int64(), nullable=False),
            _f("order_item_id", pa.int64(), nullable=False),
            _f("product_id", pa.int64()),
            _f("customer_id", pa.string()),
            _f("return_ts", TS),
            _f("return_reason", pa.string()),
            _f("return_type", pa.string()),  # return, exchange, damaged
            _f("refund_amount", pa.float64()),
            _f("refund_ts", TS),
            _f("rtn_cond_cd", pa.string()),
            _f("rtn_flg_1", pa.int8()),
            _f("updated_at", TS),
        ]
    ),
    # --- DynamoDB ---
    "carts": pa.schema(
        [
            _f("cart_id", pa.int64(), nullable=False),
            _f("customer_id", pa.string()),
            _f(
                "items",
                pa.list_(pa.struct([_f("product_id", pa.int64()), _f("quantity", pa.int32())])),
            ),
            _f("created_at", TS),
            _f("updated_at", TS),
            _f("crt_src_cd", pa.string()),
            _f("crt_flg_1", pa.int8()),  # coupon applied
        ]
    ),
    "order_status": pa.schema(
        [
            _f("order_id", pa.int64(), nullable=False),
            _f("status", pa.string()),  # placed, shipped, delivered, cancelled, refunded
            _f("placed_at", TS),
            _f("shipped_at", TS),
            _f("delivered_at", TS),
            _f("cancelled_at", TS),
            _f("updated_at", TS),
            _f("ost_rsn_cd", pa.string()),  # cancel reason
            _f("ost_carr_cd", pa.string()),  # carrier
        ]
    ),
    "sessions": pa.schema(
        [
            _f("session_id", pa.string(), nullable=False),
            _f("customer_id", pa.string()),  # null = anonymous
            _f("device", pa.string()),
            _f("region", pa.string()),
            _f("start_ts", TS),
            _f("end_ts", TS),
            _f("page_views", pa.int32()),
            _f("ses_ref_cd", pa.string()),
            _f("ses_flg_1", pa.int8()),  # bot flag
            _f("ttl_epoch", pa.int64()),  # DynamoDB TTL attribute
        ]
    ),
    # --- Kafka (raw funnel events) ---
    "funnel_events": pa.schema(
        [
            _f("event_id", pa.string(), nullable=False),
            _f("session_id", pa.string()),
            _f("event_type", pa.string()),  # view, add_cart, checkout, order
            _f("device", pa.string()),  # web, mobile
            _f("category", pa.string()),
            _f("region", pa.string()),
            _f("event_time", TS),
            _f("arrival_time", TS),
        ]
    ),
}

TABLES: tuple[str, ...] = tuple(SCHEMAS)

TABLE_SOURCE: dict[str, str] = {
    "orders": "aurora_postgres",
    "order_items": "aurora_postgres",
    "payments": "aurora_postgres",
    "products": "aurora_postgres",
    "customers": "mysql",
    "returns_refunds": "mysql",
    "carts": "dynamodb",
    "order_status": "dynamodb",
    "sessions": "dynamodb",
    "funnel_events": "kafka",
}

# Primary key columns, used by the Postgres/MySQL/DynamoDB writers in task 1.8.
KEYS: dict[str, tuple[str, ...]] = {
    "orders": ("order_id",),
    "order_items": ("order_item_id",),
    "payments": ("payment_id",),
    "products": ("product_id",),
    "customers": ("customer_id",),
    "returns_refunds": ("return_id",),
    "carts": ("cart_id",),
    "order_status": ("order_id",),
    "sessions": ("session_id",),
    "funnel_events": ("event_id",),
}

REGIONS = ("northeast", "southeast", "midwest", "southwest", "west")
CATEGORIES = ("electronics", "apparel", "home", "beauty", "sports", "toys", "books", "grocery")
SEGMENTS = ("new", "regular", "vip", "at_risk")
ORDER_STATUSES = ("placed", "shipped", "delivered", "cancelled", "refunded")


def full_schema(table: str) -> pa.Schema:
    """Table schema plus the `_change_ts` column every change row carries."""
    return SCHEMAS[table].append(pa.field(CHANGE_TS, TS, nullable=False))
