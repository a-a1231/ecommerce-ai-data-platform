from __future__ import annotations

import datetime

import numpy as np
import pyarrow.parquet as pq
import pytest

from generator import funnel
from generator.cli import main
from generator.config import BUSY_CUSTOMER_ID, SCALES, GeneratorConfig
from generator.schemas import KEYS, ORDER_STATUSES, SCHEMAS, TABLE_SOURCE, TABLES
from generator.writers import DynamoDBWriter, MySQLWriter, ParquetWriter, PostgresWriter
from tests.conftest import collect, tiny

# Tables that really get all three kinds of change. Others are insert-only by nature:
# funnel_events is an append-only stream; customers are closed by update, never deleted.
NO_UPDATES = {"funnel_events"}
NO_DELETES = {"funnel_events", "customers"}


def totals(run, table):
    cs = run[table]
    return (
        sum(c.inserts.num_rows for c in cs),
        sum(c.updates.num_rows for c in cs),
        sum(c.deletes.num_rows for c in cs),
    )


# ---------- counts ----------
def test_every_table_has_rows_and_the_expected_change_types(full_run):
    assert set(full_run) == set(TABLES)
    for table in TABLES:
        ins, upd, dele = totals(full_run, table)
        assert ins > 0, f"{table} has no inserts"
        if table not in NO_UPDATES:
            assert upd > 0, f"{table} has no updates"
        if table not in NO_DELETES:
            assert dele > 0, f"{table} has no deletes"


def test_busy_days_are_not_insert_only(full_run):
    for day in range(2, 45):
        cart = full_run["carts"][day]
        assert min(cart.counts()) > 0, f"carts day {day} should have I, U and D"
        assert full_run["orders"][day].counts()[1] > 0  # status changes update orders


def test_runs_all_45_days_and_about_2000_orders_a_day_at_small_scale():
    assert GeneratorConfig().days == 45
    assert GeneratorConfig().scale.orders_per_day == 2000
    assert SCALES["small"].orders_per_day == 2000


# ---------- determinism ----------
def test_same_seed_gives_identical_output():
    a, b = collect(tiny(days=6, bad_day=3)), collect(tiny(days=6, bad_day=3))
    for table in TABLES:
        for x, y in zip(a[table], b[table], strict=True):
            assert x.inserts.equals(y.inserts) and x.updates.equals(y.updates)
            assert x.deletes.equals(y.deletes)


def test_different_seed_gives_different_output():
    a, b = collect(tiny(days=3)), collect(tiny(days=3, seed=7))
    assert not a["orders"][1].inserts.equals(b["orders"][1].inserts)


def test_parquet_files_are_identical_across_runs(tmp_path):
    for name in ("one", "two"):
        assert (
            main(
                [
                    "--dry-run",
                    "--days",
                    "3",
                    "--scale",
                    "tiny",
                    "--quiet",
                    "--out",
                    str(tmp_path / name),
                ]
            )
            == 0
        )
    files = sorted(p.relative_to(tmp_path / "one") for p in (tmp_path / "one").rglob("*.parquet"))
    assert files
    for f in files:
        assert pq.read_table(tmp_path / "one" / f).equals(pq.read_table(tmp_path / "two" / f))


# ---------- bad data: off by default, one switch = one problem ----------
def test_clean_data_has_none_of_the_five_problems(clean_short):
    orders = clean_short["orders"]
    all_ins = [c.inserts for c in orders]
    ids = [i for t in all_ins for i in t.column("order_id").to_pylist()]
    assert len(ids) == len(set(ids))
    assert all(c.inserts.column("customer_id").null_count == 0 for c in orders)
    assert all("" not in c.inserts.column("customer_id").to_pylist() for c in orders)
    assert all("total_amount" in c.inserts.column_names for c in orders)
    statuses = {
        s for c in clean_short["order_status"] for s in c.inserts.column("status").to_pylist()
    }
    assert statuses <= set(ORDER_STATUSES)
    volumes = [c.inserts.num_rows for c in orders]
    assert min(volumes) > 0.8 * np.mean(volumes)


@pytest.mark.parametrize(
    "switch",
    ["half_volume", "new_status_value", "duplicate_id", "empty_customer_id", "renamed_column"],
)
def test_switch_only_affects_the_bad_day(switch):
    from generator.config import BadSwitch
    from tests.conftest import bad_run

    run = bad_run(BadSwitch(switch))
    orders = run["orders"]
    bad, others = orders[5], [c for i, c in enumerate(orders) if i != 5]

    if switch == "half_volume":
        mean_other = np.mean([c.inserts.num_rows for c in others])
        assert bad.inserts.num_rows < 0.65 * mean_other
        assert bad.inserts.num_rows > 0.35 * mean_other
    elif switch == "new_status_value":

        def unknown(cs):
            return {s for s in cs.inserts.column("status").to_pylist()} - set(ORDER_STATUSES)

        assert unknown(run["order_status"][5]) == {"on_hold"}
        assert all(not unknown(c) for i, c in enumerate(run["order_status"]) if i != 5)
    elif switch == "duplicate_id":
        ids = bad.inserts.column("order_id").to_pylist()
        assert len(ids) > len(set(ids))
        for c in others:
            col = c.inserts.column("order_id").to_pylist()
            assert len(col) == len(set(col))
    elif switch == "empty_customer_id":
        assert "" in bad.inserts.column("customer_id").to_pylist()
        for c in others:
            assert "" not in c.inserts.column("customer_id").to_pylist()
    elif switch == "renamed_column":
        for t in (bad.inserts, bad.updates, bad.deletes):
            assert "order_total" in t.column_names and "total_amount" not in t.column_names
        assert all("total_amount" in c.inserts.column_names for c in others)


def test_bad_day_must_be_inside_the_run():
    from generator.config import BadSwitch

    with pytest.raises(ValueError):
        GeneratorConfig(days=5, bad_day=9, bad_data=frozenset({BadSwitch.HALF_VOLUME}))


# ---------- shape of the data ----------
def test_one_busy_customer_places_about_5_percent_of_orders(full_run):
    ids = [i for c in full_run["orders"] for i in c.inserts.column("customer_id").to_pylist()]
    share = ids.count(BUSY_CUSTOMER_ID) / len(ids)
    assert 0.035 < share < 0.065


def test_key_columns_are_clear_and_less_used_columns_are_not():
    for table, keys in KEYS.items():
        assert all(k in SCHEMAS[table].names for k in keys)
    names = {n for s in SCHEMAS.values() for n in s.names}
    assert {"order_id", "customer_id", "ord_sts_cd", "cust_flg_2"} <= names
    assert KEYS["orders"] == ("order_id",) and KEYS["customers"] == ("customer_id",)


def test_pii_only_in_customers():
    pii = {"full_name", "email", "phone", "address"}
    for table, schema in SCHEMAS.items():
        assert (table == "customers") == bool(pii & set(schema.names))


def test_closed_accounts_lose_their_pii(full_run):
    closed = [
        r
        for c in full_run["customers"]
        for r in c.updates.to_pylist()
        if r["account_status"] == "closed"
    ]
    assert closed
    assert all(
        r["full_name"] is None and r["email"] is None and r["address"] is None for r in closed
    )


def test_order_lifecycle_and_returns(full_run):
    seen = {s for c in full_run["order_status"] for s in c.updates.column("status").to_pylist()}
    assert {"shipped", "delivered", "cancelled", "refunded"} <= seen
    returns = [r for c in full_run["returns_refunds"] for r in c.updates.to_pylist()]
    kinds = {r["return_type"] for c in full_run["returns_refunds"] for r in c.inserts.to_pylist()}
    assert kinds == {"return", "exchange", "damaged"}
    assert returns
    assert any(r["refund_amount"] and r["refund_amount"] > 0 for r in returns)  # partial refunds


def test_price_and_category_changes_over_time(full_run):
    assert totals(full_run, "products")[1] > 0


# ---------- funnel ----------
@pytest.fixture(scope="module")
def funnel_day():
    cfg = tiny()
    rng = np.random.default_rng(3)
    base = datetime.datetime(2026, 10, 5)
    return funnel.generate_day(rng, cfg, 4, base, ["C1", "C2"], n_sessions=60000, anomaly=False)


def test_funnel_columns_and_event_types(funnel_day):
    ev = funnel_day.events
    for col in ("event_id", "session_id", "device", "category", "region", "event_time"):
        assert col in ev.column_names
    assert set(ev.column("event_type").to_pylist()) == {"view", "add_cart", "checkout", "order"}
    assert set(ev.column("device").to_pylist()) == {"web", "mobile"}


def test_funnel_duplicates_and_late_events(funnel_day):
    rows = funnel_day.events.to_pylist()  # in arrival order
    ids = [r["event_id"] for r in rows]
    assert 0.015 < 1 - len(set(ids)) / len(ids) < 0.025  # ~2% duplicates
    first = {}
    for r in rows:
        first.setdefault(r["event_id"], r)
    lags = np.array([(r["arrival_time"] - r["event_time"]).total_seconds() for r in first.values()])
    assert 0.025 < (lags > 3).mean() < 0.035  # ~3% late
    assert lags.max() <= 120  # never later than 2 minutes


def _mobile_conversion(events, lo_s, hi_s):
    """Share of mobile sessions with a checkout in [lo_s, hi_s) that also have an order."""
    rows = events.to_pylist()

    def secs(t):
        return t.hour * 3600 + t.minute * 60 + t.second

    checked = {
        r["session_id"]
        for r in rows
        if r["event_type"] == "checkout"
        and r["device"] == "mobile"
        and lo_s <= secs(r["event_time"]) < hi_s
    }
    ordered = {r["session_id"] for r in rows if r["event_type"] == "order"}
    return len(checked & ordered) / len(checked)


def test_mobile_checkout_to_order_drops_below_40_percent_in_the_anomaly_window():
    cfg = tiny()
    base = datetime.datetime(2026, 10, 31)
    kw = {"n_sessions": 60000}
    bad = funnel.generate_day(np.random.default_rng(3), cfg, 30, base, ["C1"], anomaly=True, **kw)
    ok = funnel.generate_day(np.random.default_rng(3), cfg, 30, base, ["C1"], anomaly=False, **kw)
    window = (funnel.ANOMALY_START_S, funnel.ANOMALY_END_S)
    assert _mobile_conversion(bad.events, *window) < 0.40
    assert _mobile_conversion(ok.events, *window) > 0.55
    assert _mobile_conversion(bad.events, 0, 3600 * 12) > 0.55  # rest of the anomaly day is fine
    assert _mobile_conversion(bad.events, *window) < 0.40
    assert _mobile_conversion(ok.events, *window) > 0.55
    assert _mobile_conversion(bad.events, 0, 3600 * 12) > 0.55  # rest of the anomaly day is fine


# ---------- writers and CLI ----------
def test_writer_routing_and_stubs():
    pg, my, ddb = PostgresWriter(), MySQLWriter(), DynamoDBWriter()
    for table, source in TABLE_SOURCE.items():
        assert pg.accepts(table) == (source == "aurora_postgres")
        assert my.accepts(table) == (source == "mysql")
        assert ddb.accepts(table) == (source == "dynamodb")
        assert ParquetWriter().accepts(table)
    run = collect(tiny(days=1))
    with pytest.raises(NotImplementedError):
        pg.write(run["orders"][0])


def test_cli_dry_run_writes_parquet_and_prints_the_count_table(tmp_path, capsys):
    assert main(["--dry-run", "--days", "2", "--scale", "tiny", "--out", str(tmp_path)]) == 0
    out = capsys.readouterr().out
    assert "inserts" in out and "updates" in out and "deletes" in out
    f = tmp_path / "orders" / "dt=2026-10-01" / "part-0.parquet"
    t = pq.read_table(f)
    assert t.column_names[0] == "_op" and "_change_ts" in t.column_names
    assert set(t.column("_op").to_pylist()) <= {"I", "U", "D"}


def test_cli_refuses_to_run_without_dry_run(capsys):
    assert main(["--days", "1", "--scale", "tiny"]) == 2
