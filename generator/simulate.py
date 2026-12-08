"""Day-by-day simulation of the e-commerce app.

Orders are built from carts, so order_items match cart contents. Everything that
happens later (ship, deliver, cancel, return, refund, cleanup) is scheduled as an
event on a future day. State is kept in memory; each day yields change sets.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Any

import numpy as np

from generator import bad_data, funnel
from generator.changes import ChangeSet, DayBuffer
from generator.config import BUSY_CUSTOMER_ID, BUSY_SHARE, GeneratorConfig
from generator.schemas import CATEGORIES, REGIONS, SEGMENTS

Row = dict[str, Any]

FIRST = ("Ava", "Liam", "Noah", "Mia", "Zoe", "Ethan", "Ivy", "Leo", "Nora", "Omar", "Sana", "Raj")
LAST = ("Reyes", "Chen", "Patel", "Khan", "Smith", "Lopez", "Nguyen", "Brown", "Kim", "Silva")
STREETS = ("Oak", "Maple", "Pine", "Cedar", "Elm", "Lake", "Hill", "Park")
CITIES = ("Springfield", "Riverton", "Lakeside", "Fairview", "Georgetown", "Madison")
RETURN_REASONS = (
    "too_small",
    "too_large",
    "defective",
    "not_as_described",
    "changed_mind",
    "arrived_late",
)
PAY_METHODS = ("CC", "DC", "PP", "GC", "AP")
CARRIERS = ("UPS", "FDX", "USP", "DHL")
CANCEL_REASONS = ("CX1", "CX2", "CX3")  # customer, payment, stock
ACQ_CHANNELS = ("organic", "paid", "referral", "email")

# Rates
P_CANCEL = 0.04
P_TEST_ORDER = 0.005
P_TEST_DELETED = 0.4
P_FAILED_PAYMENT_FIRST = 0.04
P_FAILED_PAYMENT_CLEANUP = 0.15
P_ITEM_EDITED = 0.03  # before shipping: half remove a line, half change a quantity
P_ITEM_RETURNED = 0.04
P_RETURN_CANCELLED = 0.03
P_FULL_REFUND = 0.01
P_CART_UPDATED = 0.5
TAX_RATE = 0.08
FREE_SHIPPING_FROM = 50.0
SHIPPING_FEE = 5.99
CART_TO_ORDER = 1.6  # carts created per order


@dataclass
class _Order:
    order: Row
    items: list[Row]
    pay: Row
    status: Row
    disc_ratio: float


@dataclass
class _Event:
    ts: datetime
    seq: int
    kind: str
    oid: int = 0
    payload: Any = None


@dataclass
class Simulation:
    cfg: GeneratorConfig
    rng: np.random.Generator = field(init=False)
    bad_rng: np.random.Generator = field(init=False)
    funnel_rng: np.random.Generator = field(init=False)

    def __post_init__(self) -> None:
        self.rng = np.random.default_rng([self.cfg.seed, 0])
        self.funnel_rng = np.random.default_rng([self.cfg.seed, 1])
        self.bad_rng = np.random.default_rng([self.cfg.seed, 2])
        self.counters: dict[str, int] = defaultdict(int)
        self.customers: dict[str, Row] = {}
        self.open_ids: list[str] = []  # open accounts, busy customer included
        self.products: dict[int, Row] = {}
        self.prod_ids: list[int] = []
        self.prod_w = np.ones(0)
        self.orders: dict[int, _Order] = {}
        self.returns: dict[int, Row] = {}
        self.sched: dict[int, list[_Event]] = defaultdict(list)
        self.cart_deletes: dict[int, list[Row]] = defaultdict(list)
        self.session_final: dict[int, Any] = {}  # day -> final sessions table (for TTL)
        self._seq = 0

    # ---- helpers ----
    def _next(self, name: str) -> int:
        self.counters[name] += 1
        return self.counters[name]

    def _base(self, i: int) -> datetime:
        return datetime.combine(self.cfg.date_of(i), datetime.min.time())

    def _at(self, base: datetime, secs: int | float) -> datetime:
        return base + timedelta(seconds=min(int(secs), funnel.DAY_END_S))

    def _random_ts(self, base: datetime) -> datetime:
        return self._at(base, self.rng.integers(0, 86400))

    def _day_of(self, ts: datetime) -> int:
        return (ts.date() - self.cfg.start_date).days

    def _schedule(self, ts: datetime, kind: str, oid: int = 0, payload: Any = None) -> None:
        d = self._day_of(ts)
        if d < self.cfg.days:
            self._seq += 1
            self.sched[d].append(_Event(ts, self._seq, kind, oid, payload))

    def _choice(self, options: tuple[str, ...]) -> str:
        return options[int(self.rng.integers(0, len(options)))]

    # ---- main loop ----
    def run(self) -> Iterator[tuple[int, date, list[ChangeSet]]]:
        for i in range(self.cfg.days):
            buf = DayBuffer()
            base = self._base(i)
            self._products(i, base, buf)
            self._customers(i, base, buf)
            self._cart_cleanup(i, base, buf)
            self._carts_and_orders(i, base, buf)
            self._process_events(i, buf)
            self._sessions_and_funnel(i, base, buf)
            bad_data.apply_row_switches(self.cfg, i, buf, self.bad_rng)
            day = self.cfg.date_of(i)
            changesets = buf.finish(day)
            bad_data.apply_schema_switches(self.cfg, i, changesets)
            yield i, day, changesets

    # ---- products ----
    def _new_product(self, base: datetime, ts: datetime, created: datetime) -> Row:
        pid = self._next("product")
        cat = self._choice(CATEGORIES)
        mean = {"electronics": 4.6, "home": 3.8, "sports": 3.6}.get(cat, 3.0)
        price = round(float(np.clip(self.rng.lognormal(mean, 0.6), 2.0, 900.0)), 2)
        row = {
            "product_id": pid,
            "name": f"{cat.title()} item {pid}",
            "category": cat,
            "price": price,
            "created_at": created,
            "updated_at": ts,
            "prod_attr_1": f"B{int(self.rng.integers(1, 60)):02d}",
            "prod_flg_2": 1,
            "prod_wt_g": int(self.rng.integers(50, 5000)),
        }
        self.products[pid] = row
        self.prod_ids.append(pid)
        return row

    def _products(self, i: int, base: datetime, buf: DayBuffer) -> None:
        if i == 0:
            for _ in range(self.cfg.scale.products):
                created = base - timedelta(days=int(self.rng.integers(30, 700)))
                buf.add("products", "I", self._new_product(base, created, created), base)
        else:
            n = len(self.prod_ids)
            for _ in range(int(self.rng.poisson(n * 0.003))):
                ts = self._random_ts(base)
                buf.add("products", "I", self._new_product(base, ts, ts), ts)
            for pid in self._sample(self.prod_ids, self.rng.poisson(n * 0.01)):
                row = self.products[pid]  # price change
                row["price"] = round(row["price"] * float(self.rng.uniform(0.8, 1.2)), 2)
                row["updated_at"] = self._random_ts(base)
                buf.add("products", "U", row, row["updated_at"])
            for pid in self._sample(self.prod_ids, self.rng.poisson(n * 0.002)):
                row = self.products[pid]  # category change
                row["category"] = self._choice(CATEGORIES)
                row["updated_at"] = self._random_ts(base)
                buf.add("products", "U", row, row["updated_at"])
            for pid in self._sample(self.prod_ids, self.rng.poisson(n * 0.004)):
                row = self.products.pop(pid)  # discontinued
                self.prod_ids.remove(pid)
                buf.add("products", "D", row, self._random_ts(base))
        w = 1.0 / (1.0 + np.arange(len(self.prod_ids))) ** 0.7  # a few popular products
        self.prod_w = w / w.sum()

    def _sample(self, population: list, k: int) -> list:
        k = min(int(k), len(population))
        if k <= 0:
            return []
        return [population[j] for j in self.rng.choice(len(population), size=k, replace=False)]

    # ---- customers ----
    def _new_customer(self, created: datetime, ts: datetime, cid: str | None = None) -> Row:
        n = self._next("customer")
        cid = cid or f"C{n:07d}"
        first, last = self._choice(FIRST), self._choice(LAST)
        row = {
            "customer_id": cid,
            "full_name": f"{first} {last}",
            "email": f"{first}.{last}.{n}@example.com".lower(),
            "phone": f"+1-555-{int(self.rng.integers(1_000_000, 9_999_999))}",
            "address": self._address(),
            "region": REGIONS[int(self.rng.integers(0, len(REGIONS)))],
            "segment": "new",
            "account_status": "open",
            "created_at": created,
            "updated_at": ts,
            "cust_flg_2": int(self.rng.random() < 0.6),
            "cust_src_cd": self._choice(ACQ_CHANNELS),
        }
        self.customers[cid] = row
        self.open_ids.append(cid)
        return row

    def _address(self) -> str:
        return (
            f"{int(self.rng.integers(1, 9999))} {self._choice(STREETS)} St, {self._choice(CITIES)}"
        )

    def _customers(self, i: int, base: datetime, buf: DayBuffer) -> None:
        if i == 0:
            for k in range(self.cfg.scale.customers):
                created = base - timedelta(days=int(self.rng.integers(1, 700)))
                cid = BUSY_CUSTOMER_ID if k == 0 else None
                row = self._new_customer(created, created, cid)
                if k > 0:
                    row["segment"] = self._choice(SEGMENTS)
                else:
                    row["segment"] = "vip"
                buf.add("customers", "I", row, base)
            return
        n = len(self.open_ids)
        for _ in range(int(self.rng.poisson(self.cfg.scale.customers * 0.005))):
            ts = self._random_ts(base)
            buf.add("customers", "I", self._new_customer(ts, ts), ts)
        regular = [c for c in self.open_ids if c != BUSY_CUSTOMER_ID]
        for cid in self._sample(regular, self.rng.poisson(n * 0.004)):
            row = self.customers[cid]
            row["address"] = self._address()
            row["region"] = REGIONS[int(self.rng.integers(0, len(REGIONS)))]
            row["updated_at"] = self._random_ts(base)
            buf.add("customers", "U", row, row["updated_at"])
        for cid in self._sample(regular, self.rng.poisson(n * 0.003)):
            row = self.customers[cid]
            row["segment"] = self._choice(tuple(s for s in SEGMENTS if s != row["segment"]))
            row["updated_at"] = self._random_ts(base)
            buf.add("customers", "U", row, row["updated_at"])
        for cid in self._sample(regular, self.rng.poisson(n * 0.001)):
            row = self.customers[cid]  # closed account: PII gone, orders stay
            for col in ("full_name", "email", "phone", "address"):
                row[col] = None
            row["account_status"] = "closed"
            row["updated_at"] = self._random_ts(base)
            self.open_ids.remove(cid)
            buf.add("customers", "U", row, row["updated_at"])

    def _pick_customers(self, n: int) -> list[str]:
        busy = self.rng.random(n) < BUSY_SHARE
        idx = self.rng.integers(0, len(self.open_ids), size=n)
        return [
            BUSY_CUSTOMER_ID if b else self.open_ids[j]
            for b, j in zip(busy.tolist(), idx.tolist(), strict=True)
        ]

    # ---- carts and orders ----
    def _cart_items(self) -> list[Row]:
        k = int(self.rng.choice([1, 2, 3, 4], p=[0.45, 0.3, 0.15, 0.1]))
        k = min(k, len(self.prod_ids))
        picks = self.rng.choice(len(self.prod_ids), size=k, replace=False, p=self.prod_w)
        qty = self.rng.choice([1, 2, 3], size=k, p=[0.75, 0.18, 0.07])
        return [
            {"product_id": self.prod_ids[j], "quantity": int(q)}
            for j, q in zip(picks.tolist(), qty.tolist(), strict=True)
        ]

    def _cart_cleanup(self, i: int, base: datetime, buf: DayBuffer) -> None:
        for row in self.cart_deletes.pop(i, []):  # abandoned carts expire after 2 days
            buf.add("carts", "D", row, self._random_ts(base))

    def _carts_and_orders(self, i: int, base: datetime, buf: DayBuffer) -> None:
        opd = self.cfg.scale.orders_per_day
        full = max(1, int(self.rng.normal(opd, opd * 0.05)))
        n_orders = max(1, int(full * bad_data.order_volume_factor(self.cfg, i)))
        n_carts = max(n_orders, int(full * CART_TO_ORDER))
        secs = np.sort(funnel.hour_seconds(self.rng, n_carts)).tolist()
        custs = self._pick_customers(n_carts)
        converted = set(self.rng.choice(n_carts, size=n_orders, replace=False).tolist())
        pending: list[tuple[datetime, Row]] = []
        for k in range(n_carts):
            created = self._at(base, secs[k])
            row = {
                "cart_id": self._next("cart"),
                "customer_id": custs[k],
                "items": self._cart_items(),
                "created_at": created,
                "updated_at": created,
                "crt_src_cd": "M" if self.rng.random() < 0.55 else "W",
                "crt_flg_1": int(self.rng.random() < 0.1),
            }
            buf.add("carts", "I", row, created)
            last = created
            if self.rng.random() < P_CART_UPDATED:
                last = self._at(base, secs[k] + int(self.rng.integers(30, 1200)))
                extra = self._cart_items()[0]
                if all(it["product_id"] != extra["product_id"] for it in row["items"]):
                    row["items"] = row["items"] + [extra]
                else:
                    row["items"] = [dict(it) for it in row["items"]]
                    row["items"][0]["quantity"] += 1
                row["updated_at"] = last
                buf.add("carts", "U", row, last)
            if k in converted:
                order_ts = self._at(
                    base, (last - base).total_seconds() + int(self.rng.integers(60, 900))
                )
                buf.add("carts", "D", row, order_ts)
                pending.append((order_ts, row))
            elif i + 2 < self.cfg.days:
                self.cart_deletes[i + 2].append(dict(row))
        pending.sort(key=lambda p: p[0])
        for order_ts, cart in pending:
            self._create_order(order_ts, cart, buf)

    def _create_order(self, ts: datetime, cart: Row, buf: DayBuffer) -> None:
        rng = self.rng
        oid = self._next("order")
        items = []
        gross = 0.0
        for it in cart["items"]:
            price = self.products[it["product_id"]]["price"]
            gross += price * it["quantity"]
            items.append(
                {
                    "order_item_id": self._next("order_item"),
                    "order_id": oid,
                    "product_id": it["product_id"],
                    "quantity": it["quantity"],
                    "unit_price": price,
                    "item_disc_amt": 0.0,
                    "line_flg_1": int(rng.random() < 0.05),
                    "created_at": ts,
                }
            )
        gross = round(gross, 2)
        disc_ratio = float(rng.uniform(0.05, 0.2)) if rng.random() < 0.3 else 0.0
        order = {
            "order_id": oid,
            "customer_id": cart["customer_id"],
            "order_ts": ts,
            "total_amount": gross,
            "discount_amount": 0.0,
            "tax_amount": 0.0,
            "shipping_amount": 0.0,
            "is_test": bool(rng.random() < P_TEST_ORDER),
            "ord_sts_cd": "O",
            "ord_chan_cd": cart["crt_src_cd"],
            "ord_ref_2": f"PRM{int(rng.integers(1, 30)):02d}" if disc_ratio else None,
            "updated_at": ts,
        }
        st = _Order(order, items, {}, {}, disc_ratio)
        self._reprice(st)
        failed = None
        if rng.random() < P_FAILED_PAYMENT_FIRST:
            failed = self._payment(oid, order, ts - timedelta(seconds=20), "failed", "D05")
            buf.add("payments", "I", failed, failed["payment_ts"])
            if rng.random() < P_FAILED_PAYMENT_CLEANUP:
                self._schedule(
                    ts + timedelta(days=1, seconds=int(rng.integers(0, 3600))),
                    "cleanup_payment",
                    oid,
                    failed,
                )
        st.pay = self._payment(oid, order, ts + timedelta(seconds=3), "captured", "00")
        st.status = {
            "order_id": oid,
            "status": "placed",
            "placed_at": ts,
            "shipped_at": None,
            "delivered_at": None,
            "cancelled_at": None,
            "updated_at": ts,
            "ost_rsn_cd": None,
            "ost_carr_cd": None,
        }
        self.orders[oid] = st
        buf.add("orders", "I", order, ts)
        for it in items:
            buf.add("order_items", "I", it, ts)
        buf.add("payments", "I", st.pay, st.pay["payment_ts"])
        buf.add("order_status", "I", st.status, ts)

        if order["is_test"]:
            if rng.random() < P_TEST_DELETED:
                self._schedule(ts + timedelta(hours=int(rng.integers(2, 30))), "delete_test", oid)
            return
        if rng.random() < P_CANCEL:
            self._schedule(ts + timedelta(seconds=int(rng.integers(600, 72000))), "cancel", oid)
            return
        if rng.random() < P_ITEM_EDITED:
            action = "remove" if len(items) > 1 and rng.random() < 0.5 else "qty"
            self._schedule(
                ts + timedelta(seconds=int(rng.integers(600, 21600))), "edit_item", oid, action
            )
        ship = (ts + timedelta(days=int(rng.choice([1, 2], p=[0.7, 0.3])))).replace(
            hour=int(rng.integers(6, 20)), minute=int(rng.integers(0, 60)), second=0
        )
        self._schedule(ship, "ship", oid)

    def _payment(self, oid: int, order: Row, ts: datetime, status: str, rsp: str) -> Row:
        return {
            "payment_id": self._next("payment"),
            "order_id": oid,
            "amount": round(
                order["total_amount"]
                - order["discount_amount"]
                + order["tax_amount"]
                + order["shipping_amount"],
                2,
            ),
            "payment_status": status,
            "payment_ts": ts,
            "refund_amount": None,
            "pmt_mthd_cd": self._choice(PAY_METHODS),
            "pmt_rsp_cd": rsp,
            "updated_at": ts,
        }

    def _reprice(self, st: _Order) -> None:
        """Recompute order money columns from its items."""
        o = st.order
        gross = round(sum(it["unit_price"] * it["quantity"] for it in st.items), 2)
        disc = round(gross * st.disc_ratio, 2)
        o["total_amount"] = gross
        o["discount_amount"] = disc
        o["tax_amount"] = round((gross - disc) * TAX_RATE, 2)
        o["shipping_amount"] = 0.0 if gross >= FREE_SHIPPING_FROM else SHIPPING_FEE
        for it in st.items:
            it["item_disc_amt"] = round(it["unit_price"] * it["quantity"] * st.disc_ratio, 2)

    # ---- later life of an order ----
    def _process_events(self, i: int, buf: DayBuffer) -> None:
        for ev in sorted(self.sched.pop(i, []), key=lambda e: (e.ts, e.seq)):
            getattr(self, f"_on_{ev.kind}")(ev, buf)

    def _touch_status(self, st: _Order, buf: DayBuffer, ts: datetime, status: str) -> None:
        st.status.update(status=status, updated_at=ts)
        buf.add("order_status", "U", st.status, ts)

    def _set_order_code(self, st: _Order, buf: DayBuffer, ts: datetime, code: str) -> None:
        st.order.update(ord_sts_cd=code, updated_at=ts)
        buf.add("orders", "U", st.order, ts)

    def _refund_payment(self, st: _Order, buf: DayBuffer, ts: datetime, amount: float) -> None:
        p = st.pay
        total = round((p["refund_amount"] or 0.0) + amount, 2)
        p["refund_amount"] = min(total, p["amount"])
        p["payment_status"] = "refunded" if total >= p["amount"] - 0.01 else "partially_refunded"
        p["updated_at"] = ts
        buf.add("payments", "U", p, ts)

    def _on_ship(self, ev: _Event, buf: DayBuffer) -> None:
        st = self.orders.get(ev.oid)
        if not st or st.status["status"] != "placed":
            return
        st.status.update(shipped_at=ev.ts, ost_carr_cd=self._choice(CARRIERS))
        self._touch_status(st, buf, ev.ts, "shipped")
        days = int(self.rng.integers(1, 5))
        self._schedule(
            ev.ts + timedelta(days=days, minutes=int(self.rng.integers(0, 600))), "deliver", ev.oid
        )

    def _on_deliver(self, ev: _Event, buf: DayBuffer) -> None:
        st = self.orders.get(ev.oid)
        if not st or st.status["status"] != "shipped":
            return
        st.status["delivered_at"] = ev.ts
        self._touch_status(st, buf, ev.ts, "delivered")
        self._set_order_code(st, buf, ev.ts, "C")
        if st.order["is_test"]:
            return
        for it in st.items:
            if self.rng.random() < P_ITEM_RETURNED:
                when = ev.ts + timedelta(
                    days=int(self.rng.integers(1, 26)), seconds=int(self.rng.integers(0, 40000))
                )
                self._schedule(when, "return", ev.oid, it)
        if self.rng.random() < P_FULL_REFUND:
            self._schedule(
                ev.ts + timedelta(days=int(self.rng.integers(2, 11))), "full_refund", ev.oid
            )

    def _on_cancel(self, ev: _Event, buf: DayBuffer) -> None:
        st = self.orders.get(ev.oid)
        if not st or st.status["status"] != "placed":
            return
        st.status.update(cancelled_at=ev.ts, ost_rsn_cd=self._choice(CANCEL_REASONS))
        self._touch_status(st, buf, ev.ts, "cancelled")
        self._set_order_code(st, buf, ev.ts, "X")
        self._refund_payment(st, buf, ev.ts, st.pay["amount"])

    def _on_full_refund(self, ev: _Event, buf: DayBuffer) -> None:
        st = self.orders.get(ev.oid)
        if not st or st.status["status"] != "delivered":
            return
        self._touch_status(st, buf, ev.ts, "refunded")
        self._set_order_code(st, buf, ev.ts, "R")
        self._refund_payment(st, buf, ev.ts, st.pay["amount"])

    def _on_edit_item(self, ev: _Event, buf: DayBuffer) -> None:
        st = self.orders.get(ev.oid)
        if not st or st.status["status"] != "placed":
            return
        if ev.payload == "remove" and len(st.items) > 1:
            buf.add("order_items", "D", st.items.pop(), ev.ts)
            self._reprice(st)
        else:
            item = st.items[int(self.rng.integers(0, len(st.items)))]
            item["quantity"] += 1
            self._reprice(st)
            buf.add("order_items", "U", item, ev.ts)
        st.order["updated_at"] = ev.ts
        buf.add("orders", "U", st.order, ev.ts)
        st.pay["amount"] = round(
            st.order["total_amount"]
            - st.order["discount_amount"]
            + st.order["tax_amount"]
            + st.order["shipping_amount"],
            2,
        )
        st.pay["updated_at"] = ev.ts
        buf.add("payments", "U", st.pay, ev.ts)

    def _on_cleanup_payment(self, ev: _Event, buf: DayBuffer) -> None:
        buf.add("payments", "D", ev.payload, ev.ts)

    def _on_delete_test(self, ev: _Event, buf: DayBuffer) -> None:
        st = self.orders.pop(ev.oid, None)
        if not st:
            return
        for it in st.items:
            buf.add("order_items", "D", it, ev.ts)
        buf.add("payments", "D", st.pay, ev.ts)
        buf.add("order_status", "D", st.status, ev.ts)
        buf.add("orders", "D", st.order, ev.ts)

    def _on_return(self, ev: _Event, buf: DayBuffer) -> None:
        st = self.orders.get(ev.oid)
        if not st:
            return
        item = ev.payload
        rtype = str(self.rng.choice(["return", "exchange", "damaged"], p=[0.85, 0.08, 0.07]))
        reason = "damaged_in_transit" if rtype == "damaged" else self._choice(RETURN_REASONS)
        row = {
            "return_id": self._next("return"),
            "order_id": ev.oid,
            "order_item_id": item["order_item_id"],
            "product_id": item["product_id"],
            "customer_id": st.order["customer_id"],
            "return_ts": ev.ts,
            "return_reason": reason,
            "return_type": rtype,
            "refund_amount": None,
            "refund_ts": None,
            "rtn_cond_cd": self._choice(("N", "U", "D")),
            "rtn_flg_1": int(self.rng.random() < 0.1),
            "updated_at": ev.ts,
        }
        self.returns[row["return_id"]] = row
        buf.add("returns_refunds", "I", row, ev.ts)
        later = ev.ts + timedelta(
            days=int(self.rng.integers(2, 7)), seconds=int(self.rng.integers(0, 40000))
        )
        kind = "return_cancel" if self.rng.random() < P_RETURN_CANCELLED else "refund"
        self._schedule(later, kind, ev.oid, row["return_id"])

    def _on_refund(self, ev: _Event, buf: DayBuffer) -> None:
        row = self.returns.get(ev.payload)
        st = self.orders.get(ev.oid)
        if not row or not st:
            return
        line = next((it for it in st.items if it["order_item_id"] == row["order_item_id"]), None)
        paid = (line["unit_price"] * line["quantity"] - line["item_disc_amt"]) if line else 0.0
        if row["return_type"] == "exchange":
            amount = 0.0  # swapped for another item, nothing refunded
        elif row["return_type"] == "damaged":
            amount = round(paid, 2)
        else:  # partial refund: restocking fee or part of the quantity
            amount = round(paid * float(self.rng.uniform(0.5, 1.0)), 2)
        row.update(refund_amount=amount, refund_ts=ev.ts, updated_at=ev.ts)
        buf.add("returns_refunds", "U", row, ev.ts)
        if amount > 0:
            self._refund_payment(st, buf, ev.ts, amount)

    def _on_return_cancel(self, ev: _Event, buf: DayBuffer) -> None:
        row = self.returns.pop(ev.payload, None)
        if row:
            buf.add("returns_refunds", "D", row, ev.ts)

    # ---- sessions and funnel ----
    def _sessions_and_funnel(self, i: int, base: datetime, buf: DayBuffer) -> None:
        fd = funnel.generate_day(self.funnel_rng, self.cfg, i, base, self.open_ids)
        buf.add_table("sessions", "I", fd.sessions_inserts)
        buf.add_table("sessions", "U", fd.sessions_updates)
        buf.add_table("funnel_events", "I", fd.events)
        self.session_final[i] = fd.sessions_final
        old = self.session_final.pop(i - funnel.SESSION_TTL_DAYS, None)
        if old is not None:  # DynamoDB TTL removes sessions 30 days after they started
            ttl_ts = _plus_days(old.column("start_ts"), funnel.SESSION_TTL_DAYS)
            buf.add_table(
                "sessions",
                "D",
                old.set_column(old.schema.get_field_index("_change_ts"), "_change_ts", ttl_ts),
            )


def _plus_days(col: Any, days: int) -> Any:
    import pyarrow as pa
    import pyarrow.compute as pc

    shifted = pc.add(col, pa.scalar(timedelta(days=days), type=pa.duration("us")))
    return shifted


def simulate(cfg: GeneratorConfig) -> Iterator[tuple[int, date, list[ChangeSet]]]:
    """Yield (day_index, date, change sets for every table) for each simulated day."""
    return Simulation(cfg).run()
