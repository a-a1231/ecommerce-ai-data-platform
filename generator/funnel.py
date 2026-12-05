"""Sessions (DynamoDB) and funnel events (Kafka), generated with numpy per day.

Funnel: every session views; a share adds to cart, of those a share checks out, of
those a share orders. Raw stream quirks: ~2% duplicate events, ~3% late events
(arrival up to 2 minutes after event_time). On the anomaly day, mobile
checkout->order conversion collapses for 10 minutes (design: alert threshold 40%).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

import numpy as np
import pyarrow as pa

from generator.config import GeneratorConfig
from generator.schemas import CATEGORIES, REGIONS, TS, full_schema

ORDER_RATE = 0.0875  # share of sessions that end in an order (.25 * .5 * .70)
P_CART = 0.25
P_CHECKOUT = 0.50
P_ORDER = {"web": 0.72, "mobile": 0.70}
P_ORDER_DURING_ANOMALY = 0.15  # mobile only
ANOMALY_START_S = 20 * 3600  # 20:00-20:10, in the evening peak
ANOMALY_END_S = ANOMALY_START_S + 600
DUPLICATE_RATE = 0.02
LATE_RATE = 0.03
MAX_LATE_S = 120
SESSION_TTL_DAYS = 30
SESSION_UPDATE_SHARE = 0.4

HOUR_WEIGHTS = np.array(
    [1, 1, 1, 1, 1, 2, 3, 4, 5, 6, 6, 6, 7, 6, 6, 6, 7, 8, 9, 10, 10, 9, 5, 2], dtype=float
)
HOUR_WEIGHTS /= HOUR_WEIGHTS.sum()
REFERRERS = ("DIR", "SRH", "SOC", "EML", "ADS")
DAY_END_S = 86399


def hour_seconds(rng: np.random.Generator, n: int) -> np.ndarray:
    """Seconds since midnight, shaped like a real day (quiet night, evening peak)."""
    hours = rng.choice(24, size=n, p=HOUR_WEIGHTS)
    return hours * 3600 + rng.integers(0, 3600, size=n)


def _dt(base: datetime, secs: np.ndarray) -> np.ndarray:
    """Seconds-from-midnight (float ok) -> numpy datetime64[us]."""
    micros = (np.minimum(secs, DAY_END_S) * 1_000_000).astype("int64")
    return np.datetime64(base, "us") + micros.astype("timedelta64[us]")


def _ts_array(a: np.ndarray, null_mask: np.ndarray | None = None) -> pa.Array:
    return pa.array(a, type=TS, mask=null_mask)


@dataclass
class FunnelDay:
    sessions_inserts: pa.Table
    sessions_updates: pa.Table
    sessions_final: pa.Table  # end state, kept for the TTL delete 30 days later
    events: pa.Table


def generate_day(
    rng: np.random.Generator,
    cfg: GeneratorConfig,
    day_index: int,
    base: datetime,
    customer_ids: list[str],
    n_sessions: int | None = None,
    anomaly: bool | None = None,
) -> FunnelDay:
    if n_sessions is None:
        target = cfg.scale.orders_per_day / ORDER_RATE
        n_sessions = max(10, int(rng.normal(target, target * 0.05)))
    if anomaly is None:
        anomaly = day_index == cfg.funnel_anomaly_day
    n = n_sessions

    # --- sessions ---
    start_s = np.sort(hour_seconds(rng, n)).astype(float)
    mobile = rng.random(n) < 0.55
    device = np.where(mobile, "mobile", "web")
    region = np.array(REGIONS)[rng.choice(len(REGIONS), size=n, p=[0.22, 0.2, 0.2, 0.13, 0.25])]
    logged_in = rng.random(n) < 0.6
    cust_idx = rng.integers(0, max(1, len(customer_ids)), size=n)
    customer = [
        customer_ids[j] if (li and customer_ids) else None
        for li, j in zip(logged_in.tolist(), cust_idx.tolist(), strict=True)
    ]
    sid = [f"S{day_index:03d}-{k:06d}" for k in range(n)]
    ref = np.array(REFERRERS)[rng.integers(0, len(REFERRERS), size=n)]
    bot = (rng.random(n) < 0.02).astype(np.int8)
    ttl = (
        np.datetime64(base, "s").astype("int64")
        + start_s.astype("int64")
        + SESSION_TTL_DAYS * 86400
    )

    updated = rng.random(n) < SESSION_UPDATE_SHARE
    dur = rng.integers(30, 1800, size=n)
    views = (1 + rng.poisson(3, size=n)).astype(np.int32)
    end_s = np.where(updated, start_s + dur, np.nan)
    end_ts = np.where(np.isnan(end_s), np.datetime64("NaT"), _dt(base, np.nan_to_num(end_s)))

    def sessions_table(end: np.ndarray, pv: np.ndarray, change_s: np.ndarray, rows: np.ndarray):
        return pa.Table.from_pydict(
            {
                "session_id": [sid[k] for k in rows],
                "customer_id": [customer[k] for k in rows],
                "device": device[rows].tolist(),
                "region": region[rows].tolist(),
                "start_ts": _ts_array(_dt(base, start_s[rows])),
                "end_ts": _ts_array(end[rows], np.isnat(end[rows])),
                "page_views": pv[rows],
                "ses_ref_cd": ref[rows].tolist(),
                "ses_flg_1": bot[rows],
                "ttl_epoch": ttl[rows],
                "_change_ts": _ts_array(_dt(base, change_s[rows])),
            },
            schema=full_schema("sessions"),
        )

    all_rows = np.arange(n)
    upd_rows = np.flatnonzero(updated)
    no_end = np.full(n, np.datetime64("NaT"), dtype="datetime64[us]")
    inserts = sessions_table(no_end, np.ones(n, dtype=np.int32), start_s, all_rows)
    updates = sessions_table(end_ts, views, np.nan_to_num(end_s), upd_rows)
    final = sessions_table(end_ts, np.where(updated, views, 1).astype(np.int32), start_s, all_rows)

    # --- funnel events ---
    cart = rng.random(n) < P_CART
    chk = cart & (rng.random(n) < P_CHECKOUT)
    t_cart = start_s + rng.integers(20, 300, size=n)
    t_chk = t_cart + rng.integers(30, 400, size=n)
    p_order = np.where(mobile, P_ORDER["mobile"], P_ORDER["web"])
    if anomaly:
        in_window = mobile & (t_chk >= ANOMALY_START_S) & (t_chk < ANOMALY_END_S)
        p_order = np.where(in_window, P_ORDER_DURING_ANOMALY, p_order)
    order = chk & (rng.random(n) < p_order)
    t_ord = t_chk + rng.integers(30, 200, size=n)
    category = np.array(CATEGORIES)[rng.integers(0, len(CATEGORIES), size=n)]

    parts = []
    for etype, mask, secs in (
        ("view", np.ones(n, dtype=bool), start_s),
        ("add_cart", cart, t_cart),
        ("checkout", chk, t_chk),
        ("order", order, t_ord),
    ):
        idx = np.flatnonzero(mask)
        parts.append((np.full(idx.size, etype), idx, np.minimum(secs[idx], DAY_END_S)))
    etype_a = np.concatenate([p[0] for p in parts])
    sess_a = np.concatenate([p[1] for p in parts])
    time_a = np.concatenate([p[2] for p in parts])
    srt = np.argsort(time_a, kind="stable")
    etype_a, sess_a, time_a = etype_a[srt], sess_a[srt], time_a[srt]
    m = etype_a.size
    event_id = np.array([f"E{day_index:03d}-{k:07d}" for k in range(m)])
    arrival = time_a + rng.random(m) * 2  # normal delivery lag: under 2 s

    late = rng.random(m) < LATE_RATE
    arrival = np.where(late, time_a + rng.uniform(5, MAX_LATE_S, size=m), arrival)

    dup_idx = np.flatnonzero(rng.random(m) < DUPLICATE_RATE)
    dup_arrival = np.minimum(
        arrival[dup_idx] + rng.uniform(0.1, 30, size=dup_idx.size), time_a[dup_idx] + MAX_LATE_S
    )
    sel = np.concatenate([np.arange(m), dup_idx])
    arrival_all = np.concatenate([arrival, dup_arrival])
    order_by_arrival = np.argsort(arrival_all, kind="stable")
    sel, arrival_all = sel[order_by_arrival], arrival_all[order_by_arrival]
    s_rows = sess_a[sel]
    event_time = _dt(base, time_a[sel])
    arrival_ts = _dt(base, arrival_all)
    events = pa.Table.from_pydict(
        {
            "event_id": event_id[sel].tolist(),
            "session_id": [sid[k] for k in s_rows],
            "event_type": etype_a[sel].tolist(),
            "device": device[s_rows].tolist(),
            "category": category[s_rows].tolist(),
            "region": region[s_rows].tolist(),
            "event_time": _ts_array(event_time),
            "arrival_time": _ts_array(arrival_ts),
            "_change_ts": _ts_array(arrival_ts),
        },
        schema=full_schema("funnel_events"),
    )
    return FunnelDay(inserts, updates, final, events)
