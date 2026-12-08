"""The 5 bad-data switches. Each fires on one day (`cfg.bad_day`) and only when flagged.

Bad-data randomness uses its own RNG so a switch never shifts the normal data.
"""

from __future__ import annotations

from datetime import timedelta

import numpy as np

from generator.changes import ChangeSet, DayBuffer
from generator.config import BadSwitch, GeneratorConfig

UNKNOWN_STATUS = "on_hold"  # not in placed/shipped/delivered/cancelled/refunded
RENAMED = ("total_amount", "order_total")
DUPLICATE_SHARE = 0.02
EMPTY_CUSTOMER_SHARE = 0.05
UNKNOWN_STATUS_SHARE = 0.05
MIN_AFFECTED = 3


def order_volume_factor(cfg: GeneratorConfig, day_index: int) -> float:
    """half_volume: the day's order volume is halved."""
    return 0.5 if cfg.bad_active(BadSwitch.HALF_VOLUME, day_index) else 1.0


def _pick(rng: np.random.Generator, n: int, share: float) -> list[int]:
    if n == 0:
        return []
    k = min(n, max(MIN_AFFECTED, int(n * share)))
    return sorted(rng.choice(n, size=k, replace=False).tolist())


def apply_row_switches(
    cfg: GeneratorConfig, day_index: int, buf: DayBuffer, rng: np.random.Generator
) -> None:
    """empty_customer_id, duplicate_id, new_status_value: edit the day's insert rows."""
    orders = buf.rows("orders", "I")
    if cfg.bad_active(BadSwitch.EMPTY_CUSTOMER_ID, day_index):
        for j in _pick(rng, len(orders), EMPTY_CUSTOMER_SHARE):
            orders[j]["customer_id"] = ""
    if cfg.bad_active(BadSwitch.DUPLICATE_ID, day_index):
        for j in _pick(rng, len(orders), DUPLICATE_SHARE):
            dup = dict(orders[j])
            dup["_change_ts"] = dup["_change_ts"] + timedelta(seconds=1)
            orders.append(dup)
    if cfg.bad_active(BadSwitch.NEW_STATUS_VALUE, day_index):
        status = buf.rows("order_status", "I")
        for j in _pick(rng, len(status), UNKNOWN_STATUS_SHARE):
            status[j]["status"] = UNKNOWN_STATUS


def apply_schema_switches(
    cfg: GeneratorConfig, day_index: int, changesets: list[ChangeSet]
) -> None:
    """renamed_column: orders.total_amount arrives as orders.order_total for the day."""
    if cfg.bad_active(BadSwitch.RENAMED_COLUMN, day_index):
        for cs in changesets:
            if cs.table == "orders":
                cs.rename_column(*RENAMED)
