"""Run configuration: scale presets, seed, bad-data switches."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
from enum import StrEnum


class BadSwitch(StrEnum):
    """The 5 injected bad-data cases (docs/design.md section 2). All off by default."""

    HALF_VOLUME = "half_volume"
    NEW_STATUS_VALUE = "new_status_value"
    DUPLICATE_ID = "duplicate_id"
    EMPTY_CUSTOMER_ID = "empty_customer_id"
    RENAMED_COLUMN = "renamed_column"


@dataclass(frozen=True)
class Scale:
    name: str
    orders_per_day: int
    customers: int  # customers present on day 0 (signups add more)
    products: int  # products present on day 0


SCALES: dict[str, Scale] = {
    "tiny": Scale("tiny", orders_per_day=100, customers=400, products=100),  # tests
    "small": Scale("small", orders_per_day=2000, customers=8000, products=2000),  # default
}

# One very busy customer takes ~5% of all orders (for the later skew test).
BUSY_CUSTOMER_ID = "C0000001"
BUSY_SHARE = 0.05

# Fixed start so output never depends on the wall clock.
DEFAULT_START = date(2026, 10, 1)


@dataclass(frozen=True)
class GeneratorConfig:
    seed: int = 42
    days: int = 45
    scale: Scale = SCALES["small"]
    start_date: date = DEFAULT_START
    bad_data: frozenset[BadSwitch] = frozenset()
    bad_day: int = 40  # 0-based day index the bad-data switches fire on
    funnel_anomaly_day: int = 30  # 0-based day with the mobile checkout->order drop
    # Optional per-switch day, replacing bad_day for that switch: ((switch, day), ...).
    # Lets one simulation fire different switches on different days (test tooling).
    bad_days: tuple[tuple[BadSwitch, int], ...] = ()

    def __post_init__(self) -> None:
        if self.days < 1:
            raise ValueError("days must be >= 1")
        if self.bad_data and not 0 <= self.bad_day < self.days:
            raise ValueError(f"bad_day {self.bad_day} is outside 0..{self.days - 1}")
        for switch, day in self.bad_days:
            if not 0 <= day < self.days:
                raise ValueError(f"bad day {day} for {switch} is outside 0..{self.days - 1}")

    def date_of(self, day_index: int) -> date:
        return self.start_date + timedelta(days=day_index)

    def bad_active(self, switch: BadSwitch, day_index: int) -> bool:
        return switch in self.bad_data and day_index == dict(self.bad_days).get(
            switch, self.bad_day
        )
