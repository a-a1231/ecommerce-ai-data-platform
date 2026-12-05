"""Run a simulation and hand each change set to the writers that accept it."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import date

from generator.changes import ChangeSet
from generator.config import GeneratorConfig
from generator.simulate import simulate
from generator.writers.base import Writer

DayCallback = Callable[[int, date, list[ChangeSet]], None]


def run(cfg: GeneratorConfig, writers: Sequence[Writer], on_day: DayCallback | None = None) -> None:
    try:
        for i, day, changesets in simulate(cfg):
            for cs in changesets:
                for w in writers:
                    if w.accepts(cs.table):
                        w.write(cs)
            if on_day:
                on_day(i, day, changesets)
    finally:
        for w in writers:
            w.close()


def run_day(
    cfg: GeneratorConfig,
    day: int,
    writers: Sequence[Writer],
    on_day: DayCallback | None = None,
) -> None:
    """Re-simulate days 0..day-1 in memory (same seed), write only `day`."""
    if not 0 <= day < cfg.days:
        raise ValueError(f"day {day} is outside 0..{cfg.days - 1}")
    try:
        for i, d, changesets in simulate(cfg):
            if i < day:
                continue
            for cs in changesets:
                for w in writers:
                    if w.accepts(cs.table):
                        w.write(cs)
            if on_day:
                on_day(i, d, changesets)
            break
    finally:
        for w in writers:
            w.close()
