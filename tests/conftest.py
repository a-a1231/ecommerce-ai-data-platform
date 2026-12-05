from __future__ import annotations

import pytest

from generator.changes import ChangeSet
from generator.config import SCALES, BadSwitch, GeneratorConfig
from generator.simulate import simulate

Run = dict[str, list[ChangeSet]]  # table -> one ChangeSet per day


def collect(cfg: GeneratorConfig) -> Run:
    out: Run = {}
    for _, _, changesets in simulate(cfg):
        for cs in changesets:
            out.setdefault(cs.table, []).append(cs)
    return out


def tiny(**kw) -> GeneratorConfig:
    return GeneratorConfig(scale=SCALES["tiny"], **kw)


SHORT = {"days": 8, "bad_day": 5}  # short runs for the bad-data tests


def bad_run(switch: BadSwitch) -> Run:
    return collect(tiny(bad_data=frozenset({switch}), **SHORT))


@pytest.fixture(scope="session")
def full_run() -> Run:
    """Default 45-day run at tiny scale, no bad data."""
    return collect(tiny())


@pytest.fixture(scope="session")
def clean_short() -> Run:
    return collect(tiny(**SHORT))
