from __future__ import annotations

import os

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


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    """Tests are offline: any real AWS or database call fails loudly.

    Tests that need a client or connection patch it themselves with a fake.
    """
    import psycopg
    import pymysql

    from generator import sources

    def blocked(*args, **kwargs):
        raise AssertionError("a test tried to reach AWS or a database; mock it")

    monkeypatch.setattr(sources, "client", blocked)
    monkeypatch.setattr(psycopg, "connect", blocked)
    monkeypatch.setattr(pymysql, "connect", blocked)


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item, call):
    """In CI, a test skipped because PySpark is missing is a failure, not a quiet skip."""
    outcome = yield
    report = outcome.get_result()
    in_ci = os.environ.get("CI") == "true"
    if in_ci and report.skipped and "pyspark" in str(report.longrepr).lower():
        report.outcome = "failed"
        report.longrepr = f"PySpark is missing in CI, so this test did not run: {report.longrepr}"
