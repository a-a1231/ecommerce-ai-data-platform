"""Every config/sources/*.json must be valid: the Glue job and the Airflow DAGs both read them."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

CONFIG_DIR = Path(__file__).resolve().parent.parent / "config" / "sources"
FILES = sorted(CONFIG_DIR.glob("*.json"))
SCHEDULES = {"nightly", "every_15_min"}
FORMATS = {"parquet", "jsonl", "ddb_export"}


def test_there_are_configs():
    assert FILES, f"no config files in {CONFIG_DIR}"


def is_text(value) -> bool:
    return isinstance(value, str) and value != ""


def problems(path: Path) -> list[str]:
    """All the things wrong with one config file (empty list = valid)."""
    cfg = json.loads(path.read_text())
    out: list[str] = []

    if cfg.get("source") != path.stem:
        out.append(f"source {cfg.get('source')!r} must equal the file name {path.stem!r}")
    if cfg.get("schedule") not in SCHEDULES:
        out.append(f"schedule {cfg.get('schedule')!r} not in {sorted(SCHEDULES)}")
    sla = cfg.get("sla_minutes")
    if not isinstance(sla, int) or isinstance(sla, bool):
        out.append(f"sla_minutes must be an int, got {sla!r}")
    tables = cfg.get("tables")
    if not isinstance(tables, list) or not tables:
        return [*out, "tables must be a non-empty list"]

    paths: list[str] = []
    for t in tables:
        name = t.get("table")
        where = f"table {name!r}"
        if not is_text(name):
            out.append(f"{where}: table name must be a non-empty string")
        keys = t.get("keys")
        if not (isinstance(keys, list) and keys and all(is_text(k) for k in keys)):
            out.append(f"{where}: keys must be a non-empty list of names")
        inputs = t.get("inputs")
        if not isinstance(inputs, list) or not inputs:
            out.append(f"{where}: inputs must be a non-empty list")
            continue

        systems: list[str] = []
        for inp in inputs:
            system = inp.get("system")
            where_in = f"{where} input {system!r}"
            if not is_text(system):
                out.append(f"{where}: input without a system name")
            systems.append(system)
            if inp.get("format") not in FORMATS:
                out.append(f"{where_in}: format {inp.get('format')!r} not in {sorted(FORMATS)}")
            path_ = inp.get("path")
            if not (is_text(path_) and path_.endswith("/")):
                out.append(f"{where_in}: path must end with '/', got {path_!r}")
            paths.append(path_)
            if not ("op_column" in inp or "op_value" in inp):
                out.append(f"{where_in}: needs op_column or op_value")
            if not ("change_ts_column" in inp or "change_ts_value" in inp):
                out.append(f"{where_in}: needs change_ts_column or change_ts_value")
            if inp.get("format") == "parquet" and not is_text(inp.get("seq_column")):
                out.append(f"{where_in}: parquet inputs need seq_column")

        # Unique per table: orders.json reuses one system name for its two tables on purpose.
        if len(set(systems)) != len(systems):
            out.append(f"{where}: duplicate input system names {systems}")

    if len(set(paths)) != len(paths):
        out.append("two inputs read the same path")
    return out


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.name)
def test_config_is_valid(path):
    assert problems(path) == []


# The checker has to catch what it claims to catch.
GOOD = {
    "source": "demo",
    "schedule": "nightly",
    "sla_minutes": 60,
    "tables": [
        {
            "table": "t",
            "keys": ["id"],
            "inputs": [
                {
                    "system": "dms.demo",
                    "format": "parquet",
                    "path": "dms/demo/t/",
                    "op_column": "Op",
                    "change_ts_column": "ts",
                    "seq_column": "seq",
                }
            ],
        }
    ],
}


def broken(tmp_path, edit) -> list[str]:
    cfg = json.loads(json.dumps(GOOD))
    edit(cfg)
    f = tmp_path / "demo.json"
    f.write_text(json.dumps(cfg))
    return problems(f)


def first_input(cfg):
    return cfg["tables"][0]["inputs"][0]


@pytest.mark.parametrize(
    ("edit", "expect"),
    [
        (lambda c: c.update(source="other"), "file name"),
        (lambda c: c.update(schedule="hourly"), "schedule"),
        (lambda c: c.update(sla_minutes="15"), "sla_minutes"),
        (lambda c: c.update(sla_minutes=True), "sla_minutes"),
        (lambda c: c.update(tables=[]), "tables"),
        (lambda c: c["tables"][0].update(keys=[]), "keys"),
        (lambda c: c["tables"][0].update(inputs=[]), "inputs"),
        (lambda c: first_input(c).update(format="csv"), "format"),
        (lambda c: first_input(c).update(path="dms/demo/t"), "path"),
        (lambda c: first_input(c).pop("op_column"), "op_column or op_value"),
        (lambda c: first_input(c).pop("change_ts_column"), "change_ts"),
        (lambda c: first_input(c).pop("seq_column"), "seq_column"),
        (
            lambda c: c["tables"][0]["inputs"].append(
                {**first_input(c), "path": "dms/demo/other/"}
            ),
            "duplicate input system",
        ),
        (
            lambda c: c["tables"].append({**c["tables"][0], "table": "t2"}),
            "same path",
        ),
    ],
)
def test_checker_catches_problems(tmp_path, edit, expect):
    found = broken(tmp_path, edit)
    assert any(expect in p for p in found), f"expected a problem about {expect!r}, got {found}"


def test_checker_accepts_a_good_config(tmp_path):
    assert broken(tmp_path, lambda c: None) == []
