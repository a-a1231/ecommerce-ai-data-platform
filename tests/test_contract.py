"""contracts/orders.yaml against the repo, and proof that a breaking change fails it."""

from __future__ import annotations

import shutil
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
pytest.importorskip("sqlglot")
import check_contract as cc  # noqa: E402

FILES = ("contracts/orders.yaml", "config/sources/orders.json", "config/silver/orders.json",
         "config/silver/order_status.json", "config/silver/payments.json",
         "dbt/models/fact_orders.sql", "dbt/models/order_revenue.sql", "dbt/models/schema.yml")


def test_the_repo_keeps_the_contract():
    assert cc.check(ROOT) == []


@pytest.fixture
def repo(tmp_path):
    for name in FILES:
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(ROOT / name, tmp_path / name)
    return tmp_path


def edit(repo, name, old, new):
    path = repo / name
    text = path.read_text()
    assert old in text, f"{old!r} is not in {name}"
    path.write_text(text.replace(old, new, 1))


BREAKS = {
    "silver column renamed": (
        "config/silver/orders.json", '"name": "discount_amount"', '"name": "discount"',
        "silver: column discount_amount is in the contract but not built"),
    "silver type changed": (
        "config/silver/orders.json", '"name": "tax_amount",\n      "type": "decimal(12,2)"',
        '"name": "tax_amount",\n      "type": "string"', "silver: column tax_amount is string"),
    "silver column dropped": (
        "config/silver/orders.json", '"name": "ord_ref_2"', '"name": "ord_ref_3"',
        "silver: column ord_ref_2 is in the contract but not built"),
    "gold column renamed": (
        "dbt/models/fact_orders.sql", "o.order_state,", "o.order_state as state,",
        "gold: column order_state is in the contract but not built"),
    "gold type changed": (
        "dbt/models/fact_orders.sql", "o.total_amount,\n    o.discount_amount,\n    o.tax_amount",
        "cast(o.total_amount as varchar) as total_amount,\n    o.discount_amount,"
        "\n    o.tax_amount",
        "gold: column total_amount is string"),
    "gold column dropped": (
        "dbt/models/fact_orders.sql", "    o.channel_code,\n", "",
        "gold: column channel_code is in the contract but not built"),
    "allowed values changed": (
        "config/silver/orders.json", '"R": "refunded"', '"R": "returned"', "silver: status allows"),
    "key changed": (
        "config/silver/orders.json", '"keys": [\n    "order_id"',
        '"keys": [\n    "customer_id"', "silver: key is"),
    "freshness loosened": (
        "config/sources/orders.json", '"sla_minutes": 120', '"sla_minutes": 600',
        "freshness: source SLA is 600"),
}


@pytest.mark.parametrize("name,old,new,expected", BREAKS.values(), ids=BREAKS.keys())
def test_a_breaking_change_fails(repo, name, old, new, expected):
    assert cc.check(repo) == []
    edit(repo, name, old, new)
    assert any(expected in p for p in cc.check(repo)), cc.check(repo)


def test_a_new_column_is_allowed(repo):
    edit(repo, "dbt/models/fact_orders.sql", "o.channel_code,",
         "o.channel_code,\n    o.channel_code as channel_copy,")
    assert cc.check(repo) == []
