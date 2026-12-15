"""scripts/build_review_sheet.py: rows, flags and order, with drafts built in the tests, plus a
look at the committed review/metadata_review.csv."""
from __future__ import annotations

import csv
import sys
from pathlib import Path

sys.path.insert(0, "scripts")
import build_review_sheet as brs  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]


def draft(table, columns, description="One row per thing, used for reporting.", area="Orders"):
    return {
        "table": table, "table_description": description, "business_area": area,
        "columns": [{"name": n, "description": d, "pii": p, "pii_kind": k}
                    for n, d, p, k in columns],
    }


DRAFTS = [
    draft("edp_beta_silver.orders", [
        ("order_id", "Unique identifier for each order.", "no", None),
        ("ord_chan_cd", "Code of the channel the order came in through.", "no", None),
        ("customer_id", "Identifier of the customer who placed the order.", "yes", "customer_id"),
    ]),
    draft("edp_beta_gold.dim_date", [
        ("calendar_date", "The day.", "no", None),
        ("email_opt_in", "Whether the customer agreed to get marketing mail.", "no", None),
    ]),
]


def by_key(rows):
    return {(r["table"], r["column"]): r for r in rows}


def test_one_row_per_table_and_per_column_with_final_prefilled():
    rows = brs.build_rows(DRAFTS)
    assert len(rows) == 2 + 5
    table_row = by_key(rows)[("edp_beta_silver.orders", "")]
    assert table_row["draft_business_area"] == "Orders" == table_row["final_business_area"]
    assert table_row["draft_pii"] == "" and table_row["decision"] == ""
    col = by_key(rows)[("edp_beta_silver.orders", "customer_id")]
    assert (col["draft_pii"], col["draft_pii_kind"]) == ("yes", "customer_id")
    for row in rows:
        assert row["final_description"] == row["draft_description"]
        assert row["final_pii"] == row["draft_pii"] and row["decision"] == ""


def test_flags():
    flagged = {k: r["flag"] for k, r in by_key(brs.build_rows(DRAFTS)).items()}
    assert flagged[("edp_beta_silver.orders", "order_id")] == ""
    assert flagged[("edp_beta_silver.orders", "ord_chan_cd")] == "cryptic name"
    assert flagged[("edp_beta_silver.orders", "customer_id")] == "pii"
    assert flagged[("edp_beta_gold.dim_date", "calendar_date")] == "vague"
    assert flagged[("edp_beta_gold.dim_date", "email_opt_in")].startswith("pii (draft says no")


def test_system_columns_and_plain_names_are_not_cryptic():
    for name in ("_change_ts", "_batch_id", "year", "month_name", "net_revenue_amount"):
        assert not brs.is_cryptic(name)
    for name in ("cust_flg_2", "prod_wt_g", "pmt_rsp_cd", "ord_ref_2"):
        assert brs.is_cryptic(name)


def test_flagged_rows_come_first_then_table_by_table_in_column_order():
    rows = brs.build_rows(DRAFTS)
    flagged = [bool(r["flag"]) for r in rows]
    assert flagged == sorted(flagged, reverse=True)
    unflagged = [(r["table"], r["column"]) for r in rows if not r["flag"]]
    assert unflagged[0] == ("edp_beta_gold.dim_date", "")  # the table row before its columns
    orders = [r["column"] for r in rows if r["table"] == "edp_beta_silver.orders" and r["flag"]]
    assert orders == ["ord_chan_cd", "customer_id"]  # the table's own column order


def test_csv_round_trips_commas_quotes_and_newlines(tmp_path):
    tricky = draft("edp_beta_gold.t", [("a", 'He said "hi", then\nleft, it is "a" column.',
                                         "no", None)])
    path = tmp_path / "out" / "sheet.csv"
    brs.write_csv(brs.build_rows([tricky]), path)
    back = list(csv.DictReader(path.open(newline="", encoding="utf-8")))
    assert back[1]["draft_description"] == 'He said "hi", then\nleft, it is "a" column.'
    assert list(back[0]) == brs.FIELDS


def test_the_committed_sheet_is_complete_and_undecided():
    path = ROOT / "review" / "metadata_review.csv"
    rows = list(csv.DictReader(path.open(newline="", encoding="utf-8")))
    assert list(rows[0]) == brs.FIELDS
    assert len({r["table"] for r in rows}) == 21
    assert sum(1 for r in rows if not r["column"]) == 21
    assert all(r["decision"] == "" for r in rows) or all(r["decision"] in ("approve", "fix")
                                                          for r in rows)
    flagged = [bool(r["flag"]) for r in rows]
    assert flagged == sorted(flagged, reverse=True)
