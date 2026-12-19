"""Execution accuracy (Day 13, Task 8): is the model's result the gold result?

    verdict = compare(gold_columns, gold_rows, columns, rows, ordered=ordered_matters(gold_sql))

Rows are what Athena returns: lists of strings, None for NULL. Rules:
  - row order is ignored, unless the gold SQL has ORDER BY + LIMIT;
  - column names and column order are ignored: columns are matched by their values;
  - numbers are rounded to 2 decimals (half up); NULL equals NULL;
  - extra columns are allowed when every gold column is present (correct, tag "superset").
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

import sqlglot

CENT = Decimal("0.01")


@dataclass
class Verdict:
    correct: bool
    failure_type: str = ""  # "" | empty | wrong_numbers | wrong_shape
    tag: str = ""  # "" | superset
    reason: str = ""  # one line, never a data value


def ordered_matters(gold_sql: str) -> bool:
    """The outermost query has both ORDER BY and LIMIT."""
    tree = sqlglot.parse_one(gold_sql, read="trino")
    return bool(tree.args.get("order") and tree.args.get("limit"))


def cell(value):
    if value is None:
        return None
    text = str(value)
    try:
        number = Decimal(text)
        return number.quantize(CENT, rounding=ROUND_HALF_UP) if number.is_finite() else text
    except InvalidOperation:  # not a number (or too large to round)
        return text


def _match(gold: list, got: list, width: int, got_width: int, ordered: bool) -> bool:
    """Is there a one-to-one choice of returned columns that reproduces the gold rows?"""
    bag = list if ordered else Counter

    def column(rows, i):
        return bag(row[i] for row in rows)

    candidates = [[j for j in range(got_width) if column(got, j) == column(gold, i)]
                  for i in range(width)]

    def search(chosen: list) -> bool:
        if chosen:  # the rows, not only each column, must agree
            n = len(chosen)
            if bag(tuple(r[j] for j in chosen) for r in got) != bag(tuple(r[:n]) for r in gold):
                return False
        if len(chosen) == width:
            return True
        return any(search(chosen + [j]) for j in candidates[len(chosen)] if j not in chosen)

    return search([])


def compare(gold_columns: list, gold_rows: list, columns: list, rows: list,
            ordered: bool = False) -> Verdict:
    shape = (f"returned {len(rows)} rows x {len(columns)} columns, "
             f"gold {len(gold_rows)} x {len(gold_columns)}")
    if not rows and gold_rows:
        return Verdict(False, "empty", reason="the query returned no rows")
    if len(rows) != len(gold_rows) or len(columns) < len(gold_columns):
        return Verdict(False, "wrong_shape", reason=shape)
    gold = [[cell(v) for v in row] for row in gold_rows]
    got = [[cell(v) for v in row] for row in rows]
    if _match(gold, got, len(gold_columns), len(columns), ordered):
        return Verdict(True, tag="superset" if len(columns) > len(gold_columns) else "")
    if len(columns) != len(gold_columns):
        return Verdict(False, "wrong_shape", reason=shape)
    if ordered and _match(gold, got, len(gold_columns), len(columns), False):
        return Verdict(False, "wrong_numbers", reason="right rows in the wrong order")
    unmatched = [name for i, name in enumerate(gold_columns)
                 if Counter(r[i] for r in gold) not in
                 [Counter(r[j] for r in got) for j in range(len(columns))]]
    why = (f"values differ in gold column(s) {', '.join(unmatched)}" if unmatched
           else "each column matches but the rows pair the values differently")
    return Verdict(False, "wrong_numbers", reason=why)
