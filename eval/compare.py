"""Execution accuracy (Day 13, Task 8): is the model's result the gold result?

    verdict = compare(gold_columns, gold_rows, columns, rows, ordered=ordered_matters(gold_sql))

Rows are what Athena returns: lists of strings, None for NULL. Rules:
  - row order is ignored, unless the gold SQL has ORDER BY + LIMIT;
  - column names and column order are ignored: columns are matched by their values;
  - a midnight timestamp equals its date;
  - numbers: equal, or when one of them is not an integer, within 0.1 % of the gold value; NULL
    equals NULL;
  - extra columns are allowed when every gold column is present (correct, tag "superset").
"""

from __future__ import annotations

import re
from collections import Counter
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation

import sqlglot

VERSION = "2"  # of these rules; eval/baseline.json records it (1 = 2-decimal rounding)
TOLERANCE = Decimal("0.001")  # relative, for non-integer numbers
MIDNIGHT = re.compile(r"^(\d{4}-\d{2}-\d{2}) 00:00:00(?:\.0+)?(?: UTC)?$")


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
    midnight = MIDNIGHT.match(text)
    if midnight:
        return midnight.group(1)
    try:
        number = Decimal(text)
        return number if number.is_finite() else text
    except InvalidOperation:  # not a number
        return text


def _close(value, targets: list):
    """`value`, or the nearest gold number it equals within TOLERANCE."""
    if not isinstance(value, Decimal) or not targets:
        return value
    best = min(targets, key=lambda t: abs(t - value))
    if best == value:
        return best
    integers = all(n == n.to_integral_value() for n in (best, value))
    return best if not integers and abs(best - value) <= TOLERANCE * abs(best) else value


def _snap(gold: list, got: list, i: int, j: int) -> list:
    """Returned column j with its numbers moved onto the close numbers of gold column i."""
    targets = [row[i] for row in gold if isinstance(row[i], Decimal)]
    return [_close(row[j], targets) for row in got]


def _match(gold: list, got: list, width: int, got_width: int, ordered: bool) -> bool:
    """Is there a one-to-one choice of returned columns that reproduces the gold rows?"""
    bag = list if ordered else Counter
    snapped = {(i, j): _snap(gold, got, i, j) for i in range(width) for j in range(got_width)}
    candidates = [[j for j in range(got_width)
                   if bag(snapped[i, j]) == bag(row[i] for row in gold)] for i in range(width)]

    def search(chosen: list) -> bool:
        if chosen:  # the rows, not only each column, must agree
            n = len(chosen)
            rows = zip(*(snapped[i, j] for i, j in enumerate(chosen)), strict=True)
            if bag(rows) != bag(tuple(r[:n]) for r in gold):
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
                 [Counter(_snap(gold, got, i, j)) for j in range(len(columns))]]
    why = (f"values differ in gold column(s) {', '.join(unmatched)}" if unmatched
           else "each column matches but the rows pair the values differently")
    return Verdict(False, "wrong_numbers", reason=why)
