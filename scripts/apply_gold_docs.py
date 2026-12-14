"""Put the reviewed Gold text into dbt's schema.yml (Day 10, Task 3).

    .venv/bin/python scripts/apply_gold_docs.py [--csv review/metadata_review.csv]
                                                [--schema dbt/models/schema.yml] [--check]

Reads the merged review sheet and, for every Gold table, sets in schema.yml:
  model   description, meta.business_area
  column  description, meta.pii, meta.pii_kind (pii_kind only when pii is "yes")
A column the sheet has and schema.yml lacks is added at the end of the model's columns. Everything
else in the file (tests, the other meta keys, the order, the layout) is left as it is; the file is
edited line by line, not loaded and dumped, so no comment or style changes. dbt then writes the
descriptions to the Glue Catalog on each build (persist_docs in dbt_project.yml).
It refuses to run on a sheet with an empty decision or a value outside
config/metadata/business_areas.json (the same checks as glue/metadata_publish.py), and on a
description longer than Glue accepts. --check changes nothing and exits 1 if schema.yml would
change (for CI).
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "glue"))
import metadata_publish as mp  # noqa: E402

MODEL_RE = re.compile(r"^  - name: (\S+)\s*$")
ITEM_RE = re.compile(r"^      - name: (\S+)\s*$")


def scalar(text: str) -> str:
    """A YAML double-quoted scalar (JSON strings are valid YAML double-quoted strings)."""
    return json.dumps(text, ensure_ascii=False)


def indent_of(line: str) -> int:
    return len(line) - len(line.lstrip(" "))


def key_range(lines: list, start: int, end: int, indent: int, key: str):
    """(first line, line after the last) of `key:` at `indent` inside lines[start:end], with the
    lines that belong to its value (more indented, or blank between them); None if absent."""
    prefix = " " * indent + key + ":"
    for i in range(start, end):
        if lines[i].startswith(prefix) and indent_of(lines[i]) == indent:
            j = i + 1
            while j < end and (not lines[j].strip() or indent_of(lines[j]) > indent):
                j += 1
            while j > i + 1 and not lines[j - 1].strip():
                j -= 1  # blank lines after the value are not part of it
            return i, j
    return None


def model_range(lines: list, name: str):
    start = None
    for i, line in enumerate(lines):
        match = MODEL_RE.match(line)
        if match and start is not None:
            return start, i
        if match and match.group(1) == name:
            start = i
    return None if start is None else (start, len(lines))


def item_ranges(lines: list, start: int, end: int) -> dict:
    """{column name: (first line, line after the last)} of the items under a `columns:` key."""
    found, marks = {}, [(i, ITEM_RE.match(lines[i]).group(1)) for i in range(start, end)
                        if ITEM_RE.match(lines[i])]
    for n, (i, name) in enumerate(marks):
        j = marks[n + 1][0] if n + 1 < len(marks) else end
        while j > i + 1 and not lines[j - 1].strip():
            j -= 1
        found[name] = (i, j)
    return found


def set_description(lines: list, start: int, end: int, indent: int, text: str) -> int:
    """Replace the description key inside lines[start:end] (insert after the first line if there
    is none). Returns the change in the number of lines."""
    new = [" " * indent + "description: " + scalar(text)]
    rng = key_range(lines, start + 1, end, indent, "description")
    if rng:
        lines[rng[0]:rng[1]] = new
        return len(new) - (rng[1] - rng[0])
    lines[start + 1:start + 1] = new
    return len(new)


def set_meta(lines: list, start: int, end: int, indent: int, values: dict) -> int:
    """Set keys of the `meta:` mapping inside lines[start:end] (a None value removes the key),
    creating `meta:` right after the first line when it does not exist. Returns the change in
    the number of lines."""
    before = len(lines)
    pad = " " * (indent + 2)
    rng = key_range(lines, start + 1, end, indent, "meta")
    if rng is None:
        body = [f"{pad}{k}: {scalar(v)}" for k, v in values.items() if v is not None]
        if body:
            lines[start + 1:start + 1] = [" " * indent + "meta:"] + body
        return len(lines) - before
    first, last = rng
    for key, value in values.items():
        key_line = key_range(lines, first + 1, last, indent + 2, key)
        text = None if value is None else f"{pad}{key}: {scalar(value)}"
        if key_line and text is None:
            del lines[key_line[0]:key_line[1]]
            last -= key_line[1] - key_line[0]
        elif key_line:
            lines[key_line[0]:key_line[1]] = [text]
            last += 1 - (key_line[1] - key_line[0])
        elif text is not None:
            lines.insert(last, text)
            last += 1
    return len(lines) - before


def apply_model(lines: list, model: str, rows: list) -> None:
    rng = model_range(lines, model)
    if rng is None:
        raise ValueError(f"{model}: no such model in schema.yml")
    start, end = rng
    table_row = next(r for r in rows if mp.is_table_row(r))
    columns_at = key_range(lines, start + 1, end, 4, "columns")
    if columns_at is None:
        raise ValueError(f"{model}: schema.yml has no columns: list")
    # the columns first, from the last to the first so the line numbers above stay valid
    items = item_ranges(lines, columns_at[0] + 1, columns_at[1])
    column_rows = [r for r in rows if not mp.is_table_row(r)]
    missing = [r for r in column_rows if r["column"] not in items]
    for row in sorted((r for r in column_rows if r["column"] in items),
                      key=lambda r: -items[r["column"]][0]):
        first, last = items[row["column"]]
        set_column(lines, first, last, row)
    # the model's own keys sit above `columns:` and none of the edits above moved them
    columns_at = key_range(lines, start + 1, model_range(lines, model)[1], 4, "columns")
    if missing:
        at = columns_at[1]
        for row in missing:
            new = [f"      - name: {row['column']}"]
            lines[at:at] = new
            set_column(lines, at, at + 1, row)
            at = key_range(lines, start + 1, model_range(lines, model)[1], 4, "columns")[1]
    stop = key_range(lines, start + 1, model_range(lines, model)[1], 4, "columns")[0]
    set_meta(lines, start, stop, 4, {"business_area": table_row["final_business_area"]})
    stop = key_range(lines, start + 1, model_range(lines, model)[1], 4, "columns")[0]
    set_description(lines, start, stop, 4, table_row["final_description"])


def set_column(lines: list, first: int, last: int, row: dict) -> None:
    meta = {"pii": row["final_pii"],
            "pii_kind": row["final_pii_kind"] if row["final_pii"] == "yes" else None}
    delta = set_meta(lines, first, last, 8, meta)
    set_description(lines, first, last + delta, 8, row["final_description"])


def check_lengths(rows: list) -> list:
    errors = []
    for row in rows:
        if not mp.is_table_row(row) and len(row["final_description"]) > mp.GLUE_COLUMN_COMMENT_MAX:
            errors.append(f"{row['table']}.{row['column']}: description is longer than "
                          f"{mp.GLUE_COLUMN_COMMENT_MAX} characters (Glue's limit for a comment)")
        if is_long_table(row):
            errors.append(f"{row['table']}: description is longer than {mp.GLUE_DESCRIPTION_MAX}")
    return errors


def is_long_table(row: dict) -> bool:
    return mp.is_table_row(row) and len(row["final_description"]) > mp.GLUE_DESCRIPTION_MAX


def apply(schema_text: str, sheet_text: str, stage: str, config: dict) -> str:
    """schema.yml with the Gold rows of the sheet applied; ValueError if the sheet is not fit."""
    rows = mp.parse_sheet(sheet_text)
    errors = mp.validate(rows, config["business_areas"], config["pii_kinds"])
    _, gold = mp.split_layers(rows, stage)
    errors += check_lengths(gold)
    if errors:
        raise ValueError("the sheet cannot be applied:\n" + "\n".join(f"  {e}" for e in errors))
    lines = schema_text.split("\n")
    for table, table_rows in sorted(mp.by_table(gold).items()):
        apply_model(lines, table.split(".", 1)[1], table_rows)
    return "\n".join(lines)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--csv", type=Path, default=ROOT / "review" / "metadata_review.csv")
    parser.add_argument("--schema", type=Path, default=ROOT / "dbt" / "models" / "schema.yml")
    parser.add_argument("--stage", default="beta")
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    config = json.loads((ROOT / "config" / "metadata" / "business_areas.json").read_text())
    old = args.schema.read_text(encoding="utf-8")
    try:
        new = apply(old, args.csv.read_text(encoding="utf-8"), args.stage, config)
    except ValueError as err:
        print(err, file=sys.stderr)
        return 1
    if args.check:
        print("schema.yml is up to date" if new == old else "schema.yml would change")
        return 0 if new == old else 1
    args.schema.write_text(new, encoding="utf-8")
    print(f"{args.schema}: {'updated' if new != old else 'no change'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
