"""Publish the reviewed table descriptions (Day 10, Task 3).

    --stage beta  --reviewer <who merged the PR>  [--validate_only true]
    [--csv_key _metadata/review/metadata_review.csv]  [--workgroup edp-beta-metadata]

A small Glue Python shell job (Python 3.9, so nothing newer than that below). It reads the merged
review sheet (review/metadata_review.csv, deployed to _metadata/review/ by CDK) and:
  1. checks the whole sheet first and writes nothing if anything is wrong: every row has the
     decision approve or fix ("approve": final equals draft; "fix": final differs), the business
     area and the pii_kind are in config/metadata/business_areas.json, pii is yes or no, no
     description is empty, one table row per table, no row twice;
  2. Silver: reads each table from the Glue Catalog and writes it back with the table description,
     one comment per column, the table parameter business_area, one table parameter pii.<column> =
     <pii_kind> per personal-data column (a pii.<column> that is no longer one is removed) and the
     column parameters pii and pii_kind. It keeps every other field, parameter (Iceberg's
     metadata_location included) and column parameter (Iceberg's field ids), and sends the table's
     VersionId, so a commit by the Silver job between the read and the write makes Glue refuse the
     write instead of losing it. A table that already holds exactly this text, these comments and
     these parameters is not written at all. The sheet is the source: a comment that differs from
     the sheet's (Iceberg holds one for some columns) is replaced, and the job says so. A Silver
     load rewrites the description and the comments Iceberg does not hold, so Airflow runs this
     job after every Silver load (airflow/dags/silver_gold_dag.py);
  3. records every row (draft, final, changed yes/no, reviewer, date) in the Iceberg table
     <stage database>_metadata.review_decisions through Athena. The same sheet is recorded once:
     a second run finds its rows (by the sha256 of the sheet) and adds nothing.
Gold rows are only recorded here. Their text goes into dbt (scripts/apply_gold_docs.py), and dbt
persists it to the catalog on each build.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import sys
import time
from datetime import date, datetime, timezone

ACCOUNT = "496744632397"
REGION = "us-east-1"
CSV_KEY = "_metadata/review/metadata_review.csv"
AREAS_KEY = "_metadata/config/business_areas.json"
TABLE_LOCATION = "_metadata/review_tables/review_decisions/"
REVIEW_TABLE = "review_decisions"
DECISIONS = ("approve", "fix")
FIELDS = [
    "table", "column",
    "draft_description", "draft_business_area", "draft_pii", "draft_pii_kind",
    "flag", "decision",
    "final_description", "final_business_area", "final_pii", "final_pii_kind",
]
PII_PARAM_PREFIX = "pii."  # table parameter pii.<column> = <pii_kind>; Iceberg keeps these
GLUE_COLUMN_COMMENT_MAX = 255  # Glue's limit for a column comment
GLUE_DESCRIPTION_MAX = 2048  # Glue's limit for a table description
# What a Glue TableInput accepts; get_table returns more (CreateTime, DatabaseName, ...).
TABLE_INPUT_KEYS = ("Name", "Description", "Owner", "LastAccessTime", "LastAnalyzedTime",
                    "Retention", "StorageDescriptor", "PartitionKeys", "ViewOriginalText",
                    "ViewExpandedText", "TableType", "Parameters", "TargetTable")
INSERT_BATCH = 50
WRITE_RETRIES = 3


# ---------- arguments ----------
def parse_args(argv):
    parser = argparse.ArgumentParser()
    parser.add_argument("--stage", required=True, choices=["beta", "gamma", "prod"])
    parser.add_argument("--reviewer", required=True)
    parser.add_argument("--silver_bucket", default=None)
    parser.add_argument("--csv_key", default=CSV_KEY)
    parser.add_argument("--workgroup", default=None)
    parser.add_argument("--validate_only", default="false")
    args, _ = parser.parse_known_args(argv)  # Glue adds its own arguments
    args.silver_bucket = args.silver_bucket or f"edp-{args.stage}-silver-{ACCOUNT}"
    args.workgroup = args.workgroup or f"edp-{args.stage}-metadata"
    args.validate_only = str(args.validate_only).lower() in ("true", "1", "yes")
    args.reviewer = args.reviewer.strip()
    if not args.reviewer:
        parser.error("--reviewer must not be empty")
    return args


# ---------- the sheet ----------
def parse_sheet(text: str) -> list:
    """The rows as dicts. A header that is not exactly FIELDS is an error."""
    reader = csv.DictReader(io.StringIO(text))
    if reader.fieldnames != FIELDS:
        raise ValueError(f"the sheet's columns are {reader.fieldnames}, expected {FIELDS}")
    return [{k: (v or "").strip() if k not in ("draft_description", "final_description")
             else (v or "") for k, v in row.items()} for row in reader]


def is_table_row(row: dict) -> bool:
    return row["column"] == ""


def changed(row: dict) -> bool:
    if is_table_row(row):
        pairs = [("draft_description", "final_description"),
                 ("draft_business_area", "final_business_area")]
    else:
        pairs = [("draft_description", "final_description"), ("draft_pii", "final_pii"),
                 ("draft_pii_kind", "final_pii_kind")]
    return any(row[a] != row[b] for a, b in pairs)


def validate(rows: list, areas: list, kinds: list) -> list:
    """Every reason the sheet cannot be published; an empty list means it can."""
    errors = []
    if not rows:
        return ["the sheet has no rows"]
    seen, table_rows = set(), {}
    for number, row in enumerate(rows, start=2):  # line 1 is the header
        where = f"line {number} ({row['table']} {row['column'] or '<table>'})"
        if not row["table"]:
            errors.append(f"line {number}: table is empty")
            continue
        key = (row["table"], row["column"])
        if key in seen:
            errors.append(f"{where}: listed twice")
        seen.add(key)
        if is_table_row(row):
            table_rows[row["table"]] = table_rows.get(row["table"], 0) + 1
        decision = row["decision"]
        if decision not in DECISIONS:
            errors.append(f"{where}: decision is {decision!r}, must be approve or fix")
        elif decision == "approve" and changed(row):
            errors.append(f"{where}: decision is approve but a final_ field differs from draft_")
        elif decision == "fix" and not changed(row):
            errors.append(f"{where}: decision is fix but no final_ field differs from draft_")
        if not row["final_description"].strip():
            errors.append(f"{where}: final_description is empty")
        if is_table_row(row):
            if row["final_business_area"] not in areas:
                errors.append(f"{where}: business_area {row['final_business_area']!r} is not in "
                              "config/metadata/business_areas.json")
        else:
            pii, kind = row["final_pii"], row["final_pii_kind"]
            if pii not in ("yes", "no"):
                errors.append(f"{where}: pii is {pii!r}, must be yes or no")
            elif pii == "yes" and kind not in kinds:
                errors.append(f"{where}: pii_kind {kind!r} is not in "
                              "config/metadata/business_areas.json")
            elif pii == "no" and kind:
                errors.append(f"{where}: pii_kind must be empty when pii is no")
    for table in sorted({r["table"] for r in rows if r["table"]}):
        if table_rows.get(table, 0) != 1:
            errors.append(f"{table}: needs exactly one table row (has {table_rows.get(table, 0)})")
    return errors


def sheet_hash(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def by_table(rows: list) -> dict:
    tables = {}
    for row in rows:
        tables.setdefault(row["table"], []).append(row)
    return tables


def split_layers(rows: list, stage: str) -> tuple:
    """(silver rows, gold rows). A row of any other database is an error: the job would not know
    where to write it."""
    silver, gold, other = [], [], []
    for row in rows:
        database = row["table"].split(".")[0]
        if database == f"edp_{stage}_silver":
            silver.append(row)
        elif database == f"edp_{stage}_gold":
            gold.append(row)
        else:
            other.append(row["table"])
    if other:
        raise ValueError(f"tables outside edp_{stage}_silver and edp_{stage}_gold: "
                         f"{sorted(set(other))}")
    return silver, gold


# ---------- the Glue Catalog (Silver) ----------
def table_input(glue_table: dict, rows: list) -> dict:
    """The table as get_table returned it, with the reviewed text added and nothing else
    changed: the same Parameters (plus business_area), the same columns with their own parameters
    (plus pii and pii_kind) and a comment each. Raises ValueError for a column the sheet names and
    the table does not have, or a text Glue would refuse."""
    table_row = next(r for r in rows if is_table_row(r))
    column_rows = {r["column"]: r for r in rows if not is_table_row(r)}
    result = {k: glue_table[k] for k in TABLE_INPUT_KEYS if k in glue_table}
    if len(table_row["final_description"]) > GLUE_DESCRIPTION_MAX:
        raise ValueError(f"{table_row['table']}: description is longer than "
                         f"{GLUE_DESCRIPTION_MAX} characters")
    result["Description"] = table_row["final_description"]
    result["Parameters"] = dict(glue_table.get("Parameters") or {})
    result["Parameters"]["business_area"] = table_row["final_business_area"]
    wanted = {f"{PII_PARAM_PREFIX}{r['column']}": r["final_pii_kind"]
              for r in column_rows.values() if r["final_pii"] == "yes"}
    for key in [k for k in result["Parameters"] if k.startswith(PII_PARAM_PREFIX)]:
        del result["Parameters"][key]  # a pii.<column> that is no longer personal data goes
    result["Parameters"].update(wanted)
    storage = dict(result.get("StorageDescriptor") or {})
    known = set()
    for section, columns in (("StorageDescriptor", storage.get("Columns") or []),
                             ("PartitionKeys", result.get("PartitionKeys") or [])):
        updated = []
        for column in columns:
            known.add(column["Name"])
            row = column_rows.get(column["Name"])
            column = dict(column)
            if row:
                if len(row["final_description"]) > GLUE_COLUMN_COMMENT_MAX:
                    raise ValueError(f"{row['table']}.{row['column']}: description is longer "
                                     f"than {GLUE_COLUMN_COMMENT_MAX} characters")
                column["Comment"] = row["final_description"]
                params = dict(column.get("Parameters") or {})
                params["pii"] = row["final_pii"]
                if row["final_pii"] == "yes":
                    params["pii_kind"] = row["final_pii_kind"]
                else:
                    params.pop("pii_kind", None)
                column["Parameters"] = params
            updated.append(column)
        if section == "StorageDescriptor":
            storage["Columns"] = updated
        else:
            result["PartitionKeys"] = updated
    unknown = sorted(set(column_rows) - known)
    if unknown:
        raise ValueError(f"{table_row['table']}: the sheet names columns the table does not "
                         f"have: {', '.join(unknown)}")
    if storage:
        result["StorageDescriptor"] = storage
    return result


def current_input(glue_table: dict) -> dict:
    """The table as a TableInput, before any change: what update_table would send back as is."""
    return {k: glue_table[k] for k in TABLE_INPUT_KEYS if k in glue_table}


def replaced_comments(glue_table: dict, new_input: dict) -> list:
    """Columns that hold a different, non-empty comment than the sheet's (the sheet wins)."""
    old = {}
    for column in (glue_table.get("StorageDescriptor") or {}).get("Columns", []):
        old[column["Name"]] = column.get("Comment")
    return sorted(c["Name"] for c in (new_input.get("StorageDescriptor") or {}).get("Columns", [])
                  if old.get(c["Name"]) and old[c["Name"]] != c.get("Comment"))


def prepare_silver(glue, silver_rows: list) -> tuple:
    """({table: (TableInput, VersionId)} for the tables that need a write, [tables that already
    match the sheet]). Reads only; any error here stops the job before the first write."""
    prepared, unchanged, errors = {}, [], []
    for table, rows in sorted(by_table(silver_rows).items()):
        database, name = table.split(".", 1)
        try:
            got = glue.get_table(DatabaseName=database, Name=name)["Table"]
            new = table_input(got, rows)
            if new == current_input(got):
                unchanged.append(table)
                continue
            for column in replaced_comments(got, new):
                print(f"note {table}.{column}: the catalog holds a different comment; the sheet's "
                      "replaces it")
            prepared[table] = (new, got.get("VersionId"))
        except Exception as err:  # noqa: BLE001 - collect them all
            errors.append(f"{table}: {type(err).__name__}: {err}")
    if errors:
        raise ValueError("cannot prepare the Silver tables:\n" + "\n".join(errors))
    return prepared, unchanged


def write_silver(glue, silver_rows: list, prepared: dict) -> list:
    """update_table for each prepared table. With the table's VersionId, Glue refuses the write
    if the table changed since the read (the Silver job committed); then it is read again and the
    text added again (and nothing is written if the table now matches), up to WRITE_RETRIES
    times."""
    written = []
    rows_by_table = by_table(silver_rows)
    for table, (new_input, version) in sorted(prepared.items()):
        database, name = table.split(".", 1)
        for attempt in range(WRITE_RETRIES):
            try:
                glue.update_table(DatabaseName=database, TableInput=new_input, VersionId=version,
                                  SkipArchive=True)
                written.append(table)
                print(f"glue {table}: description, {len(rows_by_table[table]) - 1} column(s)")
                break
            except glue.exceptions.ConcurrentModificationException:
                if attempt == WRITE_RETRIES - 1:
                    raise
                got = glue.get_table(DatabaseName=database, Name=name)["Table"]
                new_input, version = table_input(got, rows_by_table[table]), got.get("VersionId")
                if new_input == current_input(got):
                    print(f"glue {table}: already matches the sheet after the retry")
                    break
    return written


# ---------- the review table (Iceberg, through Athena) ----------
def review_database(stage: str) -> str:
    return f"edp_{stage}_metadata"


def create_table_sql(stage: str, bucket: str) -> str:
    return (
        f"CREATE TABLE IF NOT EXISTS {review_database(stage)}.{REVIEW_TABLE} (\n"
        "  csv_sha256 string, table_name string, column_name string, level string, layer string,\n"
        "  draft_description string, final_description string,\n"
        "  draft_business_area string, final_business_area string,\n"
        "  draft_pii string, final_pii string, draft_pii_kind string, final_pii_kind string,\n"
        "  flag string, decision string, changed string, reviewer string, review_date date,\n"
        "  published_at timestamp\n"
        ")\n"
        f"LOCATION 's3://{bucket}/{TABLE_LOCATION}'\n"
        "TBLPROPERTIES ('table_type'='ICEBERG')"
    )


def lit(value) -> str:
    """A SQL string literal (Athena escapes a quote by doubling it)."""
    return "'" + str(value).replace("'", "''") + "'"


def record(row: dict, digest: str, reviewer: str, day: date, stamp: datetime) -> list:
    layer = row["table"].split(".")[0].split("_")[2]
    return [
        digest, row["table"], row["column"], "table" if is_table_row(row) else "column", layer,
        row["draft_description"], row["final_description"],
        row["draft_business_area"], row["final_business_area"],
        row["draft_pii"], row["final_pii"], row["draft_pii_kind"], row["final_pii_kind"],
        row["flag"], row["decision"], "yes" if changed(row) else "no", reviewer,
        day, stamp,
    ]


def values_sql(record_: list) -> str:
    parts = []
    for value in record_:
        if isinstance(value, datetime):
            parts.append(f"TIMESTAMP '{value.strftime('%Y-%m-%d %H:%M:%S')}'")
        elif isinstance(value, date):
            parts.append(f"DATE '{value.isoformat()}'")
        else:
            parts.append(lit(value))
    return "(" + ", ".join(parts) + ")"


def insert_statements(stage: str, records: list) -> list:
    table = f"{review_database(stage)}.{REVIEW_TABLE}"
    return [f"INSERT INTO {table} VALUES\n" + ",\n".join(
        values_sql(r) for r in records[i:i + INSERT_BATCH])
        for i in range(0, len(records), INSERT_BATCH)]


def run_query(athena, workgroup: str, sql: str, poll=2.0, sleep=time.sleep) -> str:
    """Run one statement and wait for it; raises if it does not succeed. Returns its id."""
    query_id = athena.start_query_execution(QueryString=sql, WorkGroup=workgroup)[
        "QueryExecutionId"]
    while True:
        status = athena.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]["Status"]
        if status["State"] == "SUCCEEDED":
            return query_id
        if status["State"] in ("FAILED", "CANCELLED"):
            raise RuntimeError(f"Athena {status['State']}: {status.get('StateChangeReason', '')}")
        sleep(poll)


def count_recorded(athena, workgroup: str, stage: str, digest: str) -> int:
    sql = (f"SELECT count(*) FROM {review_database(stage)}.{REVIEW_TABLE} "
           f"WHERE csv_sha256 = {lit(digest)}")
    result = athena.get_query_results(QueryExecutionId=run_query(athena, workgroup, sql))
    return int(result["ResultSet"]["Rows"][1]["Data"][0]["VarCharValue"])


def write_review_table(athena, workgroup, stage, bucket, rows, digest, reviewer, now,
                       sleep=time.sleep) -> int:
    """Record every row once per sheet. Returns the number of rows added (0 if already there).
    Rows of this sheet from an interrupted run are deleted first, so a rerun never doubles them."""
    run_query(athena, workgroup, create_table_sql(stage, bucket), sleep=sleep)
    table = f"{review_database(stage)}.{REVIEW_TABLE}"
    have = count_recorded(athena, workgroup, stage, digest)
    if have == len(rows):
        print(f"review table: the {have} rows of this sheet are already recorded")
        return 0
    if have:
        run_query(athena, workgroup, f"DELETE FROM {table} WHERE csv_sha256 = {lit(digest)}",
                  sleep=sleep)
    records = [record(r, digest, reviewer, now.date(), now) for r in rows]
    for sql in insert_statements(stage, records):
        run_query(athena, workgroup, sql, sleep=sleep)
    print(f"review table: {len(records)} rows recorded")
    return len(records)


# ---------- the job ----------
def run(s3, glue, athena, args, now=None) -> dict:
    now = now or datetime.now(timezone.utc)  # noqa: UP017 - Python 3.9
    bucket = args.silver_bucket
    text = s3.get_object(Bucket=bucket, Key=args.csv_key)["Body"].read().decode("utf-8")
    config = json.loads(s3.get_object(Bucket=bucket, Key=AREAS_KEY)["Body"].read().decode())
    rows = parse_sheet(text)
    errors = validate(rows, config["business_areas"], config["pii_kinds"])
    if errors:
        shown = "\n".join(f"  {e}" for e in errors[:50])
        more = f"\n  ... and {len(errors) - 50} more" if len(errors) > 50 else ""
        raise ValueError(f"the sheet cannot be published ({len(errors)} problem(s)), "
                         f"nothing was written:\n{shown}{more}")
    silver_rows, gold_rows = split_layers(rows, args.stage)
    prepared, unchanged = prepare_silver(glue, silver_rows)
    summary = {"rows": len(rows), "silver_tables": len(prepared) + len(unchanged),
               "gold_rows": len(gold_rows), "changed": sum(1 for r in rows if changed(r)),
               "validate_only": args.validate_only, "glue_written": [], "glue_unchanged": unchanged,
               "review_rows_added": 0}
    if args.validate_only:
        print("validate only: the sheet is valid and every Silver table can be updated; "
              "nothing was written")
        print("summary " + json.dumps(summary))
        return summary
    summary["glue_written"] = write_silver(glue, silver_rows, prepared)
    summary["review_rows_added"] = write_review_table(
        athena, args.workgroup, args.stage, bucket, rows, sheet_hash(text), args.reviewer, now)
    print("summary " + json.dumps(summary))
    return summary


def main(argv=None):
    import boto3

    args = parse_args(sys.argv[1:] if argv is None else argv)
    run(boto3.client("s3"), boto3.client("glue", region_name=REGION),
        boto3.client("athena", region_name=REGION), args)


if __name__ == "__main__":
    main()
