"""glue/metadata_publish.py with a fake S3, Glue and Athena: the checks on the sheet, the
read-modify-write of Silver tables, the retry on a concurrent change and the review table."""
from __future__ import annotations

import copy
import csv
import io
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, "glue")
import metadata_publish as mp  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
CONFIG = json.loads((ROOT / "config/metadata/business_areas.json").read_text())
AREAS, KINDS = CONFIG["business_areas"], CONFIG["pii_kinds"]
BUCKET = "edp-beta-silver-496744632397"
NOW = datetime(2026, 12, 15, 9, 30, 0, tzinfo=timezone.utc)  # noqa: UP017


def row(table, column="", **kw):
    base = {
        "table": table, "column": column,
        "draft_description": "draft text", "draft_business_area": "" if column else "Orders",
        "draft_pii": "no" if column else "", "draft_pii_kind": "", "flag": "",
        "decision": "approve",
        "final_description": "draft text", "final_business_area": "" if column else "Orders",
        "final_pii": "no" if column else "", "final_pii_kind": "",
    }
    base.update(kw)
    return base


def sheet(rows):
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=mp.FIELDS, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return out.getvalue()


SILVER = "edp_beta_silver.orders"
GOLD = "edp_beta_gold.fact_orders"
GOOD = [
    row(SILVER), row(SILVER, "order_id"),
    row(SILVER, "customer_id", draft_pii="yes", draft_pii_kind="customer_id",
        final_pii="yes", final_pii_kind="customer_id"),
    row(GOLD), row(GOLD, "order_id"),
]


# ---------- the checks ----------
def test_a_complete_sheet_is_valid():
    assert mp.validate(GOOD, AREAS, KINDS) == []


def test_every_row_needs_a_decision():
    rows = copy.deepcopy(GOOD)
    rows[1]["decision"] = ""
    errors = mp.validate(rows, AREAS, KINDS)
    assert len(errors) == 1 and "decision is ''" in errors[0] and "order_id" in errors[0]


def test_approve_must_match_the_draft_and_fix_must_differ():
    rows = copy.deepcopy(GOOD)
    rows[1]["final_description"] = "edited"  # decision still approve
    rows[2]["decision"] = "fix"  # nothing edited
    errors = mp.validate(rows, AREAS, KINDS)
    assert any("approve but a final_ field differs" in e for e in errors)
    assert any("fix but no final_ field differs" in e for e in errors)
    rows[1]["decision"] = "fix"
    rows[2]["decision"] = "approve"
    assert mp.validate(rows, AREAS, KINDS) == []


def test_area_and_pii_kind_must_be_in_the_config():
    rows = copy.deepcopy(GOOD)
    rows[0].update(decision="fix", final_business_area="Marketing")
    rows[2].update(decision="fix", final_pii_kind="ssn")
    rows[1].update(decision="fix", final_pii="maybe")
    errors = " | ".join(mp.validate(rows, AREAS, KINDS))
    assert "business_area 'Marketing'" in errors
    assert "pii_kind 'ssn'" in errors
    assert "pii is 'maybe'" in errors


def test_pii_kind_must_be_empty_when_pii_is_no_and_description_not_empty():
    rows = copy.deepcopy(GOOD)
    rows[1].update(decision="fix", final_pii_kind="email")
    rows[4].update(decision="fix", final_description="  ")
    errors = " | ".join(mp.validate(rows, AREAS, KINDS))
    assert "pii_kind must be empty when pii is no" in errors
    assert "final_description is empty" in errors


def test_a_row_twice_or_a_table_without_its_table_row_is_refused():
    rows = copy.deepcopy(GOOD) + [copy.deepcopy(GOOD[1])]
    assert any("listed twice" in e for e in mp.validate(rows, AREAS, KINDS))
    assert any("exactly one table row" in e for e in mp.validate(GOOD[1:], AREAS, KINDS))


def test_the_header_must_be_the_expected_one():
    with pytest.raises(ValueError, match="expected"):
        mp.parse_sheet("table,column\nx,y\n")


def test_rows_of_another_database_are_refused():
    with pytest.raises(ValueError, match="outside"):
        mp.split_layers([row("edp_gamma_silver.orders")], "beta")
    silver, gold = mp.split_layers(GOOD, "beta")
    assert len(silver) == 3 and len(gold) == 2


# ---------- the Glue table ----------
def glue_table(version="1"):
    return {
        "Name": "orders", "DatabaseName": "edp_beta_silver", "CreateTime": "x", "UpdatedBy": "x",
        "IsRegisteredWithLakeFormation": False, "CatalogId": "1", "VersionId": version,
        "TableType": "EXTERNAL_TABLE", "Description": "old",
        "Parameters": {"metadata_location": "s3://m/1.json", "table_type": "ICEBERG"},
        "StorageDescriptor": {
            "Location": "s3://b/orders", "InputFormat": "x",
            "Columns": [
                {"Name": "order_id", "Type": "string",
                 "Parameters": {"iceberg.field.id": "1", "iceberg.field.optional": "false"}},
                {"Name": "customer_id", "Type": "string", "Comment": "old",
                 "Parameters": {"iceberg.field.id": "2", "pii_kind": "other"}},
            ],
        },
    }


SILVER_ROWS = [
    row(SILVER, decision="fix", final_description="One row per order.",
        final_business_area="Payments"),
    row(SILVER, "order_id", decision="fix", final_description="The order key."),
    row(SILVER, "customer_id"),
]


def test_table_input_adds_text_and_keeps_everything_else():
    got = glue_table()
    new = mp.table_input(got, SILVER_ROWS)
    assert new["Description"] == "One row per order."
    assert new["Parameters"] == {"metadata_location": "s3://m/1.json", "table_type": "ICEBERG",
                                 "business_area": "Payments"}
    assert "CreateTime" not in new and "DatabaseName" not in new and "VersionId" not in new
    assert new["StorageDescriptor"]["Location"] == "s3://b/orders"
    order_id, customer = new["StorageDescriptor"]["Columns"]
    assert order_id["Comment"] == "The order key."
    assert order_id["Parameters"] == {"iceberg.field.id": "1", "iceberg.field.optional": "false",
                                      "pii": "no"}
    assert customer["Comment"] == "draft text"
    assert customer["Parameters"] == {"iceberg.field.id": "2", "pii": "no"}  # pii_kind removed
    assert got == glue_table()  # the input was not changed


def test_table_input_sets_pii_kind_when_pii_is_yes():
    rows = [SILVER_ROWS[0], SILVER_ROWS[1],
            row(SILVER, "customer_id", decision="fix", final_pii="yes", final_pii_kind="email")]
    customer = mp.table_input(glue_table(), rows)["StorageDescriptor"]["Columns"][1]
    assert customer["Parameters"]["pii"] == "yes" and customer["Parameters"]["pii_kind"] == "email"


def test_pii_columns_become_table_parameters_next_to_the_column_ones():
    rows = [SILVER_ROWS[0], SILVER_ROWS[1],
            row(SILVER, "customer_id", decision="fix", final_pii="yes", final_pii_kind="email")]
    new = mp.table_input(glue_table(), rows)
    assert new["Parameters"]["pii.customer_id"] == "email"
    assert "pii.order_id" not in new["Parameters"]  # only personal-data columns
    assert new["Parameters"]["metadata_location"] == "s3://m/1.json"  # the others stay
    customer = new["StorageDescriptor"]["Columns"][1]
    assert customer["Parameters"]["pii"] == "yes"
    assert customer["Parameters"]["iceberg.field.id"] == "2"


def test_a_pii_parameter_that_is_no_longer_personal_data_is_removed():
    got = glue_table()
    got["Parameters"].update({"pii.customer_id": "customer_id", "pii.ghost": "email"})
    new = mp.table_input(got, SILVER_ROWS)  # the sheet says customer_id is not pii now
    assert [k for k in new["Parameters"] if k.startswith("pii.")] == []
    assert new["Parameters"]["business_area"] == "Payments"


def test_a_table_that_already_matches_is_not_written():
    glue = FakeGlue({SILVER: glue_table("1")})
    prepared, unchanged = mp.prepare_silver(glue, SILVER_ROWS)
    mp.write_silver(glue, SILVER_ROWS, prepared)
    assert len(glue.updates) == 1
    prepared, unchanged = mp.prepare_silver(glue, SILVER_ROWS)  # the same sheet again
    assert prepared == {} and unchanged == [SILVER]
    assert mp.write_silver(glue, SILVER_ROWS, prepared) == [] and len(glue.updates) == 1


def test_a_silver_load_that_drops_the_text_makes_the_next_run_write_it_again():
    glue = FakeGlue({SILVER: glue_table("1")})
    prepared, _ = mp.prepare_silver(glue, SILVER_ROWS)
    mp.write_silver(glue, SILVER_ROWS, prepared)
    glue.tables[SILVER]["Description"] = None  # what the load's Iceberg commit does
    for column in glue.tables[SILVER]["StorageDescriptor"]["Columns"]:
        column.pop("Comment", None)
    prepared, unchanged = mp.prepare_silver(glue, SILVER_ROWS)
    assert list(prepared) == [SILVER] and unchanged == []


def test_a_different_comment_in_the_catalog_is_replaced_by_the_sheets_and_said_so(capsys):
    got = glue_table()
    got["StorageDescriptor"]["Columns"][0]["Comment"] = "someone else's words"
    glue = FakeGlue({SILVER: got})
    prepared, _ = mp.prepare_silver(glue, SILVER_ROWS)
    assert prepared[SILVER][0]["StorageDescriptor"]["Columns"][0]["Comment"] == "The order key."
    out = capsys.readouterr().out
    assert f"note {SILVER}.order_id: the catalog holds a different comment" in out
    assert f"{SILVER}.customer_id" in out  # it held "old"; the sheet says "draft text"
    # once the sheet's text is there, the same text is no change and no note
    mp.write_silver(glue, SILVER_ROWS, prepared)
    capsys.readouterr()
    prepared, unchanged = mp.prepare_silver(glue, SILVER_ROWS)
    assert unchanged == [SILVER] and "holds a different comment" not in capsys.readouterr().out


def test_if_the_table_matches_after_a_conflict_nothing_is_written():
    glue = FakeGlue({SILVER: glue_table("1")}, conflicts=1)
    prepared, _ = mp.prepare_silver(glue, SILVER_ROWS)
    other = mp.table_input(glue_table("1"), SILVER_ROWS)  # a concurrent publish did the same write
    original_get = glue.get_table

    def get_after_other_writer(DatabaseName, Name):  # noqa: N803
        got = original_get(DatabaseName, Name)
        got["Table"].update({k: v for k, v in other.items()})
        return got
    glue.get_table = get_after_other_writer
    assert mp.write_silver(glue, SILVER_ROWS, prepared) == [] and glue.updates == []


def test_table_input_refuses_unknown_columns_and_long_comments():
    with pytest.raises(ValueError, match="does not have: ghost"):
        mp.table_input(glue_table(), SILVER_ROWS + [row(SILVER, "ghost")])
    long_rows = [SILVER_ROWS[0], row(SILVER, "order_id", decision="fix",
                                     final_description="x" * 256)]
    with pytest.raises(ValueError, match="longer than 255"):
        mp.table_input(glue_table(), long_rows)


class Concurrent(Exception):
    pass


class FakeGlue:
    def __init__(self, tables, conflicts=0):
        self.tables = tables  # "db.name" -> table
        self.conflicts = conflicts
        self.updates = []
        self.exceptions = SimpleNamespace(ConcurrentModificationException=Concurrent)

    def get_table(self, DatabaseName, Name):  # noqa: N803
        return {"Table": copy.deepcopy(self.tables[f"{DatabaseName}.{Name}"])}

    def update_table(self, DatabaseName, TableInput, VersionId, SkipArchive):  # noqa: N803
        if self.conflicts:
            self.conflicts -= 1
            self.tables[f"{DatabaseName}.{TableInput['Name']}"]["VersionId"] = "2"
            raise Concurrent()
        self.updates.append((DatabaseName, TableInput, VersionId, SkipArchive))
        key = f"{DatabaseName}.{TableInput['Name']}"
        self.tables[key] = {**self.tables[key], **copy.deepcopy(TableInput),
                            "VersionId": str(int(self.tables[key]["VersionId"]) + 1)}


def test_write_silver_sends_the_version_and_skips_the_archive():
    glue = FakeGlue({SILVER: glue_table("7")})
    prepared, unchanged = mp.prepare_silver(glue, SILVER_ROWS)
    assert unchanged == []
    assert mp.write_silver(glue, SILVER_ROWS, prepared) == [SILVER]
    (db, new, version, skip) = glue.updates[0]
    assert (db, version, skip) == ("edp_beta_silver", "7", True) and new["Name"] == "orders"


def test_a_commit_between_read_and_write_is_read_again_not_overwritten():
    glue = FakeGlue({SILVER: glue_table("1")}, conflicts=1)
    prepared, _ = mp.prepare_silver(glue, SILVER_ROWS)
    mp.write_silver(glue, SILVER_ROWS, prepared)
    assert glue.updates[0][2] == "2"  # the second write carries the version just read


def test_a_table_that_keeps_changing_fails_after_three_tries():
    glue = FakeGlue({SILVER: glue_table("1")}, conflicts=5)
    prepared, _ = mp.prepare_silver(glue, SILVER_ROWS)
    with pytest.raises(Concurrent):
        mp.write_silver(glue, SILVER_ROWS, prepared)
    assert glue.updates == []


def test_prepare_reports_every_table_that_cannot_be_updated():
    glue = FakeGlue({SILVER: glue_table()})
    bad = SILVER_ROWS + [row("edp_beta_silver.payments"), row("edp_beta_silver.payments", "x")]
    with pytest.raises(ValueError, match="payments"):
        mp.prepare_silver(glue, bad)


# ---------- the review table ----------
class FakeAthena:
    def __init__(self, existing=0, fail_on=None):
        self.queries = []
        self.existing = existing
        self.fail_on = fail_on

    def start_query_execution(self, QueryString, WorkGroup):  # noqa: N803
        self.queries.append((WorkGroup, QueryString))
        return {"QueryExecutionId": str(len(self.queries))}

    def get_query_execution(self, QueryExecutionId):  # noqa: N803
        sql = self.queries[int(QueryExecutionId) - 1][1]
        if self.fail_on and self.fail_on in sql:
            return {"QueryExecution": {"Status": {"State": "FAILED", "StateChangeReason": "no"}}}
        return {"QueryExecution": {"Status": {"State": "SUCCEEDED"}}}

    def get_query_results(self, QueryExecutionId):  # noqa: N803
        return {"ResultSet": {"Rows": [{"Data": [{"VarCharValue": "_col0"}]},
                                       {"Data": [{"VarCharValue": str(self.existing)}]}]}}


def sql_of(athena, kind):
    return [q for _, q in athena.queries if q.startswith(kind)]


def test_review_table_gets_every_row_with_changed_reviewer_and_date():
    athena = FakeAthena()
    added = mp.write_review_table(athena, "edp-beta-metadata", "beta", BUCKET,
                                   SILVER_ROWS, "abc", "akshay", NOW, sleep=lambda s: None)
    assert added == 3
    (create,) = sql_of(athena, "CREATE TABLE IF NOT EXISTS edp_beta_metadata.review_decisions")
    assert "TBLPROPERTIES ('table_type'='ICEBERG')" in create
    assert f"LOCATION 's3://{BUCKET}/_metadata/review_tables/review_decisions/'" in create
    (insert,) = sql_of(athena, "INSERT INTO edp_beta_metadata.review_decisions")
    assert insert.count("\n(") == 3
    assert "'yes'" in insert and "'no'" in insert  # changed
    assert "'akshay'" in insert and "DATE '2026-12-15'" in insert
    assert "TIMESTAMP '2026-12-15 09:30:00'" in insert
    assert {w for w, _ in athena.queries} == {"edp-beta-metadata"}


def test_a_quote_in_a_description_is_doubled():
    rows = [row(SILVER, decision="fix", final_description="the customer's order")]
    athena = FakeAthena()
    mp.write_review_table(athena, "wg", "beta", BUCKET, rows, "abc", "r", NOW, sleep=lambda s: None)
    assert "'the customer''s order'" in sql_of(athena, "INSERT")[0]


def test_the_same_sheet_is_recorded_once():
    athena = FakeAthena(existing=3)
    added = mp.write_review_table(athena, "wg", "beta", BUCKET, SILVER_ROWS, "abc", "r", NOW,
                                  sleep=lambda s: None)
    assert added == 0 and not sql_of(athena, "INSERT") and not sql_of(athena, "DELETE")


def test_a_half_written_sheet_is_deleted_before_it_is_written_again():
    athena = FakeAthena(existing=1)
    mp.write_review_table(athena, "wg", "beta", BUCKET, SILVER_ROWS, "abc", "r", NOW,
                          sleep=lambda s: None)
    (delete,) = sql_of(athena, "DELETE")
    assert "csv_sha256 = 'abc'" in delete and sql_of(athena, "INSERT")


def test_rows_go_in_batches():
    rows = [row(SILVER, f"c{i}") for i in range(120)]
    athena = FakeAthena()
    mp.write_review_table(athena, "wg", "beta", BUCKET, rows, "abc", "r", NOW,
                          sleep=lambda s: None)
    assert len(sql_of(athena, "INSERT")) == 3  # 50 + 50 + 20


def test_a_failed_athena_query_stops_the_job():
    with pytest.raises(RuntimeError, match="FAILED: no"):
        mp.write_review_table(FakeAthena(fail_on="CREATE"), "wg", "beta", BUCKET, SILVER_ROWS,
                              "abc", "r", NOW, sleep=lambda s: None)


# ---------- the whole job ----------
class FakeS3:
    def __init__(self, text):
        self.objects = {mp.CSV_KEY: text.encode(),
                        mp.AREAS_KEY: json.dumps(CONFIG).encode()}

    def get_object(self, Bucket, Key):  # noqa: N803
        return {"Body": SimpleNamespace(read=lambda: self.objects[Key])}


def args(**kw):
    base = {"stage": "beta", "reviewer": "akshay", "silver_bucket": BUCKET, "csv_key": mp.CSV_KEY,
            "workgroup": "edp-beta-metadata", "validate_only": False}
    base.update(kw)
    return SimpleNamespace(**base)


def test_run_writes_silver_then_the_review_table(monkeypatch):
    monkeypatch.setattr(mp.time, "sleep", lambda s: None)
    rows = SILVER_ROWS + [row(GOLD), row(GOLD, "order_id")]
    glue, athena = FakeGlue({SILVER: glue_table()}), FakeAthena()
    summary = mp.run(FakeS3(sheet(rows)), glue, athena, args(), NOW)
    assert summary["glue_written"] == [SILVER] and summary["gold_rows"] == 2
    assert summary["glue_unchanged"] == []
    assert summary["review_rows_added"] == 5 and summary["changed"] == 2
    assert len(glue.updates) == 1  # Gold is not written to the catalog by this job


def test_running_the_same_sheet_again_writes_nothing_anywhere(monkeypatch):
    monkeypatch.setattr(mp.time, "sleep", lambda s: None)
    rows = SILVER_ROWS + [row(GOLD), row(GOLD, "order_id")]
    glue = FakeGlue({SILVER: glue_table()})
    mp.run(FakeS3(sheet(rows)), glue, FakeAthena(), args(), NOW)
    again = mp.run(FakeS3(sheet(rows)), glue, FakeAthena(existing=5), args(), NOW)
    assert again["glue_written"] == [] and again["glue_unchanged"] == [SILVER]
    assert again["review_rows_added"] == 0 and len(glue.updates) == 1


def test_a_bad_sheet_writes_nothing_at_all():
    rows = copy.deepcopy(SILVER_ROWS)
    rows[2]["decision"] = ""
    glue, athena = FakeGlue({SILVER: glue_table()}), FakeAthena()
    with pytest.raises(ValueError, match="nothing was written"):
        mp.run(FakeS3(sheet(rows)), glue, athena, args(), NOW)
    assert glue.updates == [] and athena.queries == []


def test_a_silver_table_that_cannot_be_updated_stops_before_any_write():
    rows = SILVER_ROWS + [row("edp_beta_silver.payments"), row("edp_beta_silver.payments", "x")]
    glue, athena = FakeGlue({SILVER: glue_table(), "edp_beta_silver.payments": glue_table()}), \
        FakeAthena()
    with pytest.raises(ValueError, match="cannot prepare"):
        mp.run(FakeS3(sheet(rows)), glue, athena, args(), NOW)
    assert glue.updates == [] and athena.queries == []


def test_validate_only_reads_and_checks_but_writes_nothing():
    glue, athena = FakeGlue({SILVER: glue_table()}), FakeAthena()
    summary = mp.run(FakeS3(sheet(SILVER_ROWS)), glue, athena, args(validate_only=True), NOW)
    assert summary["validate_only"] and glue.updates == [] and athena.queries == []


def test_arguments_need_a_reviewer():
    parsed = mp.parse_args(["--stage", "beta", "--reviewer", " akshay ", "--validate_only", "true",
                            "--JOB_NAME", "x"])
    assert parsed.reviewer == "akshay" and parsed.validate_only is True
    assert parsed.workgroup == "edp-beta-metadata" and parsed.silver_bucket == BUCKET
    with pytest.raises(SystemExit):
        mp.parse_args(["--stage", "beta"])
    with pytest.raises(SystemExit):
        mp.parse_args(["--stage", "beta", "--reviewer", "  "])


def test_the_job_file_runs_on_python_39():
    import ast
    tree = ast.parse((ROOT / "glue/metadata_publish.py").read_text(), feature_version=(3, 9))
    assert not [n for n in ast.walk(tree) if isinstance(n, ast.Match)]
    text = (ROOT / "glue/metadata_publish.py").read_text()
    assert "datetime.UTC" not in text and " | None" not in text.replace("# ", "#")
