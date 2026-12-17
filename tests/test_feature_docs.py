"""The text of the feature tables and groups (config/metadata/features.json, glue/feature_docs.py):
it covers every column, comes from docs/features.md, is put back after every write, keeps the
table parameters, and reaches the feature groups. No AWS."""

from __future__ import annotations

import ast
import copy
import json
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "glue"))

import feature_build as fb  # noqa: E402
import feature_docs as fd  # noqa: E402
import training_set as ts  # noqa: E402

DOCS = fd.load(str(ROOT / "config/metadata/features.json"))


def ddl_columns(ddl):
    return [part.split()[0] for part in ddl.split(", ")]


def stack_feature_groups():
    tree = ast.parse((ROOT / "infra/stacks/lakehouse.py").read_text())
    return next(ast.literal_eval(node.value) for node in tree.body
                if isinstance(node, ast.Assign)
                and getattr(node.targets[0], "id", "") == "FEATURE_GROUPS")


# ---------- the text ----------


def test_the_text_covers_every_column_of_the_four_tables():
    wanted = {
        fb.CUSTOMER_TABLE: ddl_columns(fb.DDL[fb.CUSTOMER_TABLE]),
        fb.PRODUCT_TABLE: ddl_columns(fb.DDL[fb.PRODUCT_TABLE]),
        ts.LABELS_TABLE: ddl_columns(ts.DDL[ts.LABELS_TABLE]),
        ts.TRAINING_TABLE: ddl_columns(ts.DDL[ts.TRAINING_TABLE]),
    }
    assert set(DOCS["tables"]) == set(wanted)
    for table, columns in wanted.items():
        assert fd.missing_columns(DOCS, table, columns) == [], table
        assert set(DOCS["tables"][table]["columns"]) == set(columns), table  # and nothing extra
        assert DOCS["tables"][table]["description"].strip()


def test_the_text_covers_every_feature_of_the_two_groups():
    for entity, (key, _, features) in stack_feature_groups().items():
        names = [key, "event_time", "feature_date", *(name for name, _ in features)]
        descriptions = fd.group_descriptions(DOCS, entity)
        assert sorted(descriptions) == sorted(names), entity
        assert all(text.strip() for text in descriptions.values())


def test_the_limits_of_glue_and_sagemaker_are_respected():
    for table, entry in DOCS["tables"].items():
        assert len(entry["description"]) <= fd.GLUE_DESCRIPTION_MAX, table
        for column, text in entry["columns"].items():
            assert 20 < len(text) <= min(fd.GLUE_COLUMN_COMMENT_MAX, fd.FEATURE_DESCRIPTION_MAX), (
                table, column)


def test_the_feature_definitions_are_the_ones_in_docs_features_md():
    """No generated text: each feature's definition is copied from the table in docs/features.md."""
    rows = re.findall(r"^\| (customer|product) \| `\w+` \| `(\w+)` \| (.+?) \| \w+ \|$",
                      (ROOT / "docs/features.md").read_text(), re.M)
    assert len(rows) == 5
    table = {"customer": fb.CUSTOMER_TABLE, "product": fb.PRODUCT_TABLE}
    for entity, feature, definition in rows:
        comment = DOCS["tables"][table[entity]]["columns"][feature]
        assert comment.startswith(definition.replace("`", "")), feature  # no markdown
    # the training set repeats the customer features' text word for word
    customer = DOCS["tables"][fb.CUSTOMER_TABLE]["columns"]
    training = DOCS["tables"][ts.TRAINING_TABLE]["columns"]
    for name in ("order_count_30d", "avg_order_value_90d", "return_rate_90d",
                 "days_since_last_order"):
        assert training[name] == customer[name]


def test_the_stage_is_never_written_in_the_text():
    text = json.dumps(DOCS)
    for word in ("edp_beta", "edp-beta", "edp_gamma", "edp_prod"):
        assert word not in text


# ---------- putting it back after a write ----------

PARAMS = {"table_type": "ICEBERG", "metadata_location": "s3://gold/features/t/metadata/00007.json",
          "previous_metadata_location": "s3://gold/features/t/metadata/00006.json"}


class Conflict(Exception):
    pass


class FakeGlue:
    """A Glue client with one table whose commit wiped the text."""

    class exceptions:  # noqa: N801
        ConcurrentModificationException = Conflict

    def __init__(self, table, columns, conflicts=0):
        self.table = {
            "Name": table, "DatabaseName": "edp_beta_features", "CreateTime": "x",
            "VersionId": "7", "TableType": "EXTERNAL_TABLE", "Parameters": dict(PARAMS),
            "PartitionKeys": [{"Name": "feature_date", "Type": "date"}],
            "StorageDescriptor": {"Location": "s3://gold/features/t", "Columns": [
                {"Name": n, "Type": t, "Parameters": {"iceberg.field.id": str(i)}}
                for i, (n, t) in enumerate(columns)]}}
        self.updates, self.conflicts = [], conflicts

    def get_table(self, DatabaseName, Name):  # noqa: N803
        return {"Table": copy.deepcopy(self.table)}

    def update_table(self, DatabaseName, TableInput, **kw):  # noqa: N803
        if self.conflicts:
            self.conflicts -= 1
            self.table["VersionId"] = str(int(self.table["VersionId"]) + 1)  # a commit happened
            raise Conflict()
        self.updates.append((DatabaseName, TableInput, kw))


def customer_glue(**kw):
    columns = [(c.split()[0], c.split()[1]) for c in fb.DDL[fb.CUSTOMER_TABLE].split(", ")]
    return FakeGlue(fb.CUSTOMER_TABLE, columns, **kw)


def test_apply_puts_back_the_description_and_every_comment_and_keeps_the_parameters():
    glue, lines = customer_glue(), []
    fd.apply_table(glue, "edp_beta_features", fb.CUSTOMER_TABLE, DOCS, log=lines.append)
    ((database, new, kw),) = glue.updates
    assert database == "edp_beta_features" and kw == {"SkipArchive": True, "VersionId": "7"}
    entry = DOCS["tables"][fb.CUSTOMER_TABLE]
    assert new["Description"] == entry["description"]
    columns = new["StorageDescriptor"]["Columns"]
    assert [c["Comment"] for c in columns] == [entry["columns"][c["Name"]] for c in columns]
    assert new["Parameters"] == PARAMS  # metadata_location and the rest, untouched
    assert all(c["Parameters"] == {"iceberg.field.id": str(i)} and c["Type"] for i, c in
               enumerate(columns))  # types and column parameters kept
    assert new["PartitionKeys"] == glue.table["PartitionKeys"] and "CreateTime" not in new
    assert new["StorageDescriptor"]["Location"] == "s3://gold/features/t"
    assert "7 column comment(s)" in lines[0]


def test_a_commit_between_the_read_and_the_write_is_retried_on_the_new_version():
    glue = customer_glue(conflicts=2)
    fd.apply_table(glue, "edp_beta_features", fb.CUSTOMER_TABLE, DOCS, log=lambda m: None)
    assert glue.updates[0][2]["VersionId"] == "9"  # read again each time
    glue = customer_glue(conflicts=9)
    with pytest.raises(Conflict):
        fd.apply_table(glue, "edp_beta_features", fb.CUSTOMER_TABLE, DOCS, log=lambda m: None)


def test_a_table_column_without_text_stops_before_any_write():
    glue = FakeGlue(fb.CUSTOMER_TABLE, [("customer_id", "string"), ("surprise", "int")])
    with pytest.raises(fd.DocsError, match="no text for column.*surprise"):
        fd.apply_table(glue, "edp_beta_features", fb.CUSTOMER_TABLE, DOCS)
    assert glue.updates == []
    with pytest.raises(fd.DocsError, match="no text for table"):
        fd.apply_table(glue, "edp_beta_features", "other_table", DOCS)


def test_the_sagemaker_offline_store_tables_are_never_touched():
    glue = customer_glue()
    with pytest.raises(fd.DocsError, match="offline-store"):
        fd.apply_table(glue, "edp_beta_featurestore", "customer_features", DOCS)
    assert glue.updates == []


class FakeSession:
    """A DataFrame and a Spark session that only record the order of what happens."""

    def __init__(self, events):
        self.events = events

    def sql(self, text):
        self.events.append(("sql", text.split("(")[0].strip()))

    def writeTo(self, name):  # noqa: N802
        self.events.append(("writeTo", name))
        events = self.events
        return type("W", (), {"overwrite": lambda s, cond: events.append(("overwrite", cond))})()


@pytest.mark.parametrize("module, tables", [
    (fb, [fb.CUSTOMER_TABLE, fb.PRODUCT_TABLE]), (ts, [ts.LABELS_TABLE, ts.TRAINING_TABLE])])
def test_each_job_puts_the_text_back_right_after_the_overwrite(module, tables, monkeypatch):
    pytest.importorskip("pyspark")
    monkeypatch.setattr("pyspark.sql.functions.expr", lambda text: text)
    events = []
    monkeypatch.setattr(fd, "apply_after_write",
                        lambda database, table, docs=None, glue=None, log=print: events.append(
                            ("docs", database, table)))
    session = FakeSession(events)
    for table in tables:
        module.write(session, "glue.edp_beta_features", table, session, "s3://g/features",
                     fb.date(2026, 10, 1), fb.date(2026, 10, 2))
    names = [e[0] for e in events]
    assert names == ["sql", "writeTo", "overwrite", "docs"] * 2  # the text follows every write
    assert [e[1:] for e in events if e[0] == "docs"] == [
        ("edp_beta_features", t) for t in tables]  # the database without the catalog prefix


# ---------- the feature groups ----------


class FakeSageMaker:
    def __init__(self, features):
        self.features, self.updates = features, []

    def describe_feature_group(self, FeatureGroupName):  # noqa: N803
        names = self.features[FeatureGroupName]
        return {"FeatureDefinitions": [{"FeatureName": n} for n in names]}

    def update_feature_metadata(self, **kw):
        self.updates.append(kw)


def groups_fake():
    return {g: [name for name in fd.group_descriptions(DOCS, e)]
            for e, g in (("customer", "edp-beta-customer-features"),
                         ("product", "edp-beta-product-features"))}


def test_every_feature_of_the_two_groups_gets_its_description():
    sm = FakeSageMaker(groups_fake())
    done = fd.apply_feature_metadata(sm, {"customer": "edp-beta-customer-features",
                                          "product": "edp-beta-product-features"}, DOCS,
                                     log=lambda m: None)
    assert done == 7 + 4 == len(sm.updates)
    got = {(u["FeatureGroupName"], u["FeatureName"]): u["Description"] for u in sm.updates}
    assert got[("edp-beta-customer-features", "order_count_30d")] == (
        DOCS["tables"][fb.CUSTOMER_TABLE]["columns"]["order_count_30d"])
    assert got[("edp-beta-product-features", "product_return_rate_90d")].startswith(
        "Units returned")
    assert {g for g, _ in got} == {"edp-beta-customer-features", "edp-beta-product-features"}


def test_a_group_that_differs_from_the_text_changes_nothing_in_that_group():
    features = groups_fake()
    features["edp-beta-customer-features"].append("surprise")
    sm = FakeSageMaker(features)
    with pytest.raises(fd.DocsError, match="surprise"):
        fd.apply_feature_metadata(sm, {"customer": "edp-beta-customer-features"}, DOCS)
    assert sm.updates == []


def test_the_docs_are_found_in_the_working_directory_or_the_repo(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)  # Glue's --extra-files puts features.json here
    (tmp_path / "features.json").write_text('{"tables": {}, "feature_groups": {}}')
    assert fd.load() == {"tables": {}, "feature_groups": {}}
    (tmp_path / "features.json").unlink()
    assert fd.load() == DOCS  # the repo's copy
    monkeypatch.setattr(fd, "REPO_COPY", tmp_path / "nowhere.json")
    with pytest.raises(fd.DocsError, match="not found"):
        fd.load()
