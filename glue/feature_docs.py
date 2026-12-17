"""The text of the feature tables and groups (Day 11 Task 7), in config/metadata/features.json.

An Iceberg commit rewrites the Glue table and drops its description and column comments (Day 10),
so the jobs that write a table put the text back right after every write:
- feature_build.py: customer_features_daily and product_features_daily (apply_table);
- training_set.py: customer_labels and customer_training_set (apply_table);
- feature_ingest.py: a description on every feature of the two SageMaker feature groups
  (apply_feature_metadata), after a successful run.
apply_table keeps every table parameter (metadata_location, table_type ...) as it is and never
touches a SageMaker offline-store database. Nothing at import time touches AWS.
"""

import json
from pathlib import Path

REGION = "us-east-1"
DOCS_FILE = "features.json"
REPO_COPY = Path(__file__).resolve().parents[1] / "config" / "metadata" / DOCS_FILE
GLUE_COLUMN_COMMENT_MAX = 255  # Glue's limit for a column comment
GLUE_DESCRIPTION_MAX = 2048  # Glue's limit for a table description
FEATURE_DESCRIPTION_MAX = 255  # SageMaker's limit for a feature description
# What a Glue TableInput accepts; get_table returns more (CreateTime, DatabaseName, ...).
TABLE_INPUT_KEYS = ("Name", "Description", "Owner", "LastAccessTime", "LastAnalyzedTime",
                    "Retention", "StorageDescriptor", "PartitionKeys", "ViewOriginalText",
                    "ViewExpandedText", "TableType", "Parameters", "TargetTable")
WRITE_RETRIES = 4


class DocsError(Exception):
    """The text does not cover a table, or a table cannot be documented."""


def load(path=None):
    """The docs: `path`, else features.json in the working directory (Glue's --extra-files copies it
    there), else the copy in the repo."""
    tried = []
    for candidate in ([Path(path)] if path else []) + [Path(DOCS_FILE), REPO_COPY]:
        tried.append(str(candidate))
        if candidate.is_file():
            return json.loads(candidate.read_text())
    raise DocsError(f"{DOCS_FILE} not found (tried {', '.join(tried)})")


def table_docs(docs, table):
    if table not in docs["tables"]:
        raise DocsError(f"no text for table {table}")
    return docs["tables"][table]


def missing_columns(docs, table, columns):
    """Columns (of the table or feature group) the text does not cover, or covers with nothing."""
    text = table_docs(docs, table)["columns"]
    return [c for c in columns if not (text.get(c) or "").strip()]


def group_descriptions(docs, entity):
    """{feature name: description} of one feature group: the text of its table's columns."""
    return dict(table_docs(docs, docs["feature_groups"][entity])["columns"])


def table_input(got, docs, table):
    """The Glue TableInput of `got` with the description and every column's comment put back.
    Everything else, Parameters (metadata_location ...) and the column types, stays as it is."""
    entry = table_docs(docs, table)
    result = {k: got[k] for k in TABLE_INPUT_KEYS if k in got}
    columns = [dict(c) for c in (result.get("StorageDescriptor") or {}).get("Columns", [])]
    missing = missing_columns(docs, table, [c["Name"] for c in columns])
    if missing:
        raise DocsError(f"{table}: no text for column(s) {', '.join(missing)}")
    for column in columns:
        column["Comment"] = entry["columns"][column["Name"]]
    result["Description"] = entry["description"]
    result["StorageDescriptor"] = dict(result["StorageDescriptor"], Columns=columns)
    return result


def apply_table(glue, database, table, docs, log=print):
    """Put the description and the column comments of `database.table` back (after a write).

    With the table's VersionId, Glue refuses the write if the table changed since the read (an
    Iceberg commit); then it is read again and the text added again, up to WRITE_RETRIES times."""
    if database.endswith("_featurestore"):
        raise DocsError(f"{database}: SageMaker's offline-store tables are never changed here")
    for attempt in range(WRITE_RETRIES):
        got = glue.get_table(DatabaseName=database, Name=table)["Table"]
        new = table_input(got, docs, table)
        version = {"VersionId": got["VersionId"]} if got.get("VersionId") else {}
        try:
            glue.update_table(DatabaseName=database, TableInput=new, SkipArchive=True, **version)
            log(f"docs {database}.{table}: description and "
                f"{len(new['StorageDescriptor']['Columns'])} column comment(s) applied")
            return
        except glue.exceptions.ConcurrentModificationException:
            if attempt == WRITE_RETRIES - 1:
                raise


def apply_after_write(database, table, docs=None, glue=None, log=print):
    import boto3

    glue = glue or boto3.client("glue", region_name=REGION)
    apply_table(glue, database, table, docs or load(), log)


def apply_feature_metadata(sm, groups, docs, log=print):
    """A description on every feature of the feature groups. groups: {entity: group name}.
    Fails (before changing anything in that group) if the group lacks a feature the text names or
    the text lacks one the group has."""
    done = 0
    for entity, group in sorted(groups.items()):
        wanted = group_descriptions(docs, entity)
        have = [f["FeatureName"] for f in sm.describe_feature_group(
            FeatureGroupName=group)["FeatureDefinitions"]]
        extra, absent = sorted(set(have) - set(wanted)), sorted(set(wanted) - set(have))
        if extra or absent:
            raise DocsError(f"{group}: text and features differ (no text for {extra}, "
                            f"no such feature {absent})")
        for name in have:
            sm.update_feature_metadata(FeatureGroupName=group, FeatureName=name,
                                       Description=wanted[name])
            done += 1
    log(f"docs: {done} feature description(s) set on {len(groups)} feature group(s)")
    return done
