"""Data quality checks for the Bronze job (docs/dq-rules.md rules 6, 7 and 12).

Pure Python: awsglue and awsgluedq are imported inside evaluate(), so everything else runs and
is tested without Glue, Spark or AWS.

Settings come from config/dq/bronze.json. A source config may override them with an optional
section; every key is optional:

    "dq": {"not_empty": "critical|warning", "freshness_hours": 26,
           "freshness_level": "critical|warning"}
"""

from datetime import UTC
from urllib.parse import unquote

CRITICAL = "critical"
WARNING = "warning"
PASSED = "Passed"
FAILED = "Failed"
SETTINGS = ("not_empty", "freshness_hours", "freshness_level")
# JSON inputs leave out columns that are null in every record (DynamoDB has no null attributes).
SPARSE_FORMATS = ("jsonl", "ddb_export")


class DataQualityError(Exception):
    pass


def settings_for(source_config, defaults):
    """The defaults with this source's "dq" overrides on top. Keys starting with _ are notes."""
    override = source_config.get("dq", {})
    unknown = sorted(k for k in override if k not in SETTINGS and not k.startswith("_"))
    if unknown:
        raise ValueError(f"unknown dq setting(s): {', '.join(unknown)}")
    merged = {k: override.get(k, defaults.get(k)) for k in SETTINGS}
    for key in ("not_empty", "freshness_level"):
        if merged[key] not in (CRITICAL, WARNING):
            raise ValueError(f"dq {key} must be critical or warning, not {merged[key]!r}")
    if not isinstance(merged["freshness_hours"], int | float) or merged["freshness_hours"] <= 0:
        raise ValueError("dq freshness_hours must be a positive number")
    return merged


def _bronze_names(silver_config, names):
    """Turn rename targets back into Bronze names and leave Silver constants out."""
    back = {new: old for old, new in silver_config.get("renames", {}).items()}
    constants = set(silver_config.get("constants", {}))
    return [back.get(n, n) for n in names if back.get(n, n) not in constants]


def rules_for(source_config, table, *, defaults):
    """(DQDL ruleset text, {rule: level}) for one Bronze table: rule 7. Rule 6 is checked file
    by file, see expected_columns and column_results."""
    _table_config(source_config, table)
    levels = {"RowCount > 0": settings_for(source_config, defaults)["not_empty"]}
    ruleset = "Rules = [\n    " + ",\n    ".join(levels) + "\n]"
    return ruleset, levels


def _table_config(source_config, table):
    for t in source_config["tables"]:
        if t["table"] == table:
            return t
    raise ValueError(f"{table} is not a table of source {source_config.get('source')}")


def expected_columns(source_config, table, inp, *, defaults, silver_config=None):
    """Columns every new file of one input must have, by the names used in the file.

    silver_config is the parsed config/silver/<table>.json, or None when Silver does not read
    the table (then nothing is expected).

    Parquet carries its whole schema: every column Silver reads, plus the input's operation and
    change-time columns. (_ingested_at and _batch_id are added by the job; a file without the
    sequence column is allowed.) JSON from DynamoDB leaves null attributes out, so only what is
    always there: the table keys and the required columns.
    """
    table_config = _table_config(source_config, table)
    if silver_config is None:
        return []
    if silver_config["bronze_table"] != table:
        raise ValueError(f"silver config reads {silver_config['bronze_table']}, not {table}")
    if inp["format"] in SPARSE_FORMATS:
        names = table_config["keys"] + defaults["required_columns"].get(table, [])
        return list(dict.fromkeys(_bronze_names(silver_config, names)))
    names = _bronze_names(silver_config, [c["name"] for c in silver_config["columns"]])
    return names + [inp[k] for k in ("op_column", "change_ts_column") if k in inp]


def column_results(files):
    """Rule 6. files: [(file, expected columns, columns the file has)].

    Returns one (rule, level, outcome, detail) per expected column, naming the files without it.
    """
    missing = {}  # column -> files without it
    for name, expected, present in files:
        for column in expected:
            lacking = missing.setdefault(column, [])
            if column not in present:
                lacking.append(name)
    rows = []
    for column, lacking in missing.items():
        shown = ", ".join(lacking[:5])
        if len(lacking) > 5:
            shown += f" and {len(lacking) - 5} more"
        detail = f"missing in {shown}" if lacking else None
        outcome = FAILED if lacking else PASSED
        rows.append((f'ColumnExists "{column}"', CRITICAL, outcome, detail))
    return rows


def missing_columns(files):
    """Rule 6 by file. files as for column_results -> [(file, rule, reason)], one per gap."""
    return [(name, f'ColumnExists "{column}"', f'column "{column}" is missing')
            for name, expected, present in files for column in expected if column not in present]


def offending_files(results, table_files, missing):
    """[(file, rule, reason)] behind the critical failures.

    results: [(table, rule, level, outcome, detail)]. missing: [(table, file, rule, reason)] from
    rule 6. Any other critical on a table blames all of that table's new files (table_files).
    A critical with no table (freshness) has no file.
    """
    out = [(name, rule, reason) for _, name, rule, reason in missing]
    for table, rule, level, outcome, detail in results:
        if level != CRITICAL or outcome == PASSED or rule.startswith("ColumnExists "):
            continue
        out += [(name, rule, detail or rule) for name in table_files.get(table, [])]
    return list(dict.fromkeys(out))


def split_s3(uri):
    """s3://bucket/key -> (bucket, key). Spark reports file names percent-encoded."""
    if not uri.startswith("s3://") or "/" not in uri[5:]:
        raise ValueError(f"not an s3 file: {uri}")
    bucket, key = uri[5:].split("/", 1)
    return bucket, unquote(key)


def quarantine_prefix(source, run_id):
    return f"_quarantine/{source}/{run_id}/"


def quarantine_key(source, run_id, file_uri):
    """The original key under the quarantine prefix, so equal file names cannot collide."""
    return quarantine_prefix(source, run_id) + split_s3(file_uri)[1]


def reason_records(source, run_id, offenders, time):
    """The content of _reason.json. offenders: [(file, rule, reason)]."""
    return [{"run_id": run_id, "source": source, "file": name, "rule": rule, "reason": reason,
             "time": time.isoformat()} for name, rule, reason in offenders]


def judge(results, levels):
    """[(rule, outcome, failure reason)] -> [(rule, level, outcome, detail)].

    Fails closed: a rule whose text is not in the map counts as critical, and fewer results
    than rules adds a critical failure.
    """
    out = [(rule, levels.get(rule, CRITICAL), outcome, reason) for rule, outcome, reason in results]
    if len(results) < len(levels):
        detail = f"{len(results)} results for {len(levels)} rules"
        out.append(("all rules evaluated", CRITICAL, FAILED, detail))
    return out


def freshness(loads, source, now, max_hours):
    """(hours since this source's last load or None, passed).

    loads: rows with "source" and "loaded_at" (from _load_history). Naive times are UTC.
    """
    times = [r["loaded_at"] for r in loads if r["source"] == source and r["loaded_at"]]
    if not times:
        return None, False
    last = max(t if t.tzinfo else t.replace(tzinfo=UTC) for t in times)
    hours = (now - last).total_seconds() / 3600
    return hours, hours <= max_hours


def evaluate(df, ruleset, context_name):
    """Run a DQDL ruleset on df with Glue Data Quality, publishing off.

    Returns [(rule, outcome, failure reason)].
    """
    from awsglue.context import GlueContext
    from awsglue.dynamicframe import DynamicFrame
    from awsgluedq.transforms import EvaluateDataQuality

    glue_context = GlueContext(df.sparkSession.sparkContext)
    result = EvaluateDataQuality.apply(
        frame=DynamicFrame.fromDF(df, glue_context, "dq_batch"),
        ruleset=ruleset,
        publishing_options={
            "dataQualityEvaluationContext": context_name,
            "enableDataQualityCloudWatchMetrics": False,
            "enableDataQualityResultsPublishing": False,
        },
    )
    return [(r["Rule"], r["Outcome"], r["FailureReason"]) for r in result.toDF().collect()]
