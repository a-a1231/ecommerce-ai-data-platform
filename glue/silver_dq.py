"""Data quality checks for the Silver job with Deequ (docs/dq-rules.md rules 1-5, 8, 9, 11).

The rules of one table come from config/silver/<table>.json: "keys" (rule 1), "dq.required" (2),
"validity.non_negative" (3), "dq.invalid_share" (4), "validity.accepted" (5), "dq.not_null" (8),
"dq.not_blank_warning" (9) and "dq.volume" (11). Rule 10 is a dbt test, not checked here.

Which rows each rule looks at, on the cleaned batch before the MERGE:
- 1 and 4: every row.
- 3, 5, 8: every row that will be written (not a delete). clean() already marks a negative amount
  or an unknown value as invalid (and turns an unknown orders status code into NULL), so looking
  only at valid rows could never catch it. One such row stops the batch, however large it is.
- 2, 9: rows that will be written and have _is_valid = true.
Delete rows are left out of the value rules: they carry little but the key and write nothing.
After the MERGE: rule 1 on the whole table, and rule 11 on the table's rows per business day.

pydeequ and the Deequ jar are only needed when checks run; importing this module needs neither.
"""

import os
from datetime import timedelta

os.environ["SPARK_VERSION"] = "3.5"  # pydeequ reads this when imported (Glue 5.0 is Spark 3.5.4)

CRITICAL = "critical"
WARNING = "warning"
PASSED = "Passed"
FAILED = "Failed"
BUSINESS_TZ = "America/New_York"  # same day as dbt/macros/to_eastern_date.sql
DQ_DDL = ("run_ts timestamp, stage string, layer string, source string, `table` string, "
          "batch_id string, rule string, level string, outcome string, detail string")
SETTINGS = ("source", "required", "not_null", "not_blank_warning", "invalid_share", "volume")
VOLUME_KEYS = ("day_column", "critical_min", "warning_min", "warning_max")
# One offending row (or one per rule that no single row breaks) of a critical failure.
OFFENDER_DDL = "key string, rule string, reason string, _change_ts timestamp"
QUARANTINE_CAP = 1000  # rows per rule per run
DUPLICATES = "duplicate keys"  # marks a uniqueness rule: its offenders are the repeated keys


class DataQualityError(Exception):
    pass


def settings(cfg):
    """The "dq" section of a silver config, checked. Keys starting with _ are notes."""
    dq = cfg.get("dq")
    if dq is None:
        raise ValueError("silver config is missing 'dq'")
    unknown = sorted(k for k in dq if k not in SETTINGS and not k.startswith("_"))
    if unknown:
        raise ValueError(f"unknown dq setting(s): {', '.join(unknown)}")
    for key in ("source", "invalid_share", "volume"):
        if key not in dq:
            raise ValueError(f"dq is missing '{key}'")
    share = dq["invalid_share"]
    if not 0 <= share["warning"] <= share["critical"] <= 1:
        raise ValueError("dq invalid_share needs 0 <= warning <= critical <= 1")
    if sorted(dq["volume"]) != sorted(VOLUME_KEYS):
        raise ValueError(f"dq volume needs exactly {', '.join(VOLUME_KEYS)}")
    columns = {cfg.get("renames", {}).get(c["name"], c["name"]) for c in cfg["columns"]}
    columns |= set(cfg.get("constants", {}))
    named = (dq.get("required", []) + dq.get("not_null", []) + dq.get("not_blank_warning", [])
             + [dq["volume"]["day_column"]]
             + list(cfg.get("validity", {}).get("accepted", {})))
    missing = sorted(set(named) - columns)
    if missing:
        raise ValueError(f"dq names columns Silver does not have: {', '.join(missing)}")
    return {"required": [], "not_null": [], "not_blank_warning": [], **dq}


def _in_list(column, values):
    listed = ", ".join("'" + str(v).replace("'", "''") + "'" for v in values)
    return f"{column} IS NULL OR {column} IN ({listed})"


def _all(value):
    return value == 1.0


def batch_rules(cfg):
    """{phase: [(rule, level, constraint, bad)]}.

    constraint adds itself to a pydeequ Check. bad says which rows break the rule: a SQL
    condition, DUPLICATES, or None when no single row does (a share).
    """
    dq = settings(cfg)
    keys = cfg["keys"]
    every = [(f'IsComplete "{k}"', CRITICAL, lambda c, k=k: c.isComplete(k), f"{k} IS NULL")
             for k in keys]
    every.append((f'IsUnique "{", ".join(keys)}"', CRITICAL,
                  lambda c: c.hasUniqueness(list(keys), _all), DUPLICATES))
    for level in (WARNING, CRITICAL):
        limit = dq["invalid_share"][level]
        every.append((
            f"Invalid share <= {limit:.0%}", level,
            lambda c, level=level, limit=limit: c.satisfies(
                "_is_valid", f"invalid share {level}", lambda v: v >= 1 - limit),
            # the critical share names its rows; the warning is alert only
            "NOT _is_valid" if level == CRITICAL else None,
        ))
    written = [(f'IsComplete "{n}" (status)', CRITICAL, lambda c, n=n: c.isComplete(n),
                f"{n} IS NULL") for n in dq["not_null"]]
    valid = [(f'IsComplete "{n}"', CRITICAL, lambda c, n=n: c.isComplete(n), f"{n} IS NULL")
             for n in dq["required"]]
    for name in cfg["validity"]["non_negative"]:
        # NULL is fine here (an optional amount); required columns are rule 2.
        written.append((f'IsNonNegative "{name}"', CRITICAL,
                      lambda c, n=name: c.satisfies(f"{n} IS NULL OR {n} >= 0",
                                                    f"{n} non negative", _all),
                      f"{name} < 0"))
    for name, values in cfg["validity"]["accepted"].items():  # NULL passes: rules 2 and 8
        written.append((f'AllowedValues "{name}"', CRITICAL,
                        lambda c, n=name, v=values: c.satisfies(_in_list(n, v),
                                                                f"{n} allowed", _all),
                        f"NOT ({_in_list(name, values)})"))
    for name in dq["not_blank_warning"]:
        valid.append((f'NotBlank "{name}"', WARNING,
                      lambda c, n=name: c.satisfies(f"coalesce(trim({n}), '') <> ''",
                                                    f"{n} not blank", _all),
                      f"coalesce(trim({name}), '') = ''"))
    return {"all": every, "written": written, "valid": valid}


def run_deequ(df, rules, metrics_path, run_ms, tags):
    """Run the rules on df and append the metrics to the repository file.

    Returns [(rule, level, outcome, detail)], one per rule. An empty df passes: Deequ would fail
    it, but "nothing to check" is not bad data.
    """
    if not rules:
        return []
    if df.isEmpty():
        return [(rule, level, PASSED, "no rows to check") for rule, level, *_ in rules]

    from pydeequ.checks import Check, CheckLevel
    from pydeequ.repository import FileSystemMetricsRepository, ResultKey
    from pydeequ.verification import VerificationResult, VerificationSuite

    spark = df.sparkSession
    repository = FileSystemMetricsRepository(spark, metrics_path)
    run = VerificationSuite(spark).onData(df).useRepository(repository)
    for rule, _, constraint, *_ in rules:  # one Check per rule, named after it
        run = run.addCheck(constraint(Check(spark, CheckLevel.Error, rule)))
    result = run.saveOrAppendResult(ResultKey(spark, run_ms, tags)).run()
    got = {r["check"]: r for r in
           VerificationResult.checkResultsAsDataFrame(spark, result).collect()}
    out = []
    for rule, level, *_ in rules:
        row = got.get(rule)
        if row is None:  # fail closed
            out.append((rule, CRITICAL, FAILED, "not evaluated"))
        elif row["constraint_status"] == "Success":
            out.append((rule, level, PASSED, None))
        else:
            out.append((rule, level, FAILED, row["constraint_message"]))
    return out


def batch_frames(cleaned):
    """The rows each group of batch_rules looks at."""
    written = cleaned.where("coalesce(_op, '') <> 'D'")
    return {"all": cleaned, "written": written, "valid": written.where("_is_valid")}


def check_batch(cleaned, cfg, metrics_path, run_ms):
    """Rules 1-5, 8 and 9 on the cleaned batch, before anything is merged."""
    frames = batch_frames(cleaned)
    results = []
    for phase, rules in batch_rules(cfg).items():
        tags = {"table": cfg["table"], "rows": phase}
        results += run_deequ(frames[phase], rules, metrics_path, run_ms, tags)
    return results


def _business_day(column):
    return f"to_date(from_utc_timestamp({column}, '{BUSINESS_TZ}'))"


def day_counts(table, batch, day_column):
    """(day, rows in the table) for every full day the batch touched.

    The table's first and last day are left out as partial. A touched day with no rows left
    (all deleted) counts 0.
    """
    day = _business_day(day_column)
    span = table.selectExpr(f"{day} AS day").selectExpr("min(day) AS lo", "max(day) AS hi").first()
    if span.lo is None or span.hi - span.lo < timedelta(days=2):
        return None
    inside = f"day > DATE '{span.lo}' AND day < DATE '{span.hi}'"
    touched = batch.selectExpr(f"{day} AS day").where(inside).distinct()
    counts = table.selectExpr(f"{day} AS day").groupBy("day").count()
    return touched.join(counts, "day", "left").selectExpr("day", "coalesce(count, 0) AS rows")


def table_rules(cfg):
    """Rule 1 across the whole table, as batch_rules gives its rules."""
    keys = cfg["keys"]
    rules = [(f'IsComplete "{k}" in table', CRITICAL, lambda c, k=k: c.isComplete(k),
              f"{k} IS NULL") for k in keys]
    rules.append((f'IsUnique "{", ".join(keys)}" in table', CRITICAL,
                  lambda c: c.hasUniqueness(list(keys), _all), DUPLICATES))
    return rules


def check_table(table, batch, cfg, metrics_path, run_ms):
    """After the MERGE: rule 1 across the whole Silver table, and rule 11."""
    results = run_deequ(table, table_rules(cfg), metrics_path, run_ms,
                        {"table": cfg["table"], "rows": "table"})

    volume = settings(cfg)["volume"]
    low, warn_low, warn_high = (volume[k] for k in ("critical_min", "warning_min", "warning_max"))
    # (rule, level, constraint, is this day's count bad)
    bands = [
        (f"Rows per day >= {low}", CRITICAL,
         lambda c: c.hasMin("rows", lambda v: v >= low), lambda n: n < low),
        (f"Rows per day >= {warn_low}", WARNING,
         lambda c: c.hasMin("rows", lambda v: v >= warn_low), lambda n: n < warn_low),
        (f"Rows per day <= {warn_high}", WARNING,
         lambda c: c.hasMax("rows", lambda v: v <= warn_high), lambda n: n > warn_high),
    ]
    counts = day_counts(table, batch, volume["day_column"])
    days = [] if counts is None else sorted((r["day"], r["rows"]) for r in counts.collect())
    if not days:
        return results + [(rule, level, PASSED, "no full day touched")
                          for rule, level, _, _ in bands]
    banded = run_deequ(counts, [b[:3] for b in bands], metrics_path, run_ms,
                       {"table": cfg["table"], "rows": "per_day"})
    for (rule, level, outcome, detail), (_, _, _, bad) in zip(banded, bands, strict=True):
        if outcome != PASSED:
            named = ", ".join(f"{d}: {n}" for d, n in days if bad(n))
            detail = named or detail
        else:
            detail = f"{len(days)} full day(s)"
        results.append((rule, level, outcome, detail))
    return results


def raise_if_critical(table, results, when, note=""):
    failed = [f"{rule} ({detail})" for rule, level, outcome, detail in results
              if level == CRITICAL and outcome != PASSED]
    for rule, level, outcome, detail in results:
        if outcome != PASSED:
            print(f"DQ {level.upper()} {table}: {rule} -> {outcome} ({detail})")
    if failed:
        raise DataQualityError(f"{table} {when}: " + "; ".join(failed) + note)


def _key_text(keys):
    if len(keys) == 1:
        return f"CAST({keys[0]} AS string)"
    return "concat_ws('|', " + ", ".join(f"CAST({k} AS string)" for k in keys) + ")"


def _sql_text(text):
    return "'" + str(text).replace("\\", "\\\\").replace("'", "\\'") + "'"


def offending_rows(frames, rules, results, keys, cap=QUARANTINE_CAP):
    """The rows behind the critical failures, as OFFENDER_DDL; None if nothing is critical.

    frames and rules are keyed by phase, as batch_frames and batch_rules give them. A failed rule
    that no row can be named for (rows per day) gives one row with its detail and no key.
    """
    failed = {rule: detail for rule, level, outcome, detail in results
              if level == CRITICAL and outcome != PASSED}
    if not failed:
        return None
    where = {rule: (phase, bad) for phase, group in rules.items() for rule, _, _, bad in group}
    spark = next(iter(frames.values())).sparkSession
    parts = []
    for rule, detail in failed.items():
        phase, bad = where.get(rule, (None, None))
        rows = None
        if bad == DUPLICATES:
            rows = (frames[phase].groupBy(*keys)
                    .agg({"*": "count", "_change_ts": "max"})
                    .where("`count(1)` > 1")
                    .selectExpr(f"{_key_text(keys)} AS key", f"{_sql_text(rule)} AS rule",
                                "concat(`count(1)`, ' rows with this key') AS reason",
                                "`max(_change_ts)` AS _change_ts"))
        elif bad is not None:
            rows = frames[phase].where(bad).selectExpr(
                f"{_key_text(keys)} AS key", f"{_sql_text(rule)} AS rule",
                f"coalesce(_dq_reason, {_sql_text('breaks ' + rule)}) AS reason", "_change_ts")
        if rows is None or rows.isEmpty():
            parts.append(spark.createDataFrame([(None, rule, detail, None)], OFFENDER_DDL))
        else:
            parts.append(rows.limit(cap))
    out = parts[0]
    for part in parts[1:]:
        out = out.unionByName(part)
    return out


def _quarantine(quarantine, frames, rules, results, keys):
    """Hand the offending rows over. Best effort: the failure itself must be what is raised."""
    if quarantine is None:
        return
    try:
        rows = offending_rows(frames, rules, results, keys)
        if rows is not None:
            quarantine(rows)
    except Exception as err:
        print(f"quarantine not written: {err}")


def checked_merge(cleaned, cfg, *, merge, read_table, save, metrics_path, run_ms,
                  quarantine=None, snapshot=None, rollback=None):
    """Check the batch, MERGE, check the table. Results are saved before any raise.

    merge() writes the batch, read_table() returns the Silver table after it, save(results)
    stores [(rule, level, outcome, detail)], quarantine(rows) stores the offending rows of a
    critical failure (OFFENDER_DDL).

    snapshot() returns the table's current snapshot id (None if it has none yet); it is called
    just before the MERGE. If a critical check of the merged table fails, rollback(id) puts the
    table back to that snapshot before the error is raised, so a bad MERGE is not left in Silver.
    """
    results = check_batch(cleaned, cfg, metrics_path, run_ms)
    save(results)
    _quarantine(quarantine, batch_frames(cleaned), batch_rules(cfg), results, cfg["keys"])
    raise_if_critical(cfg["table"], results, "batch not merged")
    before = snapshot() if snapshot else None
    merge()
    table = read_table()
    results = check_table(table, cleaned, cfg, metrics_path, run_ms)
    save(results)
    _quarantine(quarantine, {"table": table}, {"table": table_rules(cfg)}, results, cfg["keys"])
    note = ""
    if rollback and any(lv == CRITICAL and out != PASSED for _, lv, out, _ in results):
        note = _roll_back(cfg["table"], before, rollback)
    raise_if_critical(cfg["table"], results, "merged, but the table fails", note)


def _roll_back(table, snapshot_id, rollback):
    """Undo the MERGE; the DQ error must be raised either way, so a failed rollback is only told."""
    if snapshot_id is None:
        return "; no snapshot before the MERGE, nothing to roll back to"
    try:
        rollback(snapshot_id)
    except Exception as err:  # noqa: BLE001
        print(f"ROLLBACK FAILED {table} to snapshot {snapshot_id}: {type(err).__name__}: {err}")
        return f"; ROLLBACK to snapshot {snapshot_id} FAILED ({type(err).__name__})"
    print(f"ROLLED BACK {table} to snapshot {snapshot_id}")
    return f"; rolled back to snapshot {snapshot_id}"


def stop_spark(spark):
    """pydeequ's assertions start a py4j callback server; left running it can hang the job."""
    spark.sparkContext._gateway.shutdown_callback_server()
    spark.stop()
