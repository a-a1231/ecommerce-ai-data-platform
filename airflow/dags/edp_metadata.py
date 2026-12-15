"""The plain-Python parts of the metadata DAGs (no Airflow import, so tests can use them).

metadata_refresh.py (weekly) uses: table_names, schema_entry, plan_changes, read_state, write_state,
build_pending_sheet, review_alert_text. silver_gold_dag.py uses reload_search_index (the task after
the embed job). Nothing here publishes a draft: the only places it writes are
_metadata/refresh/state.json and _metadata/review/pending/<date>.csv in the Silver bucket, and the
only index it touches is the search index (a load of profiles.jsonl).

Where the repo's own code comes from: the Airflow image mounts glue/, scripts/ and config/metadata/
under EDP_REPO_DIR (airflow/docker-compose.yaml) the way they sit in the repo, so the scripts find
the code and config they import. Locally and in tests it is the repo root.
"""
from __future__ import annotations

import csv
import hashlib
import io
import json
import os
import sys
from datetime import UTC, datetime
from pathlib import Path

STAGE = os.environ.get("EDP_STAGE", "beta")
ACCOUNT = "496744632397"
STATE_KEY = "_metadata/refresh/state.json"
PENDING_PREFIX = "_metadata/review/pending/"
DRAFTS_PREFIX = "_metadata/drafts/"


class RefreshError(Exception):
    pass


def repo_dir() -> Path:
    return Path(os.environ.get("EDP_REPO_DIR") or Path(__file__).resolve().parents[2])


def repo_module(folder: str, name: str):
    """Import glue/<name>.py or scripts/<name>.py from the repo (or its mount in the image)."""
    path = str(repo_dir() / folder)
    if path not in sys.path:
        sys.path.append(path)  # last: glue/ has a module named like a DAG file
    return __import__(name)


def silver_bucket(stage: str = STAGE) -> str:
    return f"edp-{stage}-silver-{ACCOUNT}"


# ---------- which tables, and what each looks like now ----------
def gold_models(models_dir=None) -> list:
    """The Gold tables: one dbt model file each (dbt/models/<name>.sql), sorted."""
    folder = Path(models_dir or os.environ.get("EDP_DBT_MODELS_DIR")
                  or repo_dir() / "dbt" / "models")
    found = sorted(p.stem for p in folder.glob("*.sql"))
    if not found:  # fail closed: an empty list would mean "nothing changed" for every Gold table
        raise RefreshError(f"no dbt models in {folder}")
    return found


def table_names(silver_tables: list, gold: list, stage: str = STAGE) -> list:
    """database.table for every Silver and Gold table (Gold by its view name)."""
    return ([f"edp_{stage}_silver.{t}" for t in silver_tables]
            + [f"edp_{stage}_gold.{t}" for t in gold])


def schema_entry(glue_table: dict) -> dict:
    """{hash, columns}: the Glue column list (names and types, in table order, partition keys last)
    and the sha256 of it. Comments and descriptions are not part of it, so a Silver load that wipes
    the text does not look like a change."""
    descriptor = glue_table.get("StorageDescriptor") or {}
    columns = [[c["Name"], c.get("Type", "")]
               for c in list(descriptor.get("Columns") or [])
               + list(glue_table.get("PartitionKeys") or [])]
    digest = hashlib.sha256(json.dumps(columns, ensure_ascii=False).encode()).hexdigest()
    return {"hash": digest, "columns": columns}


def current_schemas(glue, tables: list, stage: str = STAGE) -> dict:
    """{table: schema_entry} read from the Glue Catalog; a Gold view is read through its live
    colour table (glue/metadata_embed.text_source, the one the embed job uses)."""
    me = repo_module("glue", "metadata_embed")
    out = {}
    for name in tables:
        try:
            out[name] = schema_entry(me.text_source(glue, name, stage))
        except me.ProfileError as err:
            raise RefreshError(str(err)) from err
    return out


# ---------- the state ----------
def read_state(s3, bucket: str) -> dict | None:
    """The saved state, or None when there is none yet."""
    try:
        body = s3.get_object(Bucket=bucket, Key=STATE_KEY)["Body"].read()
    except s3.exceptions.NoSuchKey:
        return None
    state = json.loads(body)
    if not isinstance(state.get("tables"), dict):
        raise RefreshError(f"s3://{bucket}/{STATE_KEY} has no 'tables' map")
    return state


def write_state(s3, bucket: str, state: dict, now=None) -> None:
    state = {**state, "updated_at": (now or datetime.now(UTC)).strftime("%Y-%m-%dT%H:%M:%SZ")}
    s3.put_object(Bucket=bucket, Key=STATE_KEY, ContentType="application/json",
                  Body=json.dumps(state, indent=1, sort_keys=True).encode("utf-8"))


# ---------- what changed ----------
def plan_changes(current: dict, state: dict | None, force: list) -> dict:
    """{table: {reason, columns}} for the tables to refresh; empty when nothing changed.

    reason new     the table is not in the state: every row of it goes to review
           changed the column list differs: its table row and the columns that are new or whose
                   type changed go to review (columns is that list)
           forced  named in force_tables: every row, whatever the hash says
    columns None means every column. With no state at all (the first run) every table is the
    baseline, not new: the reviewed sheet already covers them, so nothing is sent to the model
    unless it is forced. The caller writes the baseline (see baseline())."""
    unknown = sorted(set(force) - set(current))
    if unknown:
        raise RefreshError(f"force_tables names unknown tables: {', '.join(unknown)}")
    known = (state or {}).get("tables")
    plan = {}
    for name, entry in sorted(current.items()):
        if name in force:
            plan[name] = {"reason": "forced", "columns": None}
        elif known is None:
            continue
        elif name not in known:
            plan[name] = {"reason": "new", "columns": None}
        elif known[name]["hash"] != entry["hash"]:
            before = {n: t for n, t in known[name]["columns"]}
            plan[name] = {"reason": "changed",
                          "columns": [n for n, t in entry["columns"] if before.get(n) != t]}
    return plan


def baseline(current: dict) -> dict:
    return {"tables": {name: entry for name, entry in current.items()}}


def merged_state(state: dict | None, current: dict, plan: dict) -> dict:
    """The state after a successful run: the old one with the refreshed tables replaced."""
    tables = dict((state or {}).get("tables") or {})
    for name in plan:
        tables[name] = current[name]
    return {"tables": tables}


def only_arg(plan: dict) -> str:
    """The --only value of the context and enrich jobs: exactly the planned tables."""
    return ",".join(sorted(plan))


def detect(s3, glue, tables: list, force: list, stage: str = STAGE, log=print) -> dict:
    """The tables to refresh ({} = none: the DAG stops here and nothing else starts). With no state
    file yet it writes the current columns as the baseline (nothing is sent to the model) and
    returns only the forced tables."""
    bucket = silver_bucket(stage)
    current = current_schemas(glue, tables, stage)
    state = read_state(s3, bucket)
    plan = plan_changes(current, state, force)
    if state is None:
        write_state(s3, bucket, baseline(current))
        log(f"no state yet: wrote the baseline of {len(current)} tables")
    for name, why in plan.items():
        log(f"{name}: {why['reason']}" + (f", columns {why['columns']}" if why["columns"] else ""))
    if not plan:
        log("no table is new or changed")
    return plan


def finish(s3, glue, plan: dict, stage: str = STAGE) -> None:
    """Write the refreshed tables' columns into the state. The columns are read again, not taken
    from the start of the run."""
    bucket = silver_bucket(stage)
    state = read_state(s3, bucket)
    if state is None:
        raise RefreshError("the state file is gone; the next run writes a new baseline")
    write_state(s3, bucket, merged_state(state, current_schemas(glue, sorted(plan), stage), plan))


# ---------- the pending review sheet ----------
def read_drafts(s3, bucket: str, tables: list) -> list:
    """The drafts of exactly these tables; RefreshError names any table without one (the enrich job
    writes a rejected/ file instead when the model's answer was wrong twice)."""
    drafts, missing = [], []
    for name in tables:
        try:
            body = s3.get_object(Bucket=bucket, Key=f"{DRAFTS_PREFIX}{name}.json")["Body"].read()
        except s3.exceptions.NoSuchKey:
            missing.append(name)
            continue
        drafts.append(json.loads(body))
    if missing:
        raise RefreshError("no draft for " + ", ".join(missing)
                           + " (see _metadata/rejected/); the state is not updated")
    return drafts


def pending_rows(drafts: list, plan: dict) -> list:
    """The review rows of the planned tables only: all rows of a new or forced table; for a changed
    one its table row and the rows of the columns the plan lists. Flagged rows first."""
    sheet = repo_module("scripts", "build_review_sheet")
    rows = []
    for row in sheet.build_rows(drafts):
        columns = plan[row["table"]]["columns"]
        if columns is None or row["column"] == "" or row["column"] in columns:
            rows.append(row)
    return rows


def pending_csv(rows: list) -> str:
    sheet = repo_module("scripts", "build_review_sheet")
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=sheet.FIELDS, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return out.getvalue()


def pending_key(day: str) -> str:
    return f"{PENDING_PREFIX}{day}.csv"


def build_pending_sheet(s3, bucket: str, plan: dict, day: str) -> tuple:
    """Write the sheet of the planned tables' new or changed rows to
    _metadata/review/pending/<day>.csv. Returns (key, row count). Never touches the drafts, the
    review sheet or the Glue Catalog."""
    drafts = read_drafts(s3, bucket, sorted(plan))
    rows = pending_rows(drafts, plan)
    key = pending_key(day)
    s3.put_object(Bucket=bucket, Key=key, ContentType="text/csv",
                  Body=pending_csv(rows).encode("utf-8"))
    return key, len(rows)


# ---------- the search index ----------
def reload_search_index(stage: str = STAGE, opensearch=None, s3=None, credentials=None,
                        log=print) -> str:
    """After the embed job: load _metadata/embeddings/profiles.jsonl into the search index when the
    search domain exists. No domain (it is billed by the hour and created only on demand) is not an
    error: log "no domain" and return. A domain that is there but fails is. If the index is missing
    (a new domain) it is created first with the right mapping, so the bulk load does not make
    its own."""
    si = repo_module("scripts", "search_index")
    import boto3

    session = boto3.Session(region_name=si.REGION)
    opensearch = opensearch or session.client("opensearch")
    try:
        endpoint = si.domain_endpoint(opensearch, si.domain_name(stage))
    except si.SearchError as err:
        code = getattr(err.__cause__, "response", {}).get("Error", {}).get("Code")
        if code == "ResourceNotFoundException" or "being deleted" in str(err):
            log("no domain")
            return "no domain"
        raise
    credentials = credentials or session.get_credentials()
    if credentials is None:
        raise si.SearchError("no AWS credentials found")
    client = si.Client(endpoint, credentials.get_frozen_credentials())
    config = si.load_config()
    if client.request("HEAD", f"/{si.INDEX}", ok=(200, 404))[0] == 404:
        log("; ".join(si.cmd_create(client, config)))
    said = "; ".join(si.cmd_load(client, s3 or session.client("s3"), config, silver_bucket(stage)))
    log(said)
    return said
