"""Stage check: run one load job for a stage, report its data quality results, check the table.

    python scripts/stage_check.py --stage beta|gamma|prod [--layer bronze|silver] [--source orders]

1. Start edp-<stage>-<layer>-load for --source with --stage (retry the start while the job
   already has a run: ConcurrentRunsExceeded) and poll until it ends.
2. Athena (primary workgroup, managed query results): read this run's rows from
   edp_<stage>_<layer>._dq_results and write them to $GITHUB_STEP_SUMMARY (or stdout), whether
   the run succeeded or not.
3. Fail unless the run SUCCEEDED and no critical rule failed. Warnings are only listed.
4. SELECT count(*) FROM edp_<stage>_<layer>.<table>, fail unless the count is above 0.
   <table> is the source, unless --table says otherwise or (Bronze) the source's config has one
   other table (returns -> returns_refunds).

Exit code 0 only if all pass. Uses the AWS credentials in the environment.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from datetime import UTC
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

STAGES = ("beta", "gamma", "prod")
SOURCES_DIR = Path(__file__).resolve().parent.parent / "config" / "sources"
LAYERS = {"bronze": "--source", "silver": "--table"}  # layer -> the job's argument for the name
DONE = {"SUCCEEDED", "FAILED", "STOPPED", "ERROR", "TIMEOUT", "EXPIRED"}
QUERY_DONE = {"SUCCEEDED", "FAILED", "CANCELLED"}


class CheckFailed(Exception):
    pass


def start_run(glue, job: str, arguments: dict, *, tries: int, wait: float, sleep) -> str:
    """Start the job. A run already in progress (ConcurrentRunsExceeded) is retried."""
    for attempt in range(1, tries + 1):
        try:
            return glue.start_job_run(JobName=job, Arguments=arguments)["JobRunId"]
        except ClientError as err:
            code = err.response["Error"]["Code"]
            if code != "ConcurrentRunsExceededException" or attempt == tries:
                raise CheckFailed(f"could not start {job}: {code}") from err
            print(f"{job} already has a run; retrying in {wait:.0f}s ({attempt}/{tries})")
            sleep(wait)
    raise CheckFailed("unreachable")


def wait_for_run(glue, job: str, run_id: str, *, timeout: float, poll: float, sleep, clock) -> dict:
    deadline = clock() + timeout
    while True:
        run = glue.get_job_run(JobName=job, RunId=run_id)["JobRun"]
        if run["JobRunState"] in DONE:
            return run
        if clock() >= deadline:
            raise CheckFailed(f"{job} run {run_id} still {run['JobRunState']} after {timeout:.0f}s")
        sleep(poll)


def _plain(*names: str) -> None:
    """Names go into SQL, so they must be plain identifiers."""
    for name in names:
        if not re.fullmatch(r"[a-z0-9_]+", name):
            raise CheckFailed(f"not a plain identifier: {name!r}")


def query(athena, sql: str, *, timeout: float, poll: float, sleep, clock) -> list[list]:
    """Run sql and return its rows without the header; NULL is None."""
    query_id = athena.start_query_execution(QueryString=sql, WorkGroup="primary")[
        "QueryExecutionId"
    ]
    deadline = clock() + timeout
    while True:
        status = athena.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]["Status"]
        if status["State"] in QUERY_DONE:
            break
        if clock() >= deadline:
            raise CheckFailed(
                f"Athena query {query_id} still {status['State']} after {timeout:.0f}s"
            )
        sleep(poll)
    if status["State"] != "SUCCEEDED":
        reason = status.get("StateChangeReason", "no reason given")
        raise CheckFailed(f"Athena query {status['State']}: {reason}")
    rows = athena.get_query_results(QueryExecutionId=query_id)["ResultSet"]["Rows"]
    return [[cell.get("VarCharValue") for cell in row["Data"]] for row in rows[1:]]


def count_rows(athena, database: str, table: str, **waiting) -> int:
    _plain(database, table)
    return int(query(athena, f"SELECT count(*) FROM {database}.{table}", **waiting)[0][0])


def dq_rows(athena, stage: str, layer: str, name: str, started, **waiting) -> list[tuple]:
    """[(rule, level, outcome, detail)] written by the run that started at `started`.

    A job has one run at a time, so every result for this name since then is that run's. The
    Silver job writes its time without fractions, hence the start is cut to the second.
    """
    database = f"edp_{stage}_{layer}"
    _plain(database, name)
    column = "source" if layer == "bronze" else '"table"'
    since = started.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    sql = (
        f"SELECT rule, level, outcome, detail FROM {database}._dq_results "
        f"WHERE {column} = '{name}' AND run_ts >= from_iso8601_timestamp('{since}') "
        f"ORDER BY level, rule"
    )
    return [tuple(row) for row in query(athena, sql, **waiting)]


def critical_failures(rows: list[tuple]) -> list[tuple]:
    """The rows that must stop the pipeline. Anything but Passed counts."""
    return [r for r in rows if r[1] == "critical" and r[2] != "Passed"]


def summary_markdown(title: str, rows: list[tuple]) -> str:
    def cell(value) -> str:
        return str(value or "").replace("|", "\\|").replace("\n", " ")

    lines = [f"### {title}", ""]
    if not rows:
        return "\n".join([*lines, "No data quality results were written by this run.", ""]) + "\n"
    failed = [r for r in rows if r[2] != "Passed"]
    critical = len(critical_failures(rows))
    lines += [f"{len(rows)} rules, {critical} critical failed, "
              f"{len(failed) - critical} warnings.", "",
              "| rule | level | outcome | detail |", "|---|---|---|---|"]
    lines += ["| " + " | ".join(cell(v) for v in row) + " |" for row in rows]
    return "\n".join(lines) + "\n\n"


def write_summary(text: str) -> None:
    """Append to the GitHub step summary; outside Actions, print."""
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not path:
        print(text)
        return
    with open(path, "a", encoding="utf-8") as handle:
        handle.write(text)


def bronze_table(source: str, config_dir: Path = SOURCES_DIR) -> str:
    """The Bronze table of a source: the source's own name if it has such a table, else its only
    table (returns -> returns_refunds), else the source name."""
    path = config_dir / f"{source}.json"
    if not path.exists():
        return source
    names = [t["table"] for t in json.loads(path.read_text())["tables"]]
    if source in names or len(names) != 1:
        return source
    return names[0]


def run_check(
    stage: str, source: str, glue, athena, *, layer: str = "bronze", table: str | None = None,
    sleep=time.sleep, clock=time.monotonic,
) -> dict:
    job = f"edp-{stage}-{layer}-load"
    arguments = {LAYERS[layer]: source, "--stage": stage}
    run_id = start_run(glue, job, arguments, tries=10, wait=60, sleep=sleep)
    print(f"started {job} run {run_id}")
    run = wait_for_run(glue, job, run_id, timeout=35 * 60, poll=30, sleep=sleep, clock=clock)
    state = run["JobRunState"]
    ended = None
    if state != "SUCCEEDED":
        ended = f"{job} run {run_id} ended {state}: {run.get('ErrorMessage', 'no message')}"
    waiting = {"timeout": 300, "poll": 3, "sleep": sleep, "clock": clock}
    title = f"Data quality: {stage} {layer} {source} ({state})"
    try:
        results = dq_rows(athena, stage, layer, source, run["StartedOn"], **waiting)
    except Exception as err:  # the job's own failure matters more than the report
        write_summary(f"### {title}\n\nThe results could not be read: {err}\n\n")
        raise CheckFailed(ended or f"could not read the data quality results: {err}") from err
    write_summary(summary_markdown(title, results))
    critical = "; ".join(f"{rule} ({detail})" for rule, _, _, detail in critical_failures(results))
    if ended:
        raise CheckFailed(f"{ended} | critical: {critical}" if critical else ended)
    if critical:
        raise CheckFailed(f"critical data quality failure: {critical}")
    if not results:  # every run writes results, so none means the checks did not run
        raise CheckFailed(f"{job} run {run_id} wrote no data quality results")
    database = f"edp_{stage}_{layer}"
    table = table or source
    rows = count_rows(athena, database, table, **waiting)
    if rows <= 0:
        raise CheckFailed(f"{database}.{table} has {rows} rows")
    return {
        "stage": stage,
        "job": job,
        "run_id": run_id,
        "seconds": run.get("ExecutionTime"),
        "table": f"{database}.{table}",
        "rows": rows,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--stage", required=True, choices=STAGES)
    parser.add_argument("--layer", default="bronze", choices=list(LAYERS))
    parser.add_argument("--source", default="orders", help="the source (Bronze) or table (Silver)")
    parser.add_argument("--table", help="the table to count, when it is not named like the source")
    args = parser.parse_args(argv)
    table = args.table or (bronze_table(args.source) if args.layer == "bronze" else None)
    try:
        result = run_check(
            args.stage,
            args.source,
            boto3.client("glue", region_name="us-east-1"),
            boto3.client("athena", region_name="us-east-1"),
            layer=args.layer,
            table=table,
        )
    except CheckFailed as err:
        print(f"FAIL: {err}")
        return 1
    print(
        f"OK: stage={result['stage']} job={result['job']} run={result['run_id']} "
        f"took={result['seconds']}s {result['table']} rows={result['rows']}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
