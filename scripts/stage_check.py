"""Stage check: run the Bronze job for one stage, then make sure Bronze has rows.

    python scripts/stage_check.py --stage beta|gamma|prod [--source orders]

1. Start edp-<stage>-bronze-load for --source with --stage (retry the start while the job
   already has a run: ConcurrentRunsExceeded), poll until it ends, fail unless SUCCEEDED.
2. Athena (primary workgroup, managed query results):
   SELECT count(*) FROM edp_<stage>_bronze.<source>, fail unless the count is above 0.

Exit code 0 only if both pass. Uses the AWS credentials in the environment.
"""

from __future__ import annotations

import argparse
import re
import sys
import time

import boto3
from botocore.exceptions import ClientError

STAGES = ("beta", "gamma", "prod")
DONE = {"SUCCEEDED", "FAILED", "STOPPED", "ERROR", "TIMEOUT", "EXPIRED"}
QUERY_DONE = {"SUCCEEDED", "FAILED", "CANCELLED"}


class CheckFailed(Exception):
    pass


def start_run(glue, job: str, source: str, stage: str, *, tries: int, wait: float, sleep) -> str:
    """Start the job. A run already in progress (ConcurrentRunsExceeded) is retried."""
    for attempt in range(1, tries + 1):
        try:
            return glue.start_job_run(
                JobName=job, Arguments={"--source": source, "--stage": stage}
            )["JobRunId"]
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


def count_rows(
    athena, database: str, table: str, *, timeout: float, poll: float, sleep, clock
) -> int:
    # Names go into SQL, so they must be plain identifiers.
    for name in (database, table):
        if not re.fullmatch(r"[a-z0-9_]+", name):
            raise CheckFailed(f"not a plain identifier: {name!r}")
    query_id = athena.start_query_execution(
        QueryString=f"SELECT count(*) FROM {database}.{table}", WorkGroup="primary"
    )["QueryExecutionId"]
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
    return int(rows[1]["Data"][0]["VarCharValue"])  # row 0 is the header


def run_check(
    stage: str, source: str, glue, athena, *, sleep=time.sleep, clock=time.monotonic
) -> dict:
    job = f"edp-{stage}-bronze-load"
    run_id = start_run(glue, job, source, stage, tries=10, wait=60, sleep=sleep)
    print(f"started {job} run {run_id}")
    run = wait_for_run(glue, job, run_id, timeout=35 * 60, poll=30, sleep=sleep, clock=clock)
    state = run["JobRunState"]
    if state != "SUCCEEDED":
        raise CheckFailed(
            f"{job} run {run_id} ended {state}: {run.get('ErrorMessage', 'no message')}"
        )
    database = f"edp_{stage}_bronze"
    rows = count_rows(athena, database, source, timeout=300, poll=3, sleep=sleep, clock=clock)
    if rows <= 0:
        raise CheckFailed(f"{database}.{source} has {rows} rows")
    return {
        "stage": stage,
        "job": job,
        "run_id": run_id,
        "seconds": run.get("ExecutionTime"),
        "table": f"{database}.{source}",
        "rows": rows,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--stage", required=True, choices=STAGES)
    parser.add_argument("--source", default="orders")
    args = parser.parse_args(argv)
    try:
        result = run_check(
            args.stage,
            args.source,
            boto3.client("glue", region_name="us-east-1"),
            boto3.client("athena", region_name="us-east-1"),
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
