"""Run one guarded query in the agent's Athena workgroup (Day 13, Task 5).

    result = run(final_sql, session)          # session: a boto3 Session of the agent role

Only SQL that passed agent.guard.check() may be given here. The query runs in edp-<stage>-agent
(enforced settings: 100 MB scanned per query, own results prefix) with edp_<stage>_agent_views as
the default database. Athena has no per-workgroup timeout, so this polls and, past `timeout`
seconds (30), calls StopQueryExecution and returns status "timeout".
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field

ACCOUNT = "496744632397"
TIMEOUT_SECONDS = 30
POLL_SECONDS = 0.5
MAX_ROWS = 1001  # the guard's limit is 1000; one more would show the limit was not applied
_DONE = {"SUCCEEDED", "FAILED", "CANCELLED"}


@dataclass
class Result:
    status: str  # ok | error | timeout
    columns: list = field(default_factory=list)
    rows: list = field(default_factory=list)  # lists of str (None for NULL)
    bytes_scanned: int = 0
    latency_ms: int = 0
    error: str = ""
    query_id: str = ""


def workgroup(stage: str) -> str:
    return f"edp-{stage}-agent"


def database(stage: str) -> str:
    return f"edp_{stage}_agent_views"


def role_arn(stage: str) -> str:
    return f"arn:aws:iam::{ACCOUNT}:role/edp-{stage}-text2sql-agent"


def agent_session(stage: str = "beta", seconds: int = 3600):
    """A boto3 Session under the agent role (assumed from the caller's own login)."""
    import boto3

    creds = boto3.client("sts").assume_role(
        RoleArn=role_arn(stage), RoleSessionName="edp-agent", DurationSeconds=seconds
    )["Credentials"]
    return boto3.Session(aws_access_key_id=creds["AccessKeyId"],
                         aws_secret_access_key=creds["SecretAccessKey"],
                         aws_session_token=creds["SessionToken"])


def _fetch(athena, qid: str) -> tuple:
    columns, rows, token, first = [], [], None, True
    while True:
        kwargs = {"QueryExecutionId": qid, "MaxResults": 1000}
        if token:
            kwargs["NextToken"] = token
        page = athena.get_query_results(**kwargs)
        if first:
            columns = [c["Name"] for c in page["ResultSet"]["ResultSetMetadata"]["ColumnInfo"]]
        batch = [[c.get("VarCharValue") for c in r["Data"]] for r in page["ResultSet"]["Rows"]]
        rows += batch[1:] if first else batch  # the first row of the first page is the header
        first = False
        token = page.get("NextToken")
        if not token or len(rows) >= MAX_ROWS:
            return columns, rows[:MAX_ROWS]


def run(sql: str, session=None, *, stage: str = "beta", athena=None,
        timeout: float = TIMEOUT_SECONDS, sleep=time.sleep, clock=time.monotonic) -> Result:
    athena = athena or session.client("athena")
    started = clock()

    def elapsed() -> int:
        return int((clock() - started) * 1000)

    def scanned(qid: str) -> int:
        try:
            stats = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
            return int(stats.get("Statistics", {}).get("DataScannedInBytes", 0))
        except Exception:  # noqa: BLE001 - best effort, the status is what matters
            return 0

    try:
        qid = athena.start_query_execution(
            QueryString=sql, WorkGroup=workgroup(stage),
            QueryExecutionContext={"Database": database(stage)})["QueryExecutionId"]
    except Exception as err:  # noqa: BLE001 - e.g. AccessDenied: reported, never raised
        return Result("error", latency_ms=elapsed(), error=str(err)[:500])
    while True:
        execution = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
        state = execution["Status"]["State"]
        if state in _DONE:
            break
        if clock() - started > timeout:
            athena.stop_query_execution(QueryExecutionId=qid)
            return Result("timeout", bytes_scanned=scanned(qid), latency_ms=elapsed(),
                          error=f"stopped after {timeout:g}s", query_id=qid)
        sleep(POLL_SECONDS)
    nbytes = int(execution.get("Statistics", {}).get("DataScannedInBytes", 0))
    if state != "SUCCEEDED":
        reason = execution["Status"].get("StateChangeReason", state)
        return Result("error", bytes_scanned=nbytes, latency_ms=elapsed(), error=reason[:500],
                      query_id=qid)
    columns, rows = _fetch(athena, qid)
    return Result("ok", columns, rows, nbytes, elapsed(), query_id=qid)
