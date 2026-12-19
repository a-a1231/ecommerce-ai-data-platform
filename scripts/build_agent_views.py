"""Build the agent tables: masked copies of the 12 Gold tables for the Text-to-SQL agent (Day 13).

    .venv/bin/python scripts/build_agent_views.py --stage beta [--tables a,b] [--dry-run] [--verify]

For each table in semantic/<table>.yaml it builds an Iceberg table edp_<stage>_agent_views.<table>
(files in s3://edp-<stage>-gold-<account>/agent_views/<table>/) from the Gold view
edp_<stage>_gold.<table> with the masking the YAML declares per column:

    masked: dropped  the column is left out
    masked: hashed   to_hex(sha256(to_utf8(<salt> || CAST(col AS varchar)))) AS col  (same name)
    masked: kept     as it is

The first run is CREATE TABLE AS; later runs are DELETE FROM + INSERT INTO (old snapshots stay for
time travel; there is a short moment between the two statements when the table is empty).
The salt is the SSM SecureString /edp/<stage>/agent/hash-salt, created here with a random value if
it is missing. It is never printed, never written to a file, and passed to Athena as an execution
parameter so it is not part of the query text (if Athena refuses parameters in a statement, that
statement falls back to the literal). The same salt on every table keeps joins on hashed ids
working.

Beta only (CLAUDE.md): gamma and prod are refused. --dry-run prints the SQL with the salt shown as
<salt> and touches nothing. --verify (read-only) compares the row counts with Gold, checks the
hashed columns are 64 hex characters and that fact_orders JOIN dim_customer gives the same count as
in Gold.
"""

from __future__ import annotations

import argparse
import os
import re
import secrets
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

import yaml

ROOT = Path(os.environ.get("EDP_REPO_DIR") or Path(__file__).resolve().parents[1])
SEMANTIC_DIR = ROOT / "semantic"
ACCOUNT = "496744632397"
STAGE_ALLOWED = ("beta",)
TABLES_PREFIX = "agent_views"
POLL_SECONDS = 2
QUERY_TIMEOUT = 600  # per statement; a stuck statement is stopped and reported
HEX64 = re.compile(r"^[0-9A-Fa-f]{64}$")


class BuildError(Exception):
    pass


# ---------- names ----------
def agent_database(stage: str) -> str:
    return f"edp_{stage}_agent_views"


def gold_database(stage: str) -> str:
    return f"edp_{stage}_gold"


def gold_bucket(stage: str) -> str:
    return f"edp-{stage}-gold-{ACCOUNT}"


def salt_parameter(stage: str) -> str:
    return f"/edp/{stage}/agent/hash-salt"


def workgroup(stage: str) -> str:
    """The build runs in dbt's workgroup (results in the Gold bucket); the agent has its own."""
    return f"edp-{stage}-dbt"


# ---------- the YAML ----------
def load_semantic(folder: Path | None = None) -> dict:
    """{table: document} for every semantic/*.yaml, sorted by table."""
    folder = folder or SEMANTIC_DIR
    docs = {}
    for path in sorted(folder.glob("*.yaml")):
        doc = yaml.safe_load(path.read_text())
        docs[doc["table"]] = doc
    if not docs:
        raise BuildError(f"no semantic/*.yaml in {folder}")
    return docs


def kept_columns(doc: dict) -> list:
    """The columns the agent table has, in order: everything but the dropped ones."""
    return [c for c in doc["columns"] if c["masked"] != "dropped"]


# ---------- SQL ----------
def column_expr(column: dict, salt_expr: str) -> str:
    name = f'"{column["name"]}"'
    if column["masked"] == "hashed":
        return f"to_hex(sha256(to_utf8({salt_expr} || CAST({name} AS varchar)))) AS {name}"
    if column["masked"] == "kept":
        return name
    raise BuildError(f"{column['name']}: masked {column['masked']!r} has no expression")


def select_sql(doc: dict, stage: str, salt_expr: str = "?") -> str:
    exprs = ",\n  ".join(column_expr(c, salt_expr) for c in kept_columns(doc))
    return f"SELECT\n  {exprs}\nFROM {gold_database(stage)}.{doc['table']}"


def create_sql(doc: dict, stage: str, salt_expr: str = "?") -> str:
    table = doc["table"]
    location = f"s3://{gold_bucket(stage)}/{TABLES_PREFIX}/{table}/"
    return (
        f"CREATE TABLE {agent_database(stage)}.{table}\n"
        f"WITH (table_type = 'ICEBERG', format = 'PARQUET', is_external = false,\n"
        f"      location = '{location}')\n"
        f"AS {select_sql(doc, stage, salt_expr)}"
    )


def refresh_sql(doc: dict, stage: str, salt_expr: str = "?") -> list:
    table = f"{agent_database(stage)}.{doc['table']}"
    return [f"DELETE FROM {table}", f"INSERT INTO {table}\n{select_sql(doc, stage, salt_expr)}"]


# ---------- Athena ----------
class Runner:
    """Runs statements in one Athena workgroup; the salt only ever travels as a parameter."""

    def __init__(self, athena, stage: str, salt: str | None, sleep=time.sleep,
                 clock=time.monotonic):
        self.athena, self.stage, self.salt = athena, stage, salt
        self.sleep, self.clock = sleep, clock
        self.literal_fallback = False

    def _start(self, sql: str, database: str, params: list):
        args = dict(QueryString=sql, WorkGroup=workgroup(self.stage),
                    QueryExecutionContext={"Database": database})
        if params:
            args["ExecutionParameters"] = params
        return self.athena.start_query_execution(**args)["QueryExecutionId"]

    def run(self, sql: str, database: str) -> str:
        """Execute sql (with ? where the salt goes); returns the query id."""
        count = sql.count("?")
        if count and self.salt is None:
            raise BuildError("the statement needs the salt and none was given")
        qid = self._start(sql, database, [self.salt] * count if count else [])
        try:
            return self._wait(qid)
        except BuildError as err:
            # Athena may refuse parameters in a statement type: the literal then goes in the text.
            if count and re.search(r"parameter", str(err), re.I):
                self.literal_fallback = True
                literal = "'" + self.salt.replace("'", "''") + "'"
                return self._wait(self._start(sql.replace("?", literal), database, []))
            raise

    def _wait(self, qid: str) -> str:
        deadline = self.clock() + QUERY_TIMEOUT
        while True:
            status = self.athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"][
                "Status"]
            state = status["State"]
            if state == "SUCCEEDED":
                return qid
            if state in ("FAILED", "CANCELLED"):
                raise BuildError(f"query {qid} {state}: {status.get('StateChangeReason', '')}")
            if self.clock() > deadline:
                self.athena.stop_query_execution(QueryExecutionId=qid)
                raise BuildError(f"query {qid} still {state} after {QUERY_TIMEOUT}s: stopped")
            self.sleep(POLL_SECONDS)

    def rows(self, sql: str, database: str) -> list:
        """A read-only query: the rows after the header, as lists of strings."""
        qid = self.run(sql, database)
        out, token = [], None
        while True:
            kwargs = {"QueryExecutionId": qid, **({"NextToken": token} if token else {})}
            page = self.athena.get_query_results(**kwargs)
            out += [[c.get("VarCharValue") for c in r["Data"]] for r in page["ResultSet"]["Rows"]]
            token = page.get("NextToken")
            if not token:
                return out[1:]


def get_salt(ssm, stage: str) -> str:
    """The hash salt; created (random, SecureString) when the parameter does not exist yet."""
    name = salt_parameter(stage)
    try:
        return ssm.get_parameter(Name=name, WithDecryption=True)["Parameter"]["Value"]
    except ssm.exceptions.ParameterNotFound:
        pass
    ssm.put_parameter(
        Name=name, Value=secrets.token_hex(32), Type="SecureString",
        Description="Salt of the hashed ids in edp_<stage>_agent_views (never print or commit)",
        Tags=[{"Key": "project", "Value": "edp"}, {"Key": "stage", "Value": stage},
              {"Key": "component", "Value": "agent"}],
    )
    return ssm.get_parameter(Name=name, WithDecryption=True)["Parameter"]["Value"]


def table_exists(glue, stage: str, table: str) -> bool:
    try:
        glue.get_table(DatabaseName=agent_database(stage), Name=table)
        return True
    except glue.exceptions.EntityNotFoundException:
        return False


def build_table(runner: Runner, glue, doc: dict, stage: str) -> str:
    database = agent_database(stage)
    if table_exists(glue, stage, doc["table"]):
        for sql in refresh_sql(doc, stage):
            runner.run(sql, database)
        return "refreshed"
    runner.run(create_sql(doc, stage), database)
    return "created"


# ---------- verify (read-only) ----------
def verify(runner: Runner, docs: dict, stage: str) -> list:
    """Problems found (empty = all good). Prints one line per table."""
    problems, db, gold = [], agent_database(stage), gold_database(stage)
    for table, doc in docs.items():
        agent_n = int(runner.rows(f"SELECT count(*) FROM {db}.{table}", db)[0][0])
        gold_n = int(runner.rows(f"SELECT count(*) FROM {gold}.{table}", db)[0][0])
        line = f"{table}: agent {agent_n} gold {gold_n}"
        if agent_n != gold_n:
            problems.append(f"{table}: row count {agent_n} differs from Gold {gold_n}")
        for col in doc["columns"]:
            if col["masked"] != "hashed":
                continue
            bad = int(runner.rows(
                f'SELECT count(*) FROM {db}.{table} WHERE "{col["name"]}" IS NOT NULL '
                f'AND NOT regexp_like("{col["name"]}", \'^[0-9A-Fa-f]{{64}}$\')', db)[0][0])
            if bad:
                problems.append(f"{table}.{col['name']}: {bad} values are not 64 hex characters")
        print(f"[{datetime.now(UTC):%H:%M:%S}] verify {line}")
    join = ("SELECT count(*) FROM {d}.fact_orders o "
            "JOIN {d}.dim_customer c ON c.customer_key = o.customer_key")
    got = int(runner.rows(join.format(d=db), db)[0][0])
    want = int(runner.rows(join.format(d=gold), db)[0][0])
    print(f"[{datetime.now(UTC):%H:%M:%S}] verify fact_orders JOIN dim_customer: "
          f"agent {got} gold {want}")
    if got != want:
        problems.append(f"fact_orders JOIN dim_customer: agent {got} differs from Gold {want}")
    return problems


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--stage", default="beta")
    parser.add_argument("--tables", help="comma separated; default all of semantic/")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--verify", action="store_true", help="read-only checks, build nothing")
    args = parser.parse_args(argv)
    if args.stage not in STAGE_ALLOWED:
        print(f"refused: agent views are beta only (got {args.stage})", file=sys.stderr)
        return 2
    docs = load_semantic()
    if args.tables:
        wanted = args.tables.split(",")
        missing = [t for t in wanted if t not in docs]
        if missing:
            raise SystemExit(f"no semantic YAML for: {', '.join(missing)}")
        docs = {t: docs[t] for t in wanted}
    if args.dry_run:
        for doc in docs.values():
            print(f"-- {doc['table']}\n{create_sql(doc, args.stage, '<salt>')}\n")
        return 0

    import boto3

    athena, glue, ssm = (boto3.client(n) for n in ("athena", "glue", "ssm"))
    now = lambda: f"{datetime.now(UTC):%H:%M:%S}"  # noqa: E731
    runner = Runner(athena, args.stage, None if args.verify else get_salt(ssm, args.stage))
    if args.verify:
        problems = verify(runner, docs, args.stage)
        for problem in problems:
            print(f"[{now()}] PROBLEM {problem}", file=sys.stderr)
        return 1 if problems else 0
    failed = []
    for table, doc in docs.items():
        try:
            print(f"[{now()}] {table}: {build_table(runner, glue, doc, args.stage)}")
        except BuildError as err:
            failed.append(table)
            print(f"[{now()}] {table}: FAILED {err}", file=sys.stderr)
    if runner.literal_fallback:
        print(f"[{now()}] note: Athena refused parameters in a statement; the literal was used "
              "(it is then in that query's text in the build workgroup history)")
    if failed:
        print(f"[{now()}] failed: {', '.join(failed)}", file=sys.stderr)
        return 1
    print(f"[{now()}] built {len(docs)} agent tables")
    return 0


if __name__ == "__main__":
    sys.exit(main())
