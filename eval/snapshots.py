"""The run manifest of an evaluation (Day 13, Task 8): which table versions both SQLs read.

The agent tables are rebuilt by DELETE + INSERT, so a rebuild during a run would change what the
gold SQL and the model's SQL see. Each run records the latest Iceberg snapshot of every agent table
and pins every table reference to it (FOR VERSION AS OF). Runs under the agent role.
"""

from __future__ import annotations

from datetime import UTC, datetime

import sqlglot
from sqlglot import exp

from agent import athena, guard, prompt

LATEST_SQL = ('SELECT snapshot_id, operation FROM "{database}"."{table}$snapshots" '
              "ORDER BY committed_at DESC LIMIT 1")


def latest_snapshots(client, stage: str = "beta", run=athena.run) -> dict:
    """{table: snapshot id} for the agent tables; raises when one cannot be read or is mid-build."""
    out = {}
    for table in sorted(guard.AGENT_TABLES):
        sql = LATEST_SQL.format(database=guard.agent_database(stage), table=table)
        result = run(sql, stage=stage, athena=client)
        if result.status != "ok" or not result.rows:
            raise RuntimeError(f"no snapshot for {table}: {result.error or 'no rows'}")
        snapshot_id, operation = result.rows[0]
        if operation == "delete":  # mid-build: DELETE done, INSERT not yet
            raise RuntimeError(f"{table} is being rebuilt (latest snapshot is a delete)")
        out[table] = int(snapshot_id)
    return out


def manifest(snapshots: dict, git_sha: str, now: datetime | None = None) -> dict:
    now = now or datetime.now(UTC)
    return {"run_id": f"{now:%Y%m%dT%H%M%SZ}-{git_sha[:7]}",
            "utc": now.isoformat(timespec="seconds"), "git_sha": git_sha,
            "prompt_version": prompt.PROMPT_VERSION, "snapshot_ids": snapshots}


def pin(sql: str, snapshots: dict, stage: str = "beta") -> str:
    """Guarded SQL with every agent table reference pinned to its snapshot.

    Only for SQL that passed agent.guard.check(): there every real table carries the agent
    database, and a name without one is a CTE of the query."""
    tree = sqlglot.parse_one(sql, read=guard.DIALECT)
    for table in list(tree.find_all(exp.Table)):
        db = table.args.get("db")
        if db is None or db.name.lower() != guard.agent_database(stage):
            continue
        table.set("version", exp.Version(this="VERSION", kind="AS OF",
                                         expression=exp.Literal.number(
                                             snapshots[table.name.lower()])))
    return tree.sql(dialect=guard.DIALECT)
