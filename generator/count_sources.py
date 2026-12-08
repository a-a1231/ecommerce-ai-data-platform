"""Print row/item counts for the 8 sources (funnel_events/Kafka is not one of them)."""

from __future__ import annotations

import sys
from collections.abc import Callable
from typing import Any

from generator import sources
from generator.ddl import quote
from generator.sources import TARGETS


def sql_count(conn: Any, engine: str, name: str) -> int:
    cur = conn.cursor()
    try:
        cur.execute(f"SELECT COUNT(*) FROM {quote(engine, name)}")
        return int(cur.fetchone()[0])
    finally:
        cur.close()


def dynamo_count(ddb: Any, name: str) -> int:
    """Exact count with a paginated COUNT scan (describe_table's ItemCount is ~6h stale)."""
    total, start = 0, None
    while True:
        kw: dict[str, Any] = {"TableName": name, "Select": "COUNT"}
        if start:
            kw["ExclusiveStartKey"] = start
        resp = ddb.scan(**kw)
        total += int(resp["Count"])
        start = resp.get("LastEvaluatedKey")
        if not start:
            return total


def count_all(
    pg_connect: Callable[[str], Any], my_connect: Callable[[str], Any], ddb: Any
) -> list[tuple[str, str, int]]:
    out: list[tuple[str, str, int]] = []
    conns: dict[tuple[str, str], Any] = {}
    try:
        for tg in TARGETS.values():
            if tg.engine == "dynamodb":
                out.append(("DynamoDB", tg.name, dynamo_count(ddb, tg.name)))
                continue
            key = (tg.engine, tg.database)
            if key not in conns:
                conns[key] = (pg_connect if tg.engine == "postgres" else my_connect)(tg.database)
            label = "RDS PostgreSQL" if tg.engine == "postgres" else "MySQL"
            out.append(
                (label, f"{tg.database}.{tg.name}", sql_count(conns[key], tg.engine, tg.name))
            )
    finally:
        for c in conns.values():
            c.close()
    return out


def main() -> int:
    try:
        rows = count_all(
            sources.connect_postgres, sources.connect_mysql, sources.client("dynamodb")
        )
    except sources.SourceConnectionError as exc:
        print(f"count stopped: {exc}", file=sys.stderr)
        return 1
    print(f"  {'source':<10}{'table':<34}{'rows':>10}")
    for source, name, n in rows:
        print(f"  {source:<10}{name:<34}{n:>10}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
