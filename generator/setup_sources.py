"""Prepare the beta sources: wait, create databases and tables, set binlog retention, report.

    python -m generator.setup_sources

Never starts a stopped database (that costs money): it stops and says so.
"""

from __future__ import annotations

import secrets
import sys
import time
from collections.abc import Callable
from typing import Any

from generator import sources
from generator.ddl import create_table_sql, quote
from generator.sources import (
    DMS_PASSWORD_PARAM,
    DMS_USER,
    TARGETS,
    databases_for,
    tables_for,
)

BINLOG_RETENTION_HOURS = 24
WAIT_TIMEOUT_S = 1800
POLL_S = 15
STOPPED = {"stopped", "stopping", "inaccessible-encryption-credentials"}


class SetupError(RuntimeError):
    pass


def wait_available(
    label: str,
    status: Callable[[], str],
    timeout: float = WAIT_TIMEOUT_S,
    poll: float = POLL_S,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> None:
    deadline = clock() + timeout
    last = ""
    while True:
        last = status()
        if last == "available":
            print(f"{label}: available")
            return
        if last in STOPPED:
            raise SetupError(f"{label} is {last}; start it yourself, then run this again")
        if clock() >= deadline:
            raise SetupError(f"{label} still {last!r} after {timeout:.0f}s")
        print(f"{label}: {last}, waiting...")
        sleep(poll)


def create_postgres(connect: Callable[..., Any]) -> None:
    admin = connect("postgres", autocommit=True)
    try:
        cur = admin.cursor()
        for db in databases_for("postgres"):
            cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (db,))
            if cur.fetchone() is None:
                cur.execute(f"CREATE DATABASE {quote('postgres', db)}")
                print(f"RDS PostgreSQL: created database {db}")
        cur.close()
    finally:
        admin.close()
    for db in databases_for("postgres"):
        conn = connect(db)
        try:
            cur = conn.cursor()
            for table in tables_for("postgres"):
                if TARGETS[table].database == db:
                    cur.execute(create_table_sql(table, "postgres", TARGETS[table].name))
                    print(f"RDS PostgreSQL: table {db}.{TARGETS[table].name} ready")
            conn.commit()
            cur.close()
        finally:
            conn.close()


def _literal(value: str) -> str:
    """SQL string literal. CREATE/ALTER ROLE can't take bind parameters."""
    return "'" + value.replace("'", "''") + "'"


def dms_password(ssm: Any) -> str:
    """The dms_user password from SSM; created as a SecureString if missing. Never printed."""
    try:
        return ssm.get_parameter(Name=DMS_PASSWORD_PARAM, WithDecryption=True)["Parameter"]["Value"]
    except ssm.exceptions.ParameterNotFound:
        pass
    password = secrets.token_urlsafe(24)
    ssm.put_parameter(
        Name=DMS_PASSWORD_PARAM,
        Value=password,
        Type="SecureString",
        Tags=[
            {"Key": "project", "Value": "edp"},
            {"Key": "stage", "Value": sources.STAGE},
            {"Key": "component", "Value": "postgres"},
        ],
    )
    print(f"SSM: created SecureString {DMS_PASSWORD_PARAM}")
    return password


def ensure_dms_user(connect: Callable[..., Any], ssm: Any) -> None:
    """Create or update the dms_user login for DMS CDC (idempotent)."""
    password = dms_password(ssm)
    role = quote("postgres", DMS_USER)
    dbs = databases_for("postgres")
    try:
        admin = connect("postgres", autocommit=True)
        try:
            cur = admin.cursor()
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (DMS_USER,))
            verb = "CREATE" if cur.fetchone() is None else "ALTER"
            cur.execute(f"{verb} ROLE {role} LOGIN PASSWORD {_literal(password)}")
            cur.execute(f"GRANT rds_replication TO {role}")
            for db in dbs:
                cur.execute(f"GRANT CONNECT ON DATABASE {quote('postgres', db)} TO {role}")
            cur.close()
        finally:
            admin.close()
        for db in dbs:
            conn = connect(db, autocommit=True)
            try:
                cur = conn.cursor()
                cur.execute(f"GRANT USAGE ON SCHEMA public TO {role}")
                cur.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA public TO {role}")
                cur.execute(
                    f"ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO {role}"
                )
                cur.close()
            finally:
                conn.close()
    except Exception as exc:  # noqa: BLE001 - re-raised without the chain or the password
        msg = str(exc).replace(password, "***")
        raise SetupError(f"could not set up {DMS_USER}: {type(exc).__name__}: {msg}") from None
    print(f"RDS PostgreSQL: {DMS_USER} ready")


def create_mysql(connect: Callable[..., Any]) -> None:
    # autocommit: rds_set_configuration refuses to run inside a transaction
    admin = connect(None, autocommit=True)
    try:
        cur = admin.cursor()
        for db in databases_for("mysql"):
            cur.execute(f"CREATE DATABASE IF NOT EXISTS {quote('mysql', db)}")
        cur.execute(
            f"CALL mysql.rds_set_configuration('binlog retention hours', {BINLOG_RETENTION_HOURS})"
        )
        cur.close()
        print(f"MySQL: binlog retention hours set to {BINLOG_RETENTION_HOURS}")
    finally:
        admin.close()
    for db in databases_for("mysql"):
        conn = connect(db)
        try:
            cur = conn.cursor()
            for table in tables_for("mysql"):
                if TARGETS[table].database == db:
                    cur.execute(create_table_sql(table, "mysql", TARGETS[table].name))
                    print(f"MySQL: table {db}.{TARGETS[table].name} ready")
            conn.commit()
            cur.close()
        finally:
            conn.close()


def report(pg_connect: Callable[..., Any], my_connect: Callable[..., Any], ddb: Any) -> list[str]:
    """Print the settings DMS and Streams depend on; return a list of warnings."""
    warnings: list[str] = []
    conn = pg_connect("postgres")
    try:
        cur = conn.cursor()
        cur.execute("SHOW rds.logical_replication")
        logical = str(cur.fetchone()[0])
        cur.close()
    finally:
        conn.close()
    print(f"RDS PostgreSQL  rds.logical_replication = {logical}")
    if logical != "on":
        warnings.append("RDS PostgreSQL rds.logical_replication is not on (needed for DMS CDC)")

    conn = my_connect(None)
    try:
        cur = conn.cursor()
        cur.execute("SHOW VARIABLES WHERE Variable_name IN ('binlog_format', 'binlog_row_image')")
        values = {str(k).lower(): str(v) for k, v in cur.fetchall()}
        cur.close()
    finally:
        conn.close()
    for name, want in (("binlog_format", "ROW"), ("binlog_row_image", "FULL")):
        got = values.get(name, "?")
        print(f"MySQL   {name} = {got}")
        if got.upper() != want:
            warnings.append(f"MySQL {name} is {got}, expected {want}")

    for table in tables_for("dynamodb"):
        name = TARGETS[table].name
        desc = ddb.describe_table(TableName=name)["Table"]
        spec = desc.get("StreamSpecification") or {}
        stream = spec.get("StreamViewType") if spec.get("StreamEnabled") else "disabled"
        backups = ddb.describe_continuous_backups(TableName=name)["ContinuousBackupsDescription"]
        pitr = backups["PointInTimeRecoveryDescription"]["PointInTimeRecoveryStatus"]
        print(f"DynamoDB {name}: stream = {stream}, PITR = {pitr}")
        if stream == "disabled":
            warnings.append(f"{name} has no stream")
        if pitr != "ENABLED":
            warnings.append(f"{name} PITR is {pitr}")
    return warnings


def main() -> int:
    try:
        rds = sources.client("rds")
        wait_available("RDS PostgreSQL edp-beta-postgres", lambda: sources.postgres_status(rds))
        wait_available("MySQL edp-beta-mysql", lambda: sources.mysql_status(rds))
        create_postgres(sources.connect_postgres)
        ensure_dms_user(sources.connect_postgres, sources.client("ssm"))
        create_mysql(sources.connect_mysql)
        warnings = report(
            sources.connect_postgres, sources.connect_mysql, sources.client("dynamodb")
        )
    except (SetupError, sources.SourceConnectionError) as exc:
        print(f"setup stopped: {exc}", file=sys.stderr)
        return 1
    for w in warnings:
        print(f"WARNING: {w}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
