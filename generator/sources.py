"""Where each table lives, and how to reach it. Beta only.

Endpoints are looked up with boto3 at run time. Secrets (the Postgres and MySQL
passwords, read from SSM) stay in local variables: never printed, logged or stored, and
scrubbed out of any error text.
"""

from __future__ import annotations

import os
import ssl
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import boto3
from botocore.config import Config

STAGE = "beta"
PREFIX = f"edp-{STAGE}-"
REGION = "us-east-1"

POSTGRES_INSTANCE = f"{PREFIX}postgres"
MYSQL_INSTANCE = f"{PREFIX}mysql"
POSTGRES_USER = "postgres"
MYSQL_USER = "admin"
DMS_USER = "dms_user"
POSTGRES_PASSWORD_PARAM = f"/edp/{STAGE}/postgres/admin-password"
DMS_PASSWORD_PARAM = f"/edp/{STAGE}/postgres/dms-password"
MYSQL_PASSWORD_PARAM = f"/edp/{STAGE}/mysql/admin-password"
RDS_CA_BUNDLE_ENV = "EDP_RDS_CA_BUNDLE"  # optional: path to the RDS CA bundle (verifies TLS)
CONNECT_ATTEMPTS = 3  # a database that just became available may refuse the first try


@dataclass(frozen=True)
class Target:
    engine: str  # "postgres", "mysql" or "dynamodb"
    name: str  # SQL table name, or DynamoDB table name
    database: str | None = None  # SQL database; None for DynamoDB


TARGETS: dict[str, Target] = {
    "orders": Target("postgres", "orders", "orders"),
    "order_items": Target("postgres", "order_items", "orders"),
    "payments": Target("postgres", "payments", "payments"),
    "products": Target("postgres", "products", "catalog"),
    "customers": Target("mysql", "customers", "accounts"),
    "returns_refunds": Target("mysql", "returns_refunds", "returns"),
    "carts": Target("dynamodb", f"{PREFIX}carts"),
    "order_status": Target("dynamodb", f"{PREFIX}order-status"),
    "sessions": Target("dynamodb", f"{PREFIX}sessions"),
}


def tables_for(engine: str) -> list[str]:
    return [t for t, tg in TARGETS.items() if tg.engine == engine]


def databases_for(engine: str) -> list[str]:
    return sorted({tg.database for tg in TARGETS.values() if tg.engine == engine and tg.database})


def require_beta(name: str) -> str:
    """Refuse any resource that is not named edp-beta-*. Hard stop, not a warning."""
    if not name.startswith(PREFIX):
        raise ValueError(f"refusing {name!r}: only {PREFIX}* resources are allowed")
    return name


class SourceConnectionError(RuntimeError):
    """A connection failed. The message never contains a password or token."""


def client(service: str) -> Any:
    """boto3 client; the one place the tests replace."""
    config = Config(retries={"max_attempts": 10, "mode": "adaptive"}, max_pool_connections=32)
    return boto3.client(service, region_name=REGION, config=config)


def _scrub(text: str, *secrets: str) -> str:
    for s in secrets:
        if s:
            text = text.replace(s, "***")
    return text


def postgres_status(rds: Any = None) -> str:
    rds = rds or client("rds")
    return rds.describe_db_instances(DBInstanceIdentifier=require_beta(POSTGRES_INSTANCE))[
        "DBInstances"
    ][0]["DBInstanceStatus"]


def mysql_status(rds: Any = None) -> str:
    rds = rds or client("rds")
    return rds.describe_db_instances(DBInstanceIdentifier=require_beta(MYSQL_INSTANCE))[
        "DBInstances"
    ][0]["DBInstanceStatus"]


def postgres_endpoint(rds: Any = None) -> tuple[str, int]:
    rds = rds or client("rds")
    i = rds.describe_db_instances(DBInstanceIdentifier=require_beta(POSTGRES_INSTANCE))[
        "DBInstances"
    ][0]
    return i["Endpoint"]["Address"], int(i["Endpoint"]["Port"])


def mysql_endpoint(rds: Any = None) -> tuple[str, int]:
    rds = rds or client("rds")
    i = rds.describe_db_instances(DBInstanceIdentifier=require_beta(MYSQL_INSTANCE))["DBInstances"][
        0
    ]
    return i["Endpoint"]["Address"], int(i["Endpoint"]["Port"])


def _retry(label: str, attempt: Callable[[], Any], secret_for_scrub: Callable[[], str]) -> Any:
    last: Exception | None = None
    for n in range(CONNECT_ATTEMPTS):
        try:
            return attempt()
        except Exception as exc:  # noqa: BLE001 - re-raised below without the chain
            last = exc
            if n + 1 < CONNECT_ATTEMPTS:
                time.sleep(5 * (n + 1))
    msg = _scrub(str(last), secret_for_scrub())
    raise SourceConnectionError(
        f"could not connect to {label}: {type(last).__name__}: {msg}"
    ) from None


def _ssm_secret(name: str) -> str:
    return client("ssm").get_parameter(Name=name, WithDecryption=True)["Parameter"]["Value"]


def postgres_password() -> str:
    return _ssm_secret(POSTGRES_PASSWORD_PARAM)


def mysql_password() -> str:
    return _ssm_secret(MYSQL_PASSWORD_PARAM)


def connect_postgres(database: str = "postgres", autocommit: bool = False) -> Any:
    """RDS PostgreSQL as postgres, with the password read from SSM at run time (sslmode=require)."""
    import psycopg

    rds = client("rds")
    host, port = postgres_endpoint(rds)
    password = postgres_password()

    def attempt() -> Any:
        return psycopg.connect(
            host=host,
            port=port,
            dbname=database,
            user=POSTGRES_USER,
            password=password,
            sslmode="require",
            connect_timeout=30,
            autocommit=autocommit,
        )

    return _retry(f"RDS PostgreSQL database {database!r}", attempt, lambda: password)


def _mysql_ssl_context() -> ssl.SSLContext:
    bundle = os.environ.get(RDS_CA_BUNDLE_ENV)
    if bundle:
        return ssl.create_default_context(cafile=bundle)
    ctx = ssl.create_default_context()  # TLS on; certificate not verified without a CA bundle
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return ctx


def connect_mysql(database: str | None = None, autocommit: bool = False) -> Any:
    """RDS MySQL as admin, with the password read from SSM at run time."""
    import pymysql

    rds = client("rds")
    host, port = mysql_endpoint(rds)
    password = mysql_password()

    def attempt() -> Any:
        return pymysql.connect(
            host=host,
            port=port,
            user=MYSQL_USER,
            password=password,
            database=database,
            ssl=_mysql_ssl_context(),
            connect_timeout=30,
            autocommit=autocommit,
        )

    return _retry(f"MySQL database {database!r}", attempt, lambda: password)
