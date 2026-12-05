"""Offline tests for the source wiring: DDL, SQL and DynamoDB writers, setup, counts, CLI.

Nothing here touches AWS or a database: connections are fakes, boto3 clients are mocks
(the autouse `no_network` fixture in conftest.py enforces it).
"""

from __future__ import annotations

import datetime
import ssl
import threading
import traceback
from collections import defaultdict
from unittest.mock import MagicMock

import pytest

from generator import cli, count_sources, ddl, setup_sources, sources
from generator.runner import run_day
from generator.schemas import KEYS, SCHEMAS, TABLE_SOURCE
from generator.sources import TARGETS
from generator.writers import DynamoDBWriter, MySQLWriter, PostgresWriter
from generator.writers.dynamodb import key_of, to_item, worker_for
from generator.writers.sql import OP_RANK, delete_sql, ordered_rows, upsert_sql
from tests.conftest import collect, tiny

SQL_TABLES = [t for t, tg in TARGETS.items() if tg.engine != "dynamodb"]
SECRET = "s3cret-pw-123"
PG_SECRET = "pg-s3cret-456"
DMS_SECRET = "dms-s3cret-789"


# ---------- fakes ----------
class FakeCursor:
    def __init__(self, log, results=None):
        self.log = log
        self.results = list(results or [])

    def execute(self, sql, params=None):
        self.log.append(("execute", sql, params))

    def executemany(self, sql, rows):
        self.log.append(("executemany", sql, list(rows)))

    def fetchone(self):
        return self.results.pop(0) if self.results else None

    def fetchall(self):
        return self.results.pop(0) if self.results else []

    def close(self):
        pass


class FakeConn:
    """DB-API connection that records statements. `results` feeds fetchone/fetchall."""

    def __init__(self, results=None):
        self.log, self.commits, self.rollbacks, self.closed = [], 0, 0, False
        self.results = results

    def cursor(self):
        return FakeCursor(self.log, self.results)

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        self.closed = True

    def statements(self, prefix):
        return [e for e in self.log if e[0] == "executemany" and e[1].startswith(prefix)]


def three_days():
    return collect(tiny(days=3))


def day_with(run, table, op):
    """First change set of `table` that has rows of the given op."""
    return next(cs for cs in run[table] if cs.by_op(op).num_rows)


# ---------- targets ----------
def test_targets_cover_every_table_except_kafka():
    assert set(TARGETS) == set(TABLE_SOURCE) - {"funnel_events"}
    databases = {(t.engine, t.database) for t in TARGETS.values() if t.database}
    assert databases == {
        ("postgres", "orders"),
        ("postgres", "payments"),
        ("postgres", "catalog"),
        ("mysql", "accounts"),
        ("mysql", "returns"),
    }
    assert TARGETS["order_items"].database == "orders"
    assert TARGETS["products"].database == "catalog"
    dynamo = {t.name for t in TARGETS.values() if t.engine == "dynamodb"}
    assert dynamo == {"edp-beta-carts", "edp-beta-order-status", "edp-beta-sessions"}


def test_everything_is_named_for_beta():
    assert sources.POSTGRES_INSTANCE == "edp-beta-postgres"
    assert sources.MYSQL_INSTANCE == "edp-beta-mysql"
    assert sources.MYSQL_PASSWORD_PARAM == "/edp/beta/mysql/admin-password"
    assert sources.POSTGRES_PASSWORD_PARAM == "/edp/beta/postgres/admin-password"
    assert sources.DMS_PASSWORD_PARAM == "/edp/beta/postgres/dms-password"
    for tg in TARGETS.values():
        if tg.engine == "dynamodb":
            sources.require_beta(tg.name)


def test_require_beta_refuses_other_stages():
    assert sources.require_beta("edp-beta-carts") == "edp-beta-carts"
    for bad in ("edp-gamma-carts", "edp-prod-postgres", "carts", "beta-carts"):
        with pytest.raises(ValueError, match="refusing"):
            sources.require_beta(bad)


# ---------- DDL ----------
@pytest.mark.parametrize("engine", ["postgres", "mysql"])
@pytest.mark.parametrize("table", SQL_TABLES)
def test_every_table_has_a_primary_key_and_all_columns(table, engine):
    sql = ddl.create_table_sql(table, engine)
    q = lambda c: ddl.quote(engine, c)  # noqa: E731
    assert sql.startswith("CREATE TABLE IF NOT EXISTS")
    assert f"PRIMARY KEY ({', '.join(q(k) for k in KEYS[table])})" in sql
    for name in SCHEMAS[table].names:
        assert q(name) in sql


def test_ddl_types_match_schemas_py():
    pg = ddl.create_table_sql("orders", "postgres")
    my = ddl.create_table_sql("orders", "mysql")
    assert '"order_id" BIGINT NOT NULL' in pg and "`order_id` BIGINT NOT NULL" in my
    assert '"order_ts" TIMESTAMP NULL' in pg and "`order_ts` DATETIME(6) NULL" in my
    assert '"total_amount" DOUBLE PRECISION' in pg and "`total_amount` DOUBLE NULL" in my
    assert '"is_test" BOOLEAN' in pg and "`is_test` BOOLEAN" in my
    assert '"customer_id" TEXT' in pg and "`customer_id` VARCHAR(255)" in my
    customers = ddl.create_table_sql("customers", "mysql")
    assert "`customer_id` VARCHAR(64) NOT NULL" in customers  # key columns get a short length
    assert "`cust_flg_2` TINYINT" in customers
    assert '"cust_flg_2" SMALLINT' in ddl.create_table_sql("customers", "postgres")
    assert "`page_views` INT" in ddl.create_table_sql("sessions", "mysql")


def test_upsert_and_delete_statements():
    pg = upsert_sql("postgres", "orders", ["order_id", "status"], ("order_id",))
    assert pg == (
        'INSERT INTO "orders" ("order_id", "status") VALUES (%s, %s) '
        'ON CONFLICT ("order_id") DO UPDATE SET "status" = EXCLUDED."status"'
    )
    my = upsert_sql("mysql", "orders", ["order_id", "status"], ("order_id",))
    assert my.endswith("ON DUPLICATE KEY UPDATE `status` = VALUES(`status`)")
    assert delete_sql("postgres", "orders", ("order_id",)) == (
        'DELETE FROM "orders" WHERE "order_id" = %s'
    )


# ---------- SQL writers ----------
def test_postgres_writer_applies_every_row_in_one_transaction():
    cs = day_with(three_days(), "orders", "U")
    conn = FakeConn()
    PostgresWriter(connect=lambda db: conn).write(cs)
    assert conn.commits == 1 and conn.rollbacks == 0
    sent = sum(len(e[2]) for e in conn.log if e[0] == "executemany")
    assert sent == sum(cs.counts())  # inserts, updates and deletes all went out
    assert all("ON CONFLICT" in e[1] for e in conn.statements("INSERT"))


def test_rows_go_out_in_change_ts_order_with_ties_insert_update_delete():
    cs = day_with(three_days(), "orders", "U")
    expected = sorted(
        (r["_change_ts"], OP_RANK[op], r["order_id"])
        for op in OP_RANK
        for r in cs.by_op(op).to_pylist()
    )
    assert [(ts, rank, oid) for ts, rank, oid in expected] == sorted(expected)
    conn = FakeConn()
    PostgresWriter(connect=lambda db: conn).write(cs)
    pos = list(SCHEMAS["orders"].names).index("order_id")
    sent_upserts = [row[pos] for e in conn.statements("INSERT") for row in e[2]]
    assert sent_upserts == [oid for _, rank, oid in expected if rank != OP_RANK["D"]]
    assert [op for op, _ in ordered_rows(cs)][:1] == ["I"]


def test_deletes_use_the_key_columns():
    full = collect(tiny())
    cs = day_with(full, "order_items", "D")
    conn = FakeConn()
    PostgresWriter(connect=lambda db: conn).write(cs)
    deletes = conn.statements("DELETE")
    assert deletes
    for e in deletes:
        assert e[1] == 'DELETE FROM "order_items" WHERE "order_item_id" = %s'
        assert all(len(params) == 1 for params in e[2])
    assert sum(len(e[2]) for e in deletes) == cs.deletes.num_rows


def test_mysql_writer_uses_the_table_database_and_upserts():
    run = three_days()
    seen, conns = [], {}

    def connect(db):
        seen.append(db)
        return conns.setdefault(db, FakeConn())

    w = MySQLWriter(connect=connect)
    w.write(run["customers"][0])
    assert seen[0] == "accounts"
    assert "ON DUPLICATE KEY UPDATE" in conns["accounts"].statements("INSERT")[0][1]
    assert conns["accounts"].commits == 1


def test_a_failed_statement_rolls_back_and_raises():
    conn = FakeConn()

    class Boom(FakeCursor):
        def executemany(self, sql, rows):
            raise RuntimeError("boom")

    conn.cursor = lambda: Boom(conn.log)
    with pytest.raises(RuntimeError, match="boom"):
        PostgresWriter(connect=lambda db: conn).write(three_days()["orders"][0])
    assert conn.rollbacks == 1 and conn.commits == 0


def test_renamed_column_is_refused_before_anything_is_sent():
    cs = collect(tiny(days=1))["orders"][0]
    cs.rename_column("total_amount", "order_total")
    connects = []
    w = PostgresWriter(connect=lambda db: connects.append(db))
    with pytest.raises(ValueError, match="order_total"):
        w.write(cs)
    assert connects == []  # not even a connection was opened


def test_empty_change_set_opens_no_connection():
    cs = collect(tiny(days=1))["returns_refunds"][0]
    assert sum(cs.counts()) == 0
    connects = []
    MySQLWriter(connect=lambda db: connects.append(db)).write(cs)
    assert connects == []


def test_writer_close_closes_its_connections():
    conn = FakeConn()
    w = PostgresWriter(connect=lambda db: conn)
    w.write(three_days()["orders"][0])
    w.close()
    assert conn.closed


# ---------- DynamoDB writer ----------
def test_to_item_conversion():
    item = to_item(
        {
            "cart_id": 7,
            "customer_id": None,
            "price": 0.1 + 0.2,
            "created_at": datetime.datetime(2026, 10, 1, 8, 30),
            "items": [{"product_id": 3, "quantity": 2, "note": None}],
            "flag": True,
            "_change_ts": datetime.datetime(2026, 10, 1),
        }
    )
    assert set(item) == {
        "cart_id",
        "price",
        "created_at",
        "items",
        "flag",
    }  # nulls and _change_ts out
    assert item["cart_id"] == {"N": "7"}
    assert item["price"] == {"N": "0.30000000000000004"}  # exact decimal, not a binary float
    assert item["created_at"] == {"S": "2026-10-01T08:30:00"}
    assert item["items"] == {"L": [{"M": {"product_id": {"N": "3"}, "quantity": {"N": "2"}}}]}
    assert item["flag"] == {"BOOL": True}


def fake_ddb(key="cart_id", key_type="N"):
    ddb = MagicMock()
    ddb.describe_table.return_value = {
        "Table": {
            "KeySchema": [{"AttributeName": key, "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": key, "AttributeType": key_type}],
        }
    }
    return ddb


def test_dynamodb_puts_and_deletes_keep_each_keys_changes_in_order():
    cs = day_with(three_days(), "carts", "D")
    ddb = fake_ddb("cart_id", "S")
    lock, calls = threading.Lock(), defaultdict(list)

    def recorder(kind):
        def record(**kw):
            key = (kw.get("Item") or kw["Key"])["cart_id"]["S"]
            with lock:
                calls[key].append((kind, kw["TableName"]))

        return record

    ddb.put_item.side_effect = recorder("put")
    ddb.delete_item.side_effect = recorder("delete")
    DynamoDBWriter(ddb=ddb, workers=4).write(cs)

    expected = defaultdict(list)
    for op, row in ordered_rows(cs):
        expected[str(row["cart_id"])].append(("delete" if op == "D" else "put", "edp-beta-carts"))
    assert dict(calls) == dict(expected)
    assert any(seq[-1][0] == "delete" and len(seq) > 1 for seq in calls.values())


def test_dynamodb_same_key_always_goes_to_the_same_worker():
    assert worker_for("carts", {"cart_id": 42}, 16) == worker_for("carts", {"cart_id": 42}, 16)
    spread = {worker_for("carts", {"cart_id": i}, 16) for i in range(200)}
    assert len(spread) > 8


def test_dynamodb_checks_the_table_key_schema():
    cs = three_days()["carts"][0]
    with pytest.raises(ValueError, match="does not match"):
        DynamoDBWriter(ddb=fake_ddb("wrong_key")).write(cs)
    with pytest.raises(ValueError, match="expected S or N"):
        DynamoDBWriter(ddb=fake_ddb("cart_id", "B")).write(cs)
    ok = fake_ddb()
    DynamoDBWriter(ddb=ok).write(cs)
    assert ok.describe_table.call_args.kwargs == {"TableName": "edp-beta-carts"}


def test_string_key_tables_get_numeric_keys_as_strings():
    # the beta tables use String hash keys, while schemas.py has numeric ids
    row = {"cart_id": 7, "quantity": 2}
    assert to_item(row, {"cart_id": "S"}) == {"cart_id": {"S": "7"}, "quantity": {"N": "2"}}
    assert to_item(row, {"cart_id": "N"})["cart_id"] == {"N": "7"}
    assert key_of("carts", row, {"cart_id": "S"}) == {"cart_id": {"S": "7"}}
    assert key_of("carts", row) == {"cart_id": {"N": "7"}}

    ddb = fake_ddb("cart_id", "S")
    cs = day_with(three_days(), "carts", "D")
    DynamoDBWriter(ddb=ddb, workers=2).write(cs)
    for call in ddb.put_item.call_args_list:
        assert set(call.kwargs["Item"]["cart_id"]) == {"S"}
    for call in ddb.delete_item.call_args_list:
        assert set(call.kwargs["Key"]["cart_id"]) == {"S"}
    assert ddb.delete_item.call_count == cs.deletes.num_rows


# ---------- endpoints and secrets ----------
def fake_rds(postgres="available", mysql="available"):
    hosts = {
        "edp-beta-postgres": ("postgres.example", 5432, postgres),
        "edp-beta-mysql": ("mysql.example", 3306, mysql),
    }

    def describe(DBInstanceIdentifier):
        host, port, status = hosts[DBInstanceIdentifier]
        return {
            "DBInstances": [
                {"Endpoint": {"Address": host, "Port": port}, "DBInstanceStatus": status}
            ]
        }

    rds = MagicMock()
    rds.describe_db_instances.side_effect = describe
    return rds


def fake_ssm(**values):
    """SSM mock: get_parameter answers by Name; unknown names raise ParameterNotFound."""

    class ParameterNotFound(Exception):
        pass

    ssm = MagicMock()
    ssm.exceptions.ParameterNotFound = ParameterNotFound

    def get_parameter(Name, WithDecryption):
        if Name not in values:
            raise ParameterNotFound(Name)
        return {"Parameter": {"Value": values[Name]}}

    ssm.get_parameter.side_effect = get_parameter
    return ssm


def patch_clients(monkeypatch, rds, ssm=None):
    clients = {"rds": rds, "ssm": ssm or MagicMock(), "dynamodb": MagicMock()}
    monkeypatch.setattr(sources, "client", lambda service: clients[service])
    return clients


def test_endpoints_come_from_describe_calls():
    rds = fake_rds()
    assert sources.postgres_endpoint(rds) == ("postgres.example", 5432)
    assert sources.mysql_endpoint(rds) == ("mysql.example", 3306)
    rds.describe_db_instances.assert_any_call(DBInstanceIdentifier="edp-beta-postgres")
    rds.describe_db_instances.assert_called_with(DBInstanceIdentifier="edp-beta-mysql")
    assert sources.postgres_status(rds) == sources.mysql_status(rds) == "available"


def test_postgres_password_is_read_from_ssm_with_ssl(monkeypatch):
    import psycopg

    ssm = fake_ssm(**{sources.POSTGRES_PASSWORD_PARAM: PG_SECRET})
    patch_clients(monkeypatch, fake_rds(), ssm)
    connect = MagicMock(return_value="conn")
    monkeypatch.setattr(psycopg, "connect", connect)
    assert sources.connect_postgres("catalog") == "conn"
    ssm.get_parameter.assert_called_once_with(
        Name="/edp/beta/postgres/admin-password", WithDecryption=True
    )
    kw = connect.call_args.kwargs
    assert (kw["host"], kw["dbname"], kw["user"]) == ("postgres.example", "catalog", "postgres")
    assert kw["password"] == PG_SECRET and kw["sslmode"] == "require"


def test_mysql_password_is_read_from_ssm_with_decryption(monkeypatch):
    import pymysql

    ssm = MagicMock()
    ssm.get_parameter.return_value = {"Parameter": {"Value": SECRET}}
    patch_clients(monkeypatch, fake_rds(), ssm)
    connect = MagicMock(return_value="conn")
    monkeypatch.setattr(pymysql, "connect", connect)
    assert sources.connect_mysql("accounts") == "conn"
    ssm.get_parameter.assert_called_once_with(
        Name="/edp/beta/mysql/admin-password", WithDecryption=True
    )
    kw = connect.call_args.kwargs
    assert (kw["user"], kw["host"], kw["database"]) == ("admin", "mysql.example", "accounts")
    assert kw["password"] == SECRET
    assert isinstance(kw["ssl"], ssl.SSLContext)


def test_secrets_never_leak_into_errors_or_output(monkeypatch, capsys):
    import psycopg
    import pymysql

    ssm = fake_ssm(
        **{
            sources.POSTGRES_PASSWORD_PARAM: PG_SECRET,
            sources.MYSQL_PASSWORD_PARAM: SECRET,
        }
    )
    patch_clients(monkeypatch, fake_rds(), ssm)
    monkeypatch.setattr(sources.time, "sleep", lambda s: None)
    pg_boom = MagicMock(side_effect=OSError(f"login failed for {PG_SECRET}"))
    my_boom = MagicMock(side_effect=OSError(f"login failed for {SECRET}"))
    monkeypatch.setattr(psycopg, "connect", pg_boom)
    monkeypatch.setattr(pymysql, "connect", my_boom)

    cases = [
        (lambda: sources.connect_postgres("orders"), PG_SECRET),
        (lambda: sources.connect_mysql("accounts"), SECRET),
    ]
    for connect, secret in cases:
        with pytest.raises(sources.SourceConnectionError) as err:
            connect()
        text = "".join(traceback.format_exception(err.value))
        assert secret not in text and "***" in text
        assert err.value.__cause__ is None
    assert pg_boom.call_count == my_boom.call_count == sources.CONNECT_ATTEMPTS
    seen = capsys.readouterr()
    assert SECRET not in seen.out + seen.err and PG_SECRET not in seen.out + seen.err


def test_mysql_tls_context_is_on_by_default(monkeypatch):
    monkeypatch.delenv(sources.RDS_CA_BUNDLE_ENV, raising=False)
    ctx = sources._mysql_ssl_context()
    assert isinstance(ctx, ssl.SSLContext) and ctx.verify_mode == ssl.CERT_NONE


# ---------- setup_sources ----------
def test_wait_available_polls_then_returns():
    states, slept = iter(["creating", "configuring", "available"]), []
    setup_sources.wait_available("db", lambda: next(states), sleep=slept.append)
    assert len(slept) == 2


def test_wait_available_refuses_a_stopped_database_and_times_out():
    with pytest.raises(setup_sources.SetupError, match="stopped"):
        setup_sources.wait_available("db", lambda: "stopped", sleep=lambda s: None)
    ticks = iter(range(0, 10_000, 100))
    with pytest.raises(setup_sources.SetupError, match="still"):
        setup_sources.wait_available(
            "db", lambda: "creating", timeout=250, sleep=lambda s: None, clock=lambda: next(ticks)
        )


def test_setup_creates_missing_databases_and_all_tables():
    admin, per_db = FakeConn([None, None, None]), {}

    def connect(db, autocommit=False):
        return admin if db == "postgres" else per_db.setdefault(db, FakeConn())

    setup_sources.create_postgres(connect)
    created = sorted(e[1] for e in admin.log if "CREATE DATABASE" in e[1])
    assert created == [
        'CREATE DATABASE "catalog"',
        'CREATE DATABASE "orders"',
        'CREATE DATABASE "payments"',
    ]
    tables = [e[1] for c in per_db.values() for e in c.log if "CREATE TABLE" in e[1]]
    assert len(tables) == 4  # orders, order_items, payments, products
    assert admin.closed and all(c.closed for c in per_db.values())


def test_setup_skips_databases_that_already_exist():
    admin = FakeConn([(1,), (1,), (1,)])
    setup_sources.create_postgres(
        lambda db, autocommit=False: admin if db == "postgres" else FakeConn()
    )
    assert not [e for e in admin.log if "CREATE DATABASE" in e[1]]


def test_setup_creates_mysql_tables_and_sets_binlog_retention():
    conns, autocommit = [], []

    def connect(db, autocommit=False):
        conns.append(FakeConn())
        modes.append(autocommit)
        return conns[-1]

    modes = autocommit
    setup_sources.create_mysql(connect)
    assert (
        modes[0] is True
    )  # the admin connection: rds_set_configuration cannot run in a transaction
    sent = [e[1] for c in conns for e in c.log]
    assert "CALL mysql.rds_set_configuration('binlog retention hours', 24)" in sent
    assert "CREATE DATABASE IF NOT EXISTS `accounts`" in sent
    assert "CREATE DATABASE IF NOT EXISTS `returns`" in sent
    assert sum("CREATE TABLE" in s for s in sent) == 2


def test_setup_report_prints_the_settings_and_warns_on_bad_ones(capsys):
    pg = FakeConn([("on",)])
    my = FakeConn([[("binlog_format", "ROW"), ("binlog_row_image", "MINIMAL")]])
    ddb = MagicMock()
    ddb.describe_table.return_value = {
        "Table": {
            "StreamSpecification": {"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"}
        }
    }
    ddb.describe_continuous_backups.return_value = {
        "ContinuousBackupsDescription": {
            "PointInTimeRecoveryDescription": {"PointInTimeRecoveryStatus": "ENABLED"}
        }
    }
    warnings = setup_sources.report(lambda db: pg, lambda db: my, ddb)
    out = capsys.readouterr().out
    assert "rds.logical_replication = on" in out
    assert "binlog_format = ROW" in out and "binlog_row_image = MINIMAL" in out
    for name in ("edp-beta-carts", "edp-beta-order-status", "edp-beta-sessions"):
        assert f"{name}: stream = NEW_AND_OLD_IMAGES, PITR = ENABLED" in out
    assert warnings == ["MySQL binlog_row_image is MINIMAL, expected FULL"]


def test_setup_main_stops_when_mysql_is_stopped(monkeypatch, capsys):
    patch_clients(monkeypatch, fake_rds(mysql="stopped"))
    assert setup_sources.main() == 1
    err = capsys.readouterr().err
    assert "stopped" in err and "start it yourself" in err


def dms_connect(admin, per_db):
    def connect(db, autocommit=False):
        return admin if db == "postgres" else per_db.setdefault(db, FakeConn())

    return connect


def test_dms_user_is_created_with_a_new_secure_string_and_grants(capsys):
    ssm = fake_ssm()
    admin, per_db = FakeConn([None]), {}
    setup_sources.ensure_dms_user(dms_connect(admin, per_db), ssm)
    kw = ssm.put_parameter.call_args.kwargs
    assert kw["Name"] == "/edp/beta/postgres/dms-password" and kw["Type"] == "SecureString"
    assert {t["Key"]: t["Value"] for t in kw["Tags"]} == {
        "project": "edp",
        "stage": "beta",
        "component": "postgres",
    }
    sent = [e[1] for e in admin.log]
    assert sent[1] == f"CREATE ROLE \"dms_user\" LOGIN PASSWORD '{kw['Value']}'"
    assert 'GRANT rds_replication TO "dms_user"' in sent
    for db in ("orders", "payments", "catalog"):
        assert f'GRANT CONNECT ON DATABASE "{db}" TO "dms_user"' in sent
        per = [e[1] for e in per_db[db].log]
        assert per == [
            'GRANT USAGE ON SCHEMA public TO "dms_user"',
            'GRANT SELECT ON ALL TABLES IN SCHEMA public TO "dms_user"',
            'ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO "dms_user"',
        ]
    seen = capsys.readouterr()
    assert kw["Value"] not in seen.out + seen.err
    assert admin.closed and all(c.closed for c in per_db.values())


def test_dms_user_reuses_the_ssm_password_and_alters_an_existing_role(capsys):
    ssm = fake_ssm(**{sources.DMS_PASSWORD_PARAM: DMS_SECRET})
    admin = FakeConn([(1,)])
    setup_sources.ensure_dms_user(dms_connect(admin, {}), ssm)
    ssm.put_parameter.assert_not_called()
    sent = [e[1] for e in admin.log]
    assert sent[1] == f"ALTER ROLE \"dms_user\" LOGIN PASSWORD '{DMS_SECRET}'"
    seen = capsys.readouterr()
    assert DMS_SECRET not in seen.out + seen.err


def test_dms_user_escapes_quotes_and_scrubs_errors():
    ssm = fake_ssm(**{sources.DMS_PASSWORD_PARAM: "it's-secret"})
    admin = FakeConn([None])
    setup_sources.ensure_dms_user(dms_connect(admin, {}), ssm)
    assert "PASSWORD 'it''s-secret'" in admin.log[1][1]

    def boom(db, autocommit=False):
        raise OSError("bad login it's-secret")

    with pytest.raises(setup_sources.SetupError) as err:
        setup_sources.ensure_dms_user(boom, ssm)
    text = "".join(traceback.format_exception(err.value))
    assert "it's-secret" not in text and "***" in text


def test_setup_main_stops_when_postgres_is_stopped(monkeypatch, capsys):
    patch_clients(monkeypatch, fake_rds(postgres="stopped"))
    assert setup_sources.main() == 1
    err = capsys.readouterr().err
    assert "RDS PostgreSQL" in err and "start it yourself" in err


# ---------- count_sources ----------
def test_count_all_covers_every_table_and_pages_through_dynamodb():
    ddb = MagicMock()
    ddb.scan.side_effect = [
        {"Count": 5, "LastEvaluatedKey": {"cart_id": {"N": "5"}}},
        {"Count": 4},
        {"Count": 9},
        {"Count": 1},
    ]
    conn = FakeConn([(11,)])
    rows = count_sources.count_all(lambda db: conn, lambda db: conn, ddb)
    assert len(rows) == len(TARGETS)
    assert {r[0] for r in rows} == {"RDS PostgreSQL", "MySQL", "DynamoDB"}
    counts = {name: n for _, name, n in rows}
    assert counts["edp-beta-carts"] == 9  # 5 + 4 over two pages
    assert counts["edp-beta-sessions"] == 1
    assert counts["orders.orders"] == 11 and counts["catalog.products"] == 11
    assert ddb.scan.call_args_list[1].kwargs["ExclusiveStartKey"] == {"cart_id": {"N": "5"}}


def test_count_main_prints_a_table(monkeypatch, capsys):
    conn = FakeConn([(2,)])
    clients = patch_clients(monkeypatch, fake_rds())
    clients["dynamodb"].scan.return_value = {"Count": 3}
    monkeypatch.setattr(sources, "connect_postgres", lambda db: conn)
    monkeypatch.setattr(sources, "connect_mysql", lambda db: conn)
    assert count_sources.main() == 0
    out = capsys.readouterr().out
    assert "orders.orders" in out and "accounts.customers" in out and "edp-beta-sessions" in out


# ---------- CLI ----------
class SpyWriter:
    def __init__(self):
        self.written, self.closed = [], False

    def accepts(self, table):
        return True

    def write(self, cs):
        self.written.append(cs)

    def close(self):
        self.closed = True


def test_write_resimulates_earlier_days_and_writes_only_the_chosen_day(monkeypatch, capsys):
    spy = SpyWriter()
    monkeypatch.setattr(cli, "build_cloud_writers", lambda: [spy])
    assert cli.main(["--write", "--day", "2", "--scale", "tiny", "--days", "5"]) == 0
    assert {cs.day for cs in spy.written} == {datetime.date(2026, 10, 3)}
    assert len(spy.written) == len(TABLE_SOURCE)
    assert spy.closed
    assert "wrote day 2" in capsys.readouterr().out


def test_write_day_is_identical_to_that_day_of_a_full_run():
    full, spy = collect(tiny(days=3)), SpyWriter()
    run_day(tiny(days=3), 2, [spy])
    assert spy.written
    for cs in spy.written:
        assert cs.inserts.equals(full[cs.table][2].inserts)
        assert cs.updates.equals(full[cs.table][2].updates)
        assert cs.deletes.equals(full[cs.table][2].deletes)


def test_write_argument_errors(capsys):
    assert cli.main(["--write", "--scale", "tiny"]) == 2
    assert cli.main(["--write", "--day", "99", "--scale", "tiny"]) == 2
    assert cli.main(["--write", "--dry-run", "--day", "0"]) == 2
    assert cli.main(["--scale", "tiny"]) == 2


def test_the_real_writers_split_the_tables_and_skip_funnel_events():
    writers = cli.build_cloud_writers()
    assert [type(w).__name__ for w in writers] == [
        "PostgresWriter",
        "MySQLWriter",
        "DynamoDBWriter",
    ]
    assert not any(w.accepts("funnel_events") for w in writers)
    for table in TARGETS:
        assert sum(w.accepts(table) for w in writers) == 1
