"""CREATE TABLE statements built from schemas.py, one per SQL table and engine."""

from __future__ import annotations

import pyarrow as pa

from generator.schemas import KEYS, SCHEMAS

MYSQL_KEY_LEN = 64
MYSQL_STR_LEN = 255


def quote(engine: str, ident: str) -> str:
    return f"`{ident}`" if engine == "mysql" else f'"{ident}"'


def column_type(field: pa.Field, engine: str, is_key: bool) -> str:
    t = field.type
    mysql = engine == "mysql"
    if pa.types.is_int64(t):
        return "BIGINT"
    if pa.types.is_int32(t):
        return "INT" if mysql else "INTEGER"
    if pa.types.is_int8(t):
        return "TINYINT" if mysql else "SMALLINT"
    if pa.types.is_float64(t):
        return "DOUBLE" if mysql else "DOUBLE PRECISION"
    if pa.types.is_boolean(t):
        return "BOOLEAN"
    if pa.types.is_timestamp(t):
        return "DATETIME(6)" if mysql else "TIMESTAMP"
    if pa.types.is_string(t):
        if not mysql:
            return "TEXT"
        return f"VARCHAR({MYSQL_KEY_LEN if is_key else MYSQL_STR_LEN})"
    raise TypeError(f"no {engine} type for {field.name}: {t}")


def create_table_sql(table: str, engine: str, name: str | None = None) -> str:
    keys = KEYS[table]
    cols = []
    for f in SCHEMAS[table]:
        null = "NOT NULL" if (not f.nullable or f.name in keys) else "NULL"
        cols.append(f"  {quote(engine, f.name)} {column_type(f, engine, f.name in keys)} {null}")
    pk = ", ".join(quote(engine, k) for k in keys)
    cols.append(f"  PRIMARY KEY ({pk})")
    return (
        f"CREATE TABLE IF NOT EXISTS {quote(engine, name or table)} (\n" + ",\n".join(cols) + "\n)"
    )
