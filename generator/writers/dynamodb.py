"""DynamoDB writer. Tables: carts, order_status, sessions (all `edp-beta-*`).

PutItem for inserts and updates, DeleteItem for deletes, so Streams sees every change.
Rows are spread over worker threads by key hash: one key's changes stay in
`_change_ts` order (DynamoDB only orders per key anyway), different keys run in parallel.
"""

from __future__ import annotations

import zlib
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime
from decimal import Decimal
from typing import Any, ClassVar

from boto3.dynamodb.types import TypeSerializer

from generator import sources
from generator.changes import ChangeSet
from generator.schemas import KEYS
from generator.sources import TARGETS, require_beta
from generator.writers.base import Writer
from generator.writers.sql import ordered_rows

_SERIALIZER = TypeSerializer()


def to_dynamo_value(v: Any) -> Any:
    """Python value -> something TypeSerializer accepts. None is handled by the caller."""
    if isinstance(v, bool):
        return v
    if isinstance(v, float):
        return Decimal(repr(v))
    if isinstance(v, datetime | date):
        return v.isoformat()
    if isinstance(v, dict):
        return {k: to_dynamo_value(x) for k, x in v.items() if x is not None}
    if isinstance(v, list):
        return [to_dynamo_value(x) for x in v]
    return v


def _attr(column: str, value: Any, key_types: dict[str, str]) -> Any:
    """One attribute. A key column follows the table's real key type: numbers become strings
    when the table's key is a String (the beta tables use String keys)."""
    if key_types.get(column) == "S":
        return _SERIALIZER.serialize(str(value))
    return _SERIALIZER.serialize(to_dynamo_value(value))


def to_item(row: dict[str, Any], key_types: dict[str, str] | None = None) -> dict[str, Any]:
    """Row -> DynamoDB attribute map. Null columns are left out (no NULL attributes)."""
    key_types = key_types or {}
    return {
        k: _attr(k, v, key_types) for k, v in row.items() if v is not None and k != "_change_ts"
    }


def key_of(
    table: str, row: dict[str, Any], key_types: dict[str, str] | None = None
) -> dict[str, Any]:
    key_types = key_types or {}
    return {k: _attr(k, row[k], key_types) for k in KEYS[table]}


def worker_for(table: str, row: dict[str, Any], workers: int) -> int:
    raw = "|".join(str(row[k]) for k in KEYS[table]).encode()
    return zlib.crc32(raw) % workers


class DynamoDBWriter(Writer):
    sources: ClassVar[frozenset[str]] = frozenset({"dynamodb"})

    def __init__(self, ddb: Any = None, workers: int = 16) -> None:
        self._ddb = ddb
        self.workers = workers
        self._key_types: dict[str, dict[str, str]] = {}

    @property
    def ddb(self) -> Any:
        if self._ddb is None:
            self._ddb = sources.client("dynamodb")
        return self._ddb

    def check_key_schema(self, table: str) -> None:
        if table in self._key_types:
            return
        name = require_beta(TARGETS[table].name)
        desc = self.ddb.describe_table(TableName=name)["Table"]
        keys = KEYS[table]
        hash_keys = [k["AttributeName"] for k in desc["KeySchema"] if k["KeyType"] == "HASH"]
        range_keys = [k["AttributeName"] for k in desc["KeySchema"] if k["KeyType"] == "RANGE"]
        if hash_keys != [keys[0]] or range_keys or len(keys) != 1:
            raise ValueError(f"{name}: key schema {desc['KeySchema']} does not match {keys}")
        types = {a["AttributeName"]: a["AttributeType"] for a in desc["AttributeDefinitions"]}
        if types.get(keys[0]) not in ("S", "N"):
            raise ValueError(
                f"{name}: key {keys[0]} has type {types.get(keys[0])}, expected S or N"
            )
        self._key_types[table] = {keys[0]: types[keys[0]]}

    def write(self, changes: ChangeSet) -> None:
        table = changes.table
        name = require_beta(TARGETS[table].name)
        self.check_key_schema(table)
        key_types = self._key_types[table]
        buckets: list[list[tuple[str, dict[str, Any]]]] = [[] for _ in range(self.workers)]
        for op, row in ordered_rows(changes):
            buckets[worker_for(table, row, self.workers)].append((op, row))

        def apply(bucket: list[tuple[str, dict[str, Any]]]) -> None:
            for op, row in bucket:
                if op == "D":
                    self.ddb.delete_item(TableName=name, Key=key_of(table, row, key_types))
                else:
                    self.ddb.put_item(TableName=name, Item=to_item(row, key_types))

        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            for fut in [pool.submit(apply, b) for b in buckets if b]:
                fut.result()  # re-raise the first failure
