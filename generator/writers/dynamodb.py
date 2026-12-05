"""DynamoDB writer: task 1.8. Tables: carts, order_status, sessions (stream to Lambda)."""

from __future__ import annotations

from generator.changes import ChangeSet
from generator.writers.base import Writer


class DynamoDBWriter(Writer):
    """TODO(1.8): PutItem for inserts/updates, DeleteItem for deletes, in `_change_ts` order.

    Beta only: table names `edp-beta-<table>`. Sessions also carry `ttl_epoch`.
    """

    sources = frozenset({"dynamodb"})

    def write(self, changes: ChangeSet) -> None:
        raise NotImplementedError("DynamoDBWriter is wired up in task 1.8")
