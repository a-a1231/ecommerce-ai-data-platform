"""The SQL guard: nothing the model wrote reaches Athena without passing check() (Day 13, Task 5).

    ok, final_sql, reason, limited = check(sql, stage="beta")

Fail closed: anything that is not clearly one read-only SELECT over the 12 agent tables is refused.
The SQL that runs is `final_sql`, regenerated from the parsed tree (so comments and odd spacing can
never carry anything along), with the agent tables qualified to edp_<stage>_agent_views and a row
limit on the outermost query.

Rules, in this order (the reason is one of the fixed strings below):
  could not parse        empty, too long, not parseable, or any parse error
  one statement only     a second statement anywhere (also after a comment or a semicolon)
  comments not allowed   any -- or /* */ comment (nothing may hide behind one)
  only SELECT allowed    INSERT, DELETE, UPDATE, MERGE, CREATE (also CTAS), DROP, ALTER, UNLOAD,
                         SHOW, DESCRIBE, EXPLAIN [ANALYZE], ... : the root must be a SELECT, a
                         WITH ... SELECT, or a UNION / INTERSECT / EXCEPT of those
  no table used          e.g. SELECT 1
  table not allowed: x   any table reference (also inside CTEs, subqueries, joins, UNIONs) that is
                         not one of the 12 tables of edp_<stage>_agent_views; another database,
                         another catalog, information_schema, system and table functions are refused
Row limit: LIMIT 1000 is added when missing and a bigger (or non-literal) one is lowered to 1000.
`limited` is True when the guard added or lowered a limit; the result may then be cut, and
truncated(limited, rows_returned) says whether it was (the result hit the limit).
"""

from __future__ import annotations

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError
from sqlglot.optimizer.scope import Scope, traverse_scope
from sqlglot.tokens import Tokenizer

DIALECT = "trino"  # what Athena engine 3 speaks
MAX_ROWS = 1000
MAX_SQL_CHARS = 20_000

# The 12 agent tables (semantic/*.yaml; tests/test_guard.py checks the two lists agree).
AGENT_TABLES = frozenset({
    "fact_orders", "fact_order_items", "fact_returns", "fact_payments",
    "dim_customer", "dim_product", "dim_date",
    "agg_daily_sales_by_category", "agg_weekly_returns_by_product",
    "completed_orders", "daily_revenue", "agg_daily_funnel_by_device",
})

R_PARSE = "could not parse"
R_ONE = "one statement only"
R_COMMENT = "comments not allowed"
R_SELECT = "only SELECT allowed"
R_NO_TABLE = "no table used"
R_TABLE = "table not allowed: "

_SET_OPERATION = getattr(exp, "SetOperation", exp.Union)  # UNION, INTERSECT, EXCEPT


def agent_database(stage: str) -> str:
    return f"edp_{stage}_agent_views"


def _refuse(reason: str):
    return False, "", reason, False


def _is_query(node) -> bool:
    return isinstance(node, (exp.Select, _SET_OPERATION))


def _table_label(table: exp.Table) -> str:
    return table.sql(dialect=DIALECT)[:80]


def _limit_value(limit) -> int | None:
    """The literal row count of a LIMIT, or None when it is anything else."""
    if isinstance(limit, exp.Limit):
        value = limit.expression
        if isinstance(value, exp.Literal) and value.is_int:
            return int(value.this)
    return None


def check(sql: str, stage: str = "beta") -> tuple:
    """(ok, final_sql, reason, limited). final_sql is "" and limited False when not ok."""
    if not isinstance(sql, str) or not sql.strip() or len(sql) > MAX_SQL_CHARS:
        return _refuse(R_PARSE)
    try:
        statements = [s for s in sqlglot.parse(sql, read=DIALECT) if s is not None]
        tokens = Tokenizer().tokenize(sql)  # comments are dropped by the parser: look at tokens
    except (SqlglotError, ValueError, RecursionError):
        return _refuse(R_PARSE)
    if not statements:
        return _refuse(R_PARSE)
    if len(statements) != 1:
        return _refuse(R_ONE)
    if any(token.comments for token in tokens):
        return _refuse(R_COMMENT)
    tree = statements[0]

    if isinstance(tree, exp.Subquery):  # "(SELECT ...)": fine when nothing else hangs on it
        if any(tree.args.get(k) for k in ("limit", "offset", "order", "with")):
            return _refuse(R_SELECT)
        tree = tree.unnest()
    if not _is_query(tree):
        return _refuse(R_SELECT)
    for node in tree.walk():  # a data-changing node anywhere (CTAS, INSERT in a CTE, ...) is out
        if isinstance(node, (exp.Insert, exp.Delete, exp.Update, exp.Merge, exp.Create, exp.Drop,
                             exp.Alter, exp.Command, exp.Into)):
            return _refuse(R_SELECT)

    tables = list(tree.find_all(exp.Table))
    ctes = {cte.alias.lower() for cte in tree.find_all(exp.CTE)}
    database = agent_database(stage)
    try:  # names that the query's scopes resolve to its own CTEs, even when a table has that name
        cte_refs = {id(node) for scope in traverse_scope(tree)
                    for node, source in scope.selected_sources.values()
                    if isinstance(source, Scope)}
    except SqlglotError:
        return _refuse(R_PARSE)
    for table in tables:
        if id(table) in cte_refs and table.args.get("db") is None:
            continue
        if not isinstance(table.this, exp.Identifier):  # a table function or something odd
            return _refuse(R_TABLE + _table_label(table))
        name, db, catalog = table.name.lower(), table.args.get("db"), table.args.get("catalog")
        if catalog is not None:
            return _refuse(R_TABLE + _table_label(table))
        if db is None:
            if name in AGENT_TABLES:
                table.set("db", exp.to_identifier(database))
            elif name not in ctes:  # a CTE name is the query's own, anything else is unknown
                return _refuse(R_TABLE + name)
        elif db.name.lower() != database or name not in AGENT_TABLES:
            return _refuse(R_TABLE + f"{db.name}.{table.name}")
    if not [t for t in tables if id(t) not in cte_refs and
            (t.name.lower() not in ctes or t.args.get("db") is not None)]:
        return _refuse(R_NO_TABLE)

    limited = False
    current = _limit_value(tree.args.get("limit"))
    fetch = tree.args.get("limit")
    if isinstance(fetch, exp.Fetch) and isinstance(fetch.args.get("count"), exp.Literal):
        current = int(fetch.args["count"].this) if fetch.args["count"].is_int else None
        if current is not None and current <= MAX_ROWS:
            tree.set("limit", None)
            tree = tree.limit(current)  # FETCH FIRST n ROWS ONLY is the same as LIMIT n
    if current is None or current > MAX_ROWS:
        tree = tree.limit(MAX_ROWS)
        limited = True
    return True, tree.sql(dialect=DIALECT), "", limited


def truncated(limited: bool, rows_returned: int) -> bool:
    """The result was cut by the guard's limit: it added or lowered one and the rows hit it."""
    return bool(limited) and rows_returned >= MAX_ROWS
