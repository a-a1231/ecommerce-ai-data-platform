---
name: data-quality-check
description: Use when asked to check data quality, validate a table, or run DQ checks on an Athena Iceberg table; writes read-only check SQL and reports pass/warn/fail.
---

# Data quality check

Read-only checks for one Athena table on Iceberg (`database.table`, e.g. `edp_beta_silver.orders`).

## Rules
- Only SELECT queries. Never INSERT, UPDATE, DELETE, MERGE, DROP, ALTER, CREATE, OPTIMIZE, VACUUM or CTAS.
- Never invent column names. If unknown, ask the user to run `DESCRIBE <database>.<table>;` first.
- No `SELECT *`. Show counts, never raw PII (name, email, phone, address).
- Use the beta database the user gives; never query a gamma or prod database.

## Inputs
1. Table name as `database.table` (required).
2. Key column(s) that must be unique.
3. Optional: timestamp column (freshness), amount columns (must not be negative), parent table + key (orphans).

## Checks (one UNION ALL query, columns check_name, result)
1. Row count.
2. Nulls in key columns.
3. Duplicate keys (GROUP BY keys HAVING COUNT(*) > 1).
4. Freshness: MAX(ts) and hours since (`date_diff('hour', MAX(ts), current_timestamp)`).
5. Negative amounts.
6. Orphans: LEFT JOIN to the parent where the parent key IS NULL (Athena has no LEFT ANTI JOIN).

For large tables, filter on the partition (date) column to limit data scanned.

## Report
| Check | Result | Status | What it means |
- FAIL: 0 rows, any null key, any duplicate key, any negative amount, freshness > 72 h.
- WARN: freshness > 24 h, any orphans.
End with an overall PASS / WARN / FAIL and one read-only follow-up query (LIMIT 20) per WARN or FAIL.
