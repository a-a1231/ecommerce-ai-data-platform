# Legacy migration: orders + payments (7 Dec 2026)

The legacy one-off extract (a direct Postgres query) was compared with the lakehouse
(Bronze current state: the re-baseline plus later CDC, latest per key by `_change_ts`, then `_seq`, deletes dropped).

| Table | Legacy | Lakehouse | Key-by-key diff |
|---|---|---|---|
| orders | 7,991 rows · total 961,487.89 | 7,991 · 961,487.89 | 0 missed deletes / inserts / updates |
| payments | 8,264 rows · amount 1,049,580.62 · refunds 36,654.29 | 8,264 · 1,049,580.62 · 36,654.29 | 0 / 0 / 0 |

First attempt (6 Dec) did NOT match: changes committed in one transaction share the CDC commit timestamp,
so latest-wins tied (152 keys per table). Fix: DMS change sequence (`AR_H_CHANGE_SEQ`) kept as `_seq`,
plus a re-baseline into `dms/_rebase/`. On day 3, 81 keys per table were tied on time; 0 remain tied with `_seq`.

Decision: the legacy extract is retired; the framework is the source of truth for orders and payments.
