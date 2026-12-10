# P2 dashboards on Gold: numbers measured on beta (9 Dec 2026)

The 3 team dashboards in `dashboards/` are thin SELECTs over Gold; every business rule lives in dbt. The old Bronze queries were removed (see `docs/numbers/p2-gold.md` for how their numbers differed).

## 2026-10-03

| Dashboard | Reads | Value |
|---|---|---|
| Finance revenue | `daily_revenue` | 212,714.73 |
| Marketing revenue / orders / AOV | `daily_revenue` | 212,714.73 / 1,836 / 115.86 |
| Ops completed orders | `completed_orders` by delivery day | 322 |

Ops was 289 on 8 Dec. Tonight's loads added newer status changes (Silver order_status: 5,987 -> 7,991 valid rows); Silver itself counts 322 orders delivered on 10-03, so Gold matches the layer below.

## One rule change flows to all 3

The business-day macro `to_eastern_date` was switched to America/Los_Angeles, Gold rebuilt, the 3 dashboards rerun, then the change reverted.

| | New York | Los Angeles |
|---|---|---|
| 10-03 revenue (Finance = Marketing) | 212,714.73 | 212,370.63 |
| 10-03 completed (Ops) | 322 | 330 |
| Revenue over the 5 days | 889,540.77 | 889,540.77 |
| Orders over the 5 days | 7,681 | 7,681 |
| Completed over the 5 days | 1,051 | 1,051 |

All 3 moved from one edit; totals are unchanged, so only the day boundaries moved. `dbt build` PASS=13 both times; the macro is back as committed.
