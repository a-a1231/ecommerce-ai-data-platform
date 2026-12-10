# P2 Gold: numbers measured on beta (10 Dec 2026)

Beta only. `dbt build` and the Athena checks ran in the `edp-beta-dbt` workgroup, reading Silver and writing `edp_beta_gold`.

## Run

`dbt build` on beta: **PASS=13** (3 models: `order_revenue`, `completed_orders`, `daily_revenue`; 10 tests).

Two fixes were needed after the first run:

1. **Own workgroup.** The `primary` workgroup uses managed query results, which cannot be combined with the result location dbt-athena sends. dbt now runs in `edp-<stage>-dbt` (results in the Gold bucket under `_athena/`, workgroup settings enforced, 1 GB scan limit per query).
2. **Time zone macro.** Silver's Iceberg timestamps already carry a time zone (UTC), so the macro is `date(at_timezone(col, 'America/New_York'))`. The first version added a zone with `with_timezone`, which Athena rejects on these columns.

## daily_revenue

| order_day | revenue | orders | aov |
|---|---|---|---|
| 2026-09-30 | 7,715.44 | 70 | 110.22 |
| 2026-10-01 | 224,129.75 | 1,949 | 115.00 |
| 2026-10-02 | 229,667.96 | 1,924 | 119.37 |
| 2026-10-03 | 212,714.73 | 1,836 | 115.86 |
| 2026-10-04 | 215,312.89 | 1,902 | 113.20 |

09-30 is a partial day (the data starts that evening in Eastern time).

## 2026-10-03: old dashboards vs the signed-off rules

| | Old | New | Gap | Cause |
|---|---|---|---|---|
| Finance revenue | 243,175.99 | 212,714.73 | -30,461.26 | Tax and shipping in (20,913.70) and cancelled and test orders in (9,547.56); refunds on that day are 0.00 |
| Marketing revenue | 464,092.12 | 212,714.73 | -251,377.39 | Every CDC version counted (-241,868.47), 4 test orders (-523.46), UTC instead of Eastern day (-809.04), discounts not subtracted (-8,176.42) |
| Marketing orders | 3,846 | 1,836 | -2,010 | 3,846 rows are CDC versions; there are 1,834 distinct non-cancelled orders, then -4 test, +6 for the Eastern day |
| Marketing AOV | 120.67 | 115.86 | -4.81 | Old: gross over versions (464,092.12 / 3,846). New: net over orders (212,714.73 / 1,836) |
| Ops completed | 1,921 | 289 | -1,632 | Ops counted orders shipped on 10-03 (all still `shipped`, none delivered); the rule counts delivered orders |

Each step was reproduced from Silver and Gold and adds up to the cent. Payment day against order day made no difference on 10-03 (the same 1,921 orders and the same net revenue either way).

## completed_orders

289 completed orders on delivery day 2026-10-03 = all 289 delivered orders. Minus cancelled 0, minus test 0, minus fully refunded 0. An independent count from Silver gives the same 289. All deliveries fall on 10-03 in both UTC and Eastern time.

## Hand-checked orders

Formula: `refund_product_share = total_refunded x (total_amount - discount_amount) / total_paid`.

| | Order 1 | Order 68 | Order 3 (control) |
|---|---|---|---|
| Case | fully refunded, cancelled | fully refunded, cancelled, discount | normal, discount, no refund |
| total_amount | 56.74 | 156.76 | 65.67 |
| discount_amount | 0.00 | 22.42 | 8.75 |
| total_paid | 61.28 | 145.09 | 61.47 |
| total_refunded | 61.28 | 145.09 | 0.00 |
| formula share | 56.74 | 134.34 | 0.00 |
| Gold refund_product_share | 56.74 | 134.34 | 0.00 |
| Gold net_revenue | 0.00 | 0.00 | 56.92 |
| counts_for_revenue | false | false | true |

## Limit

This data cannot test everything. Silver has 283 refunded payments, all full refunds and all on cancelled orders; there are no partial refunds, and no cancelled order without a refund. On the delivery day checked, no delivered order is cancelled, test or refunded. The refund share for partial refunds and the three `completed_orders` exclusions are therefore not exercised by this data.
