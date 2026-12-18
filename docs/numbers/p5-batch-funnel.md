# P5 batch funnel (old nightly report)

Athena SQL straight on `edp_<stage>_bronze.funnel_events` (`sql/reports/nightly_funnel.sql`, run by `scripts/nightly_funnel.py --date YYYY-MM-DD`). Duplicates removed by event_id (lowest Kafka partition, offset); the day is the America/New_York date of event_time. Conversions are NULL when the denominator is 0. One section per day; a rerun replaces its section.

## New York day 2026-10-01 (beta)

| funnel_date | device | view_sessions | add_cart_sessions | checkout_sessions | order_sessions | view_to_add_cart | add_cart_to_checkout | checkout_to_order |
|---|---|---|---|---|---|---|---|---|
| 2026-10-01 | mobile | 366 | 98 | 40 | 29 | 0.2678 | 0.4082 | 0.7250 |
| 2026-10-01 | web | 327 | 78 | 42 | 22 | 0.2385 | 0.5385 | 0.5238 |

## New York day 2026-12-17 (beta)

| funnel_date | device | view_sessions | add_cart_sessions | checkout_sessions | order_sessions | view_to_add_cart | add_cart_to_checkout | checkout_to_order |
|---|---|---|---|---|---|---|---|---|
| 2026-12-17 | mobile | 129 | 28 | 13 | 10 | 0.2171 | 0.4643 | 0.7692 |
| 2026-12-17 | web | 96 | 25 | 13 | 10 | 0.2604 | 0.5200 | 0.7692 |
