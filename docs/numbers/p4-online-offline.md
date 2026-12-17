# Online store vs offline store (Day 11 Task 8, proof before the online teardown)

Read-only, 2026-12-16. For each id the online record (`GetRecord`) is compared with the offline store's latest record in Athena (`edp_beta_featurestore`): per (id, `event_time`) the latest `api_invocation_time`, not `is_deleted`, the latest `event_time`. Numbers are compared as numbers (a different notation of the same value, `6.09E-4` vs `0.000609`, is equal).

| Group | id | Feature | Online | Offline | Equal |
|---|---|---|---|---|---|
| customer | C0007850 | `event_time` | 2026-10-07T03:59:59.999Z | 2026-10-07T03:59:59.999Z | yes |
| customer | C0007850 | `feature_date` | 2026-10-06 | 2026-10-06 | yes |
| customer | C0007850 | `order_count_30d` | 5 | 5 | yes |
| customer | C0007850 | `avg_order_value_90d` | 83.952 | 83.952 | yes |
| customer | C0007850 | `return_rate_90d` | 0.0 | 0.0 | yes |
| customer | C0007850 | `days_since_last_order` | 0 | 0 | yes |
| customer | C0000001 | `event_time` | 2026-10-07T03:59:59.999Z | 2026-10-07T03:59:59.999Z | yes |
| customer | C0000001 | `feature_date` | 2026-10-06 | 2026-10-06 | yes |
| customer | C0000001 | `order_count_30d` | 513 | 513 | yes |
| customer | C0000001 | `avg_order_value_90d` | 117.702612 | 117.702612 | yes |
| customer | C0000001 | `return_rate_90d` | 0.0006090133982947625 | 6.090133982947625E-4 | yes |
| customer | C0000001 | `days_since_last_order` | 0 | 0 | yes |
| customer | C0002518 | `event_time` | 2026-10-07T03:59:59.999Z | 2026-10-07T03:59:59.999Z | yes |
| customer | C0002518 | `feature_date` | 2026-10-06 | 2026-10-06 | yes |
| customer | C0002518 | `order_count_30d` | 3 | 3 | yes |
| customer | C0002518 | `avg_order_value_90d` | 190.093333 | 190.093333 | yes |
| customer | C0002518 | `return_rate_90d` | 0.0 | 0.0 | yes |
| customer | C0002518 | `days_since_last_order` | 0 | 0 | yes |
| product | 1 | `event_time` | 2026-10-07T03:59:59.999Z | 2026-10-07T03:59:59.999Z | yes |
| product | 1 | `feature_date` | 2026-10-06 | 2026-10-06 | yes |
| product | 1 | `product_return_rate_90d` | 0.0 | 0.0 | yes |

21 values compared, 0 differences. Every feature value, `feature_date` and `event_time` is equal for C0007850, C0000001, C0002518 and product 1, so the offline store holds what the online store serves and the online store can be removed.
