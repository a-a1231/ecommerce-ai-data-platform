# AI monitoring

A weekly check that the model inputs and the table search still behave. DAG `ai_monitoring` (Mondays 10:00) runs `scripts/ai_monitoring.py`; results go to `edp_beta_features.ai_monitoring` (Iceberg, one row per feature and statistic per run day; a rerun replaces the day), one CloudWatch metric `EDP/AI MonitoringBreaches` and the alarm `edp-beta-medium-ai-monitoring`.

## What breaches

| Check | Band |
|---|---|
| Null rate of a feature | more than 0.05 away from the baseline |
| Mean, p50, p95 | more than 25% of the baseline, and more than a floor per feature so values near zero do not alarm |
| Table search recall@5 | below 0.90 |

Current = the newest `feature_date`; baseline = 7 days earlier, or the earliest date while the history is shorter. The metric counts features with a breach, plus 1 for low recall; the alarm fires above 0.

Search is scored through OpenSearch when the domain exists. It is billed by the hour and the DAG never creates it, so a normal week uses exact cosine on the stored profile vectors (the Day 10 method, an upper bound). The `name` column says which.

## The proof run (19 Dec 2026, beta; run day 2026-12-20 UTC)

The DAG ran once with `airflow dags test` in a one-off container (no scheduler), with a search domain created for it by `deploy-search` and deleted by `destroy-search`; `aws opensearch list-domain-names` was empty afterwards. 23 rows were written and the metric was 3.

| Domain | UTC (20 Dec) |
|---|---|
| `deploy-search` | 02:10:51 to 02:27:31 |
| Evaluation | about 02:29 |
| `destroy-search` | 02:29:57 to 02:45:03 |

About 35 minutes of a billed domain: about $0.02 (estimate).

| Search (41 questions, OpenSearch) | recall@1 | recall@5 | MRR |
|---|---:|---:|---:|
| this run | 0.78 | 0.98 | 0.862 |
| Day 10 baseline (exact cosine) | 0.78 | 0.98 | 0.862 |

Feature drift, 6 Oct against 1 Oct (the statistics that breached):

| Feature | Statistic | 1 Oct | 6 Oct |
|---|---|---:|---:|
| `order_count_30d` | mean / p50 / p95 | 1.18 / 1 / 2 | 1.84 / 1.5 / 3.5 |
| `days_since_last_order` | mean / p50 / p95 | 0.03 / 0 / 0 | 2.07 / 2 / 5 |
| `product_return_rate_90d` | null rate | 0.75 | 0.15 |

`avg_order_value_90d` and `return_rate_90d` stayed inside their bands.

Reading: the drift is real but expected. The features are cumulative over a history that started on 30 September, so counts, recency and coverage grow every day. Until there are more than 30 days (90 for the 90-day features), this alarm will fire for that reason.

> **At production scale**
> 1. **This build:** 5 features, two days compared, 41 questions, one alarm, run by hand or weekly on a laptop.
> 2. **At 100× volume or with a team:** hundreds of features and models, monitored continuously, with baselines from months of history and seasonality.
> 3. **Downstream:** alerts must be grouped and ranked by model impact; baselines and bands need an owner; search quality is measured on real user questions.
> 4. **Earlier decisions that would change:** a fixed 25% band, one alarm for every kind of breach, a search cluster that exists only during a check.
