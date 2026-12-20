# Here vs Amazon scale

Every stand-in and scale difference in this project, in one register. The project rebuilds a real company data platform on an AWS Free plan. "Here" figures come from this repo; "At Amazon" entries are **illustrative** unless a figure is in the repo, and still need confirming. The blocks titled "🏢 Here vs Amazon scale" in the design documents give the detail.

| # | Area | Here | At Amazon | Downstream changes | Earlier decisions that change | Where it is written |
|---:|---|---|---|---|---|---|
| 1 | Compute | Glue 5.0 Spark, G.1X x 2 on every job | EMR clusters, autoscaling and Spot | Cluster sizing, bootstrap, lost nodes, cluster cost | Same 2 workers everywhere; one run per table | ADR 0005, cost.md, system_design.md |
| 2 | Warehouse | dbt on Athena | Redshift (Serverless) with dbt | Sort and distribution keys, queues, concurrency | Athena as both builder and server of Gold | ADR 0006 |
| 3 | Query tuning | Athena query history; Spark event logs | Redshift system tables, query monitoring rules | Tuning becomes a routine with owners | Tuning only when a run looks slow | ADR 0006, numbers/p5-tuning.md |
| 4 | Orchestration | Airflow 2.10 in Docker on a laptop, SequentialExecutor | MWAA, several teams owning DAGs | Parallel tasks, deferrable waits, shared pools | Non-deferrable waits; runs started by hand | ADR 0007, numbers/p5-summary.md |
| 5 | Streaming bus | Kafka in Docker, 1 broker, 3 partitions | Kinesis or MSK, multi-AZ | Shard planning, retention, peaks | 3 partitions; no schema registry | ADR 0008, funnel.md |
| 6 | Stream processing | Flink 1.20 in Docker, HashMap state | Managed Service for Apache Flink | Autoscaling, RocksDB state, checkpoint alarms | HashMap backend; 2-minute watermark | ADR 0008, funnel.md |
| 7 | Stream trigger | A small Kafka consumer calls the Lambda | Native Kinesis (or MSK) trigger | No forwarder to run; batch size and retries are settings | The forwarder process | funnel.md section 9 |
| 8 | Data source | Synthetic generator | Real customers and real defects | Unknown failure modes; privacy law applies | Fixed-count quality thresholds | design.md, system_design.md |
| 9 | Volume and history | 7 order days (30 Sep to 6 Oct), about 11,000 orders, thousands of rows per table | Years of history, multi-TB tables (illustrative) | Partitioning and compaction decide runtime | Full Gold rebuild; daily partitions; daily cohorts | system_design.md, data_model.md |
| 10 | Performance data | About 20M orders, a one-off copy | Production volumes | Load tests on production-shaped data | Conclusions from single runs | numbers/p5-baseline.md, p5-tuning.md |
| 11 | Backfill | 1 to 6 Oct | 30 days to years | Planned, throttled jobs with their own capacity | One Glue run per table and day | runbooks.md |
| 12 | Accounts | One account for beta, gamma and prod | One account per stage (AWS Organizations) | Cross-account roles, separate limits and bills | Name prefix as the only separation | ADR 0001 |
| 13 | Promotion data | A slice of beta landing data copied to gamma | Gamma with realistic volume | Release checks find scale bugs | Count-above-zero stage check | design.md |
| 14 | Alerting | One SNS topic to one email address | Paging and on-call rotation, tickets, severities | Alert grouping, escalation, error budgets | Email as the only channel | ADR 0007, runbooks.md |
| 15 | Failures | Simulated: a drill, and stopping a run to stand in for Spot loss | Real incidents, game days | Recovery proven under load, postmortems with follow-ups | Three retries on one fixed schedule | failure-types.md, numbers/p4-recovery.md |
| 16 | Recovery numbers | Failure to green 5 min 14 s, one injected case | Recovery objectives measured over many incidents | Averages and percentiles instead of one run | Claims from one test | numbers/p4-recovery.md |
| 17 | CDC | DMS small instance, started per session, deleted after | DMS or Debezium always on, reading replicas | Lag alarms, schema registry, planned reloads | Hand-made tasks; capture only in sessions | ADR 0004 |
| 18 | Source databases | RDS free tier db.t4g.micro, no replica, public access removed | Production databases owned by service teams | Capture must not load the primary; change notices | Reading the primary directly | design.md |
| 19 | DynamoDB capture | Streams and Lambda, one-time export; 4 small tables | The same services at far higher write rates | Iterator age, concurrency limits, hot keys | Default batch settings | design.md |
| 20 | LLM models | Amazon Nova and Titan only (Claude not available on this account) | The company's approved models | Different accuracy, cost and review effort | Nova Pro for SQL; prompt tuned to it | text_to_sql.md, numbers/p3-accuracy-summary.md |
| 21 | SQL evaluation | 95-pair answer key and 12 hold-out, one author | 500 or more pairs labelled by a team (illustrative) | Confidence intervals narrow; stratified sample per PR, full set nightly | Full set on every agent PR; gate of baseline minus 1 | text_to_sql.md, cost.md |
| 22 | Search evaluation | 41 questions over 21 tables | Thousands of tables, questions from real users | Recall falls; needs hybrid search and ownership filters | Vector search only; top 5 | numbers/p3-search-eval.md |
| 23 | Metadata review | One person reviews 269 rows | Table owners review their own domains | Review queue, service levels, stale text reports | One CSV in one PR | numbers/p3-accuracy-summary.md |
| 24 | Search cluster | One t3.small OpenSearch node, created on demand and destroyed | A persistent multi-node cluster | Index upkeep, snapshots, access control, a monthly bill | Delete after use; no replica | system_design.md, cost.md |
| 25 | Features | Feature Store offline tables; online groups torn down; 2 entity types | Online and offline store at scale | Online latency, ingestion throughput, backfills | Online store removed for cost | features.md |
| 26 | Model training | scikit-learn on a few days, Glue Python shell (SageMaker training quota 0) | Training pipelines on months of data, registry, endpoints | Drift, retraining, champion against challenger | No registry and no endpoint | features.md |
| 27 | Data quality | Fixed row-count bands per table | Bands learned from history, seasonality aware | Alert volume and false alarms | critical_min and warning_max constants | dq-rules.md, system_design.md |
| 28 | Access control | IAM roles per job, masked copies for the agent | Lake Formation permissions, audits | Grants by team, access reviews | Masked copies instead of column-level grants | text_to_sql.md |
| 29 | Privacy | Synthetic PII, hashed ids | Real PII, deletion requests, retention law | Erasure through every layer and snapshot | Snapshot expiry by cost rather than by law | design.md |
| 30 | Team | One engineer with an AI assistant | A team: reviews, CODEOWNERS, on-call, PMs, analysts | Two-person review, ownership per domain | Self-merge after CI; no CODEOWNERS | README.md, ADRs |
| 31 | Cost | Free-plan credits, about $0.41 a night | Real budgets, cost allocation per team | Runtime and bytes drive cost; idle capacity matters | Flex for the nightly chain; 10-alarm, free-tier limits | cost.md |
| 32 | CI/CD | GitHub Actions free minutes, OIDC | Internal pipelines with approval gates and bake time | Automatic rollback, canaries | Prod only by a manual workflow run, no required reviewer | design.md |
| 33 | Monitoring | 7 deployed CloudWatch alarms (9 alarm metrics) and 10 custom metrics (the free tier's limits), 1 dashboard | Hundreds of alarms, dashboards per team | Alarm ownership and noise reviews | One alarm per risk class | system_design.md |
| 34 | AI monitoring | A weekly check of 5 features between two days, and recall on 41 questions | Continuous drift and quality monitoring per model, with seasonality-aware baselines | Many more alerts to triage; baselines need months of history | Fixed 25% band; one alarm for every breach | monitoring.md |
