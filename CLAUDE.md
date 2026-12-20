# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

`ecommerce-ai-data-platform` (short name `edp`): an AI-ready data platform for an e-commerce business on AWS. Changes from RDS PostgreSQL, RDS MySQL and DynamoDB are captured into an Apache Iceberg medallion lakehouse (Bronze, Silver, Gold), checked at every layer, and served to analytics, ML features, a real-time funnel and LLM apps (RAG metadata search, Text-to-SQL). Data is synthetic. One AWS account (Free plan), region `us-east-1`. See `docs/design.md` and `docs/decisions/`.

## Commands

Most code does not exist yet. Mark anything unbuilt as TODO and do not invent commands.

```bash
.venv/bin/pip install -e ".[dev]"   # Python 3.11 venv in .venv
.venv/bin/pytest -q                 # tests/ (generator, sources, hooks; all offline)
.venv/bin/pip install pyspark==3.5.4   # Glue 5.0's Spark; the Spark tests skip without it, CI fails on that skip
.venv/bin/pip install pandas==2.2.3 && .venv/bin/pip install --no-deps vendor/python/*.whl   # PyDeequ, for the Deequ tests (jars in vendor/jars)
.venv/bin/ruff check .              # rules in pyproject.toml
docker buildx build --platform linux/amd64 --target runtime -t edp-spark:$(git rev-parse --short HEAD) --load -f docker/spark/Dockerfile .   # local Spark image (Glue 5.0 versions)
docker buildx build --platform linux/amd64 --target test -t edp-spark:$(git rev-parse --short HEAD)-test --load -f docker/spark/Dockerfile . && docker run --rm -e CI=true edp-spark:$(git rev-parse --short HEAD)-test   # Spark tests in the image
.venv/bin/python -m generator --dry-run                      # 45 days, small scale -> data/generated/
.venv/bin/python -m generator --dry-run --scale tiny --days 3 --bad-data half_volume --bad-day 2

# Beta sources (need AWS credentials; endpoints and secrets are looked up at run time):
.venv/bin/python -m generator.setup_sources        # wait, create databases/tables, binlog retention, report
.venv/bin/python -m generator --write --day N      # re-simulates days 0..N-1 in memory, writes only day N
.venv/bin/python -m generator.count_sources        # row/item counts per table

.venv/bin/pip install -e ".[infra]"                                         # CDK libs (also needs Node and the cdk CLI)
(cd infra && PATH="$PWD/../.venv/bin:$PATH" cdk ls --no-notices)               # the 9 stacks (edp-<stage>-ingestion|lakehouse|orchestration), plus edp-beta-search and edp-account
(cd infra && PATH="$PWD/../.venv/bin:$PATH" cdk synth --quiet --no-notices)    # local only, needs no AWS credentials
# cdk bootstrap / import / deploy: beta only, not run yet. The order is in infra/README.md
# Search (beta, billed by the hour while it exists): stack edp-beta-search = one OpenSearch domain (infra/stacks/search.py), NOT in CD's deploy lists (a merge never creates it); create it with the deploy-search workflow (cdk deploy edp-beta-search, nothing else) and delete it with the destroy-search workflow (cdk destroy edp-beta-search, nothing else), never from the laptop.
.venv/bin/python scripts/search_index.py create|load|search "<question>" [--layer gold] [--area Returns] [--k 5]   # beta, AWS, SigV4: index table_profiles from s3 _metadata/embeddings/profiles.jsonl; the endpoint is looked up at run time
.venv/bin/pip install -e ".[app]"; .venv/bin/streamlit run app/search_app.py   # local only (localhost:8501, .streamlit/config.toml): question -> top 5 table profiles with scores (app/rag.py wraps search_index.search_hits) -> Nova Lite answer from those 5 only ("No good match" when none fits); needs the search domain up and loaded, then stop it (Ctrl-C) and run destroy-search
.venv/bin/python scripts/stage_check.py --stage beta     # runs the Bronze job, then count(*) > 0 via Athena (AWS; CI uses it in cd.yml)
.venv/bin/python scripts/build_review_sheet.py             # beta, AWS: 21 drafts from S3 -> review/metadata_review.csv (the PR merge is the approval)
.venv/bin/python scripts/apply_gold_docs.py [--check]       # offline: reviewed Gold text -> dbt/models/schema.yml (refuses empty decisions)
# glue/metadata_publish.py (job edp-beta-metadata-publish, --reviewer <name> [--validate_only true]): Silver text -> Glue Catalog, every decision -> edp_beta_metadata.review_decisions
# A Silver load drops the Glue description and most column comments (Iceberg rewrites the table), so silver_gold runs publish_metadata after the loads (beta; its failure alerts, never blocks Gold). PII is table parameters pii.<column>=<kind>.
# glue/metadata_embed.py (job edp-beta-metadata-embed [--only db.table,...] [--force true]): approved text (Silver catalog; Gold = live colour table behind the view, named by the view) -> one profile per table -> Titan V2 (config/metadata/embedding.json: 1024, cosine) -> s3 _metadata/embeddings/profiles.jsonl; re-embeds only changed fingerprints; refuses tables whose text is not complete (e.g. wiped by a Silver load)
.venv/bin/python scripts/score_enrichment.py [--round N]    # beta, AWS (Nova Lite judge): drafts vs the reviewed labels -> docs/numbers/p3-accuracy-round_N.{csv,md}; round N>=2 reads s3 _metadata/eval/round_N/ written by the enrich job (--prompt_version v2 --out_prefix _metadata/eval/round_N/ --force true)
# glue/feature_build.py (job edp-beta-feature-build [--start_date D --end_date D], America/New_York days): daily ML features per docs/features.md -> Iceberg edp_<stage>_features.customer_features_daily and product_features_daily (partitioned by feature_date, Gold bucket features/). Default range = the day after the last day written up to the latest order date ("no new day" is a success); values are rebuilt AS OF the end of each day from event timestamps, rows are frozen (a later cancellation/refund/return never changes a past day), only the range's partitions are overwritten. Deequ + plain checks and a reconciliation with order_revenue (counts_for_revenue, exact) run before any write; a critical failure writes nothing. silver_gold runs it after dbt_build (beta); its failure alerts, never blocks (feature_settled). Tests: tests/test_feature_build.py (local Spark).
# NOTE (Day 11 Task 8): the two Feature Store groups and the online store were torn down; feature_ingest is OFF in the DAG (FEATURE_INGEST = False) and cannot run without the groups. Their offline tables edp_beta_featurestore.* and files stay and feed training_set.py. The next line describes the ingest job as it was.
# glue/feature_ingest.py (job edp-beta-feature-ingest [--start_date D --end_date D] [--only_ids id,...]): daily feature rows -> SageMaker Feature Store groups edp-beta-customer-features (id customer_id String) and edp-beta-product-features (id product_id Integral); online Standard + offline Iceberg in s3://<gold>/featurestore/ (tables edp_beta_featurestore.*). Sends only days after the watermark s3://<gold>/featurestore/_state/ingest.json (written after a default run; --only_ids never moves it); per id oldest first; an id with a row on D-1 but none on D gets DeleteRecord SoftDelete at end of D. silver_gold runs it after feature_build (beta; alerts, never blocks). Details: docs/features.md "Feature Store".
# glue/training_set.py (job edp-beta-training-set [--start_date D --end_date D | --verify_run <id>], BY HAND, not in Airflow): labels (counted order in D+1..D+3, live Gold order_revenue) -> edp_beta_features.customer_labels; offline Feature Store table (latest api_invocation_time per id+event_time, AS-OF join: latest record <= end of D, a delete = no row) -> customer_training_set; leakage check before any write; run record s3://<gold>/features/_runs/<id>.json (snapshot ids + checksum), --verify_run rebuilds from them. Details: docs/features.md "Training set".
# ml/train_reorder.py (scikit-learn; time split, train 1-2 Oct / test 3 Oct; metrics.json with AUC, accuracy vs baseline, coefficients, training-set run id): run BY HAND, never in Airflow. scripts/reorder_run.py export|pipeline|glue|check <training set run id>: Athena UNLOAD of that run's snapshot -> s3://<gold>/ml/reorder/data/<id>/; SageMaker Pipeline edp-beta-reorder-pipeline (1 training step, ml.m5.large, 900 s, no endpoint/registry), fallback Glue Python shell job edp-beta-train-reorder. Details: docs/features.md "Training a model".
# Feature text: config/metadata/features.json (one description per table + one comment per column of customer_features_daily, product_features_daily, customer_labels, customer_training_set; the same text for the 2 feature groups). glue/feature_docs.py puts it back right after every write (feature_build.py, training_set.py; an Iceberg commit wipes Glue comments) keeping table parameters, never the *_featurestore tables; feature_ingest.py sets the SageMaker feature descriptions after a successful run. Details: docs/features.md "Descriptions and comments".
# Text-to-SQL safe area (Day 13, docs/text_to_sql.md): semantic/<table>.yaml for 12 Gold tables (scripts/draft_semantic.py creates missing ones, never overwrites; tests/test_semantic.py checks them offline with sqlglot). scripts/build_agent_views.py --stage beta [--dry-run|--verify]: masked Iceberg copies in edp_<stage>_agent_views (ids hashed with the SSM salt /edp/<stage>/agent/hash-salt, never printed); silver_gold runs it after dbt_build (alerts, never blocks). Role edp-<stage>-text2sql-agent (only akshay-admin, workgroup edp-<stage>-agent, 100 MB per query) and scripts/probe_agent_views.py check it.
# Text-to-SQL agent (Day 13, docs/text_to_sql.md section 8; beta, AWS + Bedrock Nova under the agent role): .venv/bin/python -m agent.ask "question" [--json]; agent/ = retrieve, prompt (prompts/text2sql_v1.txt), guard, athena, log, ask; eval/text2sql_eval.yaml = answer key, .venv/bin/python eval/gold_check.py (runs the gold SQL, writes eval/REVIEW.md), eval/pilot.py (6 questions, <= 18 Nova calls). eval/score.py [--gold-only | --rescore <run_id> (no Nova)] = execution accuracy over the whole key (<= 200 Nova Pro calls; compare.py, snapshots.py pin both SQLs; rows -> s3 gold eval_runs/<run_id>/, repo only gets eval/scores/<run_id>.md; docs/text_to_sql.md section 9). Tests are offline (fakes). agent/, eval/, prompts/text2sql* and semantic/ are not deployed (cd.yml skips them). CI job eval-gate scores the key on a PR that changes them (role edp-beta-ci-eval) and fails against eval/baseline.json (eval/gate.py; docs/text_to_sql.md "CI accuracy gate").
# Data generator: generator/ (dry-run Parquet, plus writers for RDS PostgreSQL, MySQL and DynamoDB)
# Metadata refresh (beta, Airflow): DAG metadata_refresh (weekly Mon 09:00 + manual trigger, param force_tables = list of db.table). detect_changes hashes each Silver/Gold table's Glue column list (names + types; Gold via the live colour table) against s3 _metadata/refresh/state.json; nothing new or changed -> the run stops ($0); no state file yet -> it writes the baseline and stops. Else the context and enrich jobs run with --only for just those tables, the rows of the new/changed columns go to s3 _metadata/review/pending/<date>.csv, one [INFO] alert says how many rows wait, then the state is updated (last). It NEVER publishes: review in a PR, merge, then run the publish job. silver_gold then runs embed_metadata (after dbt_build; $0 when no text changed) and reload_search_index (search_index load if the domain exists, else logs "no domain"); a failure of either alerts but never fails the run (embed_settled). Helpers: airflow/dags/edp_metadata.py (the image mounts glue/, scripts/, config/metadata under /opt/airflow/repo).
# Contract and lineage (offline, in the tests): scripts/check_contract.py checks contracts/orders.yaml against the Silver config and dbt models; scripts/lineage.py rewrites the diagram in README.md (run it after changing a config or a model).
# AI monitoring (beta, weekly DAG ai_monitoring; docs/monitoring.md): scripts/ai_monitoring.py [--dry-run] -> edp_beta_features.ai_monitoring + metric EDP/AI MonitoringBreaches -> alarm edp-beta-medium-ai-monitoring. Never creates the search domain (no domain: exact cosine).
# TODO: Glue jobs, dbt on Athena, Airflow DAG (not written yet)
```

## Architecture

Sources (RDS PostgreSQL via DMS full load + CDC; RDS MySQL via DMS; DynamoDB via Streams + Lambda) → S3 landing → config-driven Glue PySpark job (one per source config) → Bronze (Iceberg) → Glue Spark MERGE → Silver (Iceberg) → dbt on Athena + Glue → Gold (Iceberg) → Athena. Airflow (Docker) runs daily at 05:00; Step Functions, CloudWatch/EventBridge and SNS handle failures. AI layer: Nova enrichment, Titan embeddings into OpenSearch, SageMaker Feature Store, Kafka + Flink funnel, Text-to-SQL through Lake Formation masked views.

Naming (`<stage>` is `beta`, `gamma` or `prod`):
- Every AWS resource: `edp-<stage>-<component>` (hyphens), e.g. `edp-beta-ingest`.
- Buckets: `edp-<stage>-landing|bronze|silver|gold`.
- Glue databases (no hyphens): `edp_<stage>_bronze`, `edp_<stage>_silver`, `edp_<stage>_gold`, `edp_<stage>_audit`.
- Tags on every resource: `project=edp`, `stage=<stage>`, `component=<name>`.
- Gold tables: `fact_`, `dim_`, `agg_`.

Behaviors that are easy to get wrong:
- **Bronze** appends only files not yet loaded; each batch ID is recorded in `edp_<stage>_audit.batches`, so reruns load nothing twice.
- **Silver** takes the latest version per key by change time, then MERGE (insert, update, delete); the last 30 days are reprocessed.
- **Gold** is rebuilt in full by dbt on every run (into the idle colour, then the views switch); facts must stay one row per grain (`fact_orders` per order, `fact_returns` per returned item, `fact_payments` per payment).
- PII (name, email, phone, address) exists only in Silver `customers` and Gold `dim_customer`; Text-to-SQL sees masked views only.
- Business metric definitions are fixed in `docs/design.md` section 1; use them exactly.

## Stages

- **beta:** deployed and run from the laptop only.
- **gamma and prod:** only through the GitHub Actions pipeline (OIDC role, no stored keys), prod after approval.
- Stages share one account, so there is no account boundary; the naming prefix and tags are the only separation.

## Git workflow (GitHub flow)

- One short-lived branch per task, cut from `main` (for example `p1-ci-checks`). The `dev` branch is retired.
- Open a PR into `main`. CI (`tests`, `dag-check`) must pass. After merge the branch is deleted automatically.
- `main` is protected: no direct pushes and no commits on it.

## Rules

- Never deploy or run anything against gamma or prod (no stage context set to them, no resources named `edp-gamma-*` or `edp-prod-*`). Use beta only.
- Never commit or push to `main`. Work on a task branch and merge by PR (see Git workflow).
- Never print or commit secrets, access keys, tokens or anything under `~/.aws`.
- Never call a non-Amazon Bedrock model (Amazon Nova and Titan only) and never subscribe to anything in AWS Marketplace.
- Never create AWS Organizations or Control Tower (it ends the Free plan).
- Tag every resource `project`, `stage`, `component`, and name it `edp-<stage>-<component>`.
- Stop or delete hourly-billed resources (DMS, RDS) after use; say so in the final message if one is left running.
- Run `pytest -q` and `ruff check` before saying a task is done.
- SQL uses the stage database variable (e.g. `{database}`), never a hard-coded database name like `edp_beta_silver`.
- If a hook or permission blocks an action, stop and tell me why. Never retry it with a different tool to get around the block.

## Docs

`docs/design.md` (one-page design), `docs/decisions/` (ADRs; template in `0000-template.md`), `README.md` (scope and components).
