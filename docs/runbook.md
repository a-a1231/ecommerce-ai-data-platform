# Runbook: every failure mode

The catalogue of what can go wrong, by layer. The alert links point into [runbooks.md](runbooks.md) (one section per Glue alert, with the longer steps); this page covers those and everything that has no alert of its own.

**Set first:** `S=beta`, `A=496744632397`, `export AWS_REGION=us-east-1`. Athena queries use workgroup `primary`. Airflow (beta, laptop): `cd airflow && docker compose up -d`, http://localhost:8080.
**Fixes ship** by PR → merge → CD. Never by hand in the console.
**"Re-run safe"** means running it again cannot double or lose data.

Two things to know before any re-run:
- `silver_gold` is triggered by data from **all** its Bronze sources. After re-running one Bronze DAG, start it yourself: `docker exec airflow-airflow-1 airflow dags trigger silver_gold`. A full run takes about 25 to 35 minutes (seven Silver loads, one at a time).
- A DAG that is paused queues a manual run and never starts it. Check `airflow dags list`. Unpausing a scheduled DAG starts one run at once.

"Tested" names the evidence: **drill** = 19 Dec 2026 ([postmortem](incidents/2026-12-19-drill-bad-orders-file.md)); a report name is in the project's working reports; "not tested" means read from the code only.

## 1. Ingestion (landing files, Bronze)

### 1.1 Required column missing or renamed in a landing file
- **Symptom:** `[HIGH] Glue job edp-beta-bronze-load failed (permanent: no retry)`, `DataQualityError: ... not loaded: ... ColumnExists "<col>"`; `[MEDIUM]` from Airflow; alarm `edp-beta-dq-critical`.
- **Means:** the source changed shape. Nothing from this run was loaded, for any table of the source.
- **Check:** `aws s3 cp s3://edp-$S-landing-$A/_quarantine/<source>/<batch_id>/_reason.json -`
- **Fix:** get a corrected file from the source and **remove the bad original** from its landing prefix (the quarantine copy stays): `aws s3 rm s3://edp-$S-landing-$A/<key>`. A real schema change: change `config/silver/<table>.json` in a PR.
- **Re-run:** Bronze DAG, then `silver_gold`. Safe: a failed run records no file.
- **Tested:** drill (break 3); [numbers/p2-dq.md](numbers/p2-dq.md), 11 Dec.

### 1.2 Empty batch (rule 7)
- **Symptom:** as 1.1 with `RowCount > 0`.
- **Means:** new files arrived with no rows.
- **Check:** `SELECT * FROM edp_beta_bronze._dq_results WHERE outcome <> 'Passed' ORDER BY run_ts DESC LIMIT 10`
- **Fix:** ask the source to resend; remove the empty file from landing.
- **Re-run:** Bronze DAG. Safe.
- **Tested:** not tested.

### 1.3 Source stale (freshness, rule 12)
- **Symptom:** `DQ WARNING <source>.*: Freshness <= 26h` in the Glue log; no alarm and no email: see the dashboard `edp-beta-data-quality`.
- **Means:** more than 26 h since this source's last load. Expected after a pause.
- **Check:** `SELECT source, max(loaded_at) FROM edp_beta_bronze._load_history GROUP BY 1`
- **Fix:** if unexpected, check the producer (DMS task, stream Lambda, export).
- **Re-run:** not needed.
- **Tested:** seen on every load after a pause (drill).

### 1.4 No new files
- **Symptom:** run succeeds, log says `<table> / <system>: no new files`.
- **Means:** nothing to load, or the file has the wrong suffix or prefix (`config/sources/<source>.json`).
- **Check:** `aws s3 ls s3://edp-$S-landing-$A/<path>/ --recursive | tail`, against `_load_history.file_path`.
- **Re-run:** always safe (a loaded file is skipped).
- **Tested:** drill (break 2).

### 1.5 Late file
- **Symptom:** `[HIGH] ... (transient, gave up after 8 retries)` with a late-file message.
- **Means:** nothing arrived within 2 h.
- **Check / fix:** [runbooks.md](runbooks.md#retries-exhausted-late-file). Start DMS only to fix, and stop it again (billed by the hour).
- **Re-run:** `scripts/restart.sh $S bronze_<source>`. Safe.
- **Tested:** classifier unit tests only.

### 1.6 Bronze load died between the append and the history write
- **Symptom:** a failed run; rows are in Bronze, the file is not in `_load_history`.
- **Means:** the crash window. The next run finds the file's tag in the Iceberg snapshot and records it without appending again.
- **Check:** next run's log: `already in Bronze (crash after the append)`.
- **Re-run:** safe.
- **Tested:** unit/Spark tests (PR #39). Do not repair by hand.

### 1.7 Bad rows already in Bronze
- **Symptom:** Silver fails the same rule on every run (2.1).
- **Means:** Bronze is append-only and Silver re-reads the last 30 days of changes plus everything new, so a bad row comes back each run.
- **Fix:** send a newer change for the same key **through the source** (a corrected row, or a delete `Op=D`). Silver keeps the latest version per key. Replacing the landing file is not enough.
- **Re-run:** Bronze DAG, then `silver_gold`.
- **Tested:** drill (break 1).

### 1.8 SLA miss
- **Symptom:** log `SLA <source>: ... LATE`; `_load_runs.on_time = false`. No alert.
- **Check:** `SELECT source, finished_at, on_time FROM edp_beta_bronze._load_runs ORDER BY finished_at DESC LIMIT 10`
- **Fix:** find the slow step (Glue run time, pool queue).
- **Tested:** not tested.

## 2. Silver

### 2.1 Critical DQ rule before the MERGE (rules 1, 2, 3, 4 >5%, 5, 8)
- **Symptom:** `[HIGH] Glue job edp-beta-silver-load failed (permanent: no retry)` with `DataQualityError: <table> batch not merged: <rule>`; `[MEDIUM]` Airflow `silver_gold.silver_<table>`; alarm `edp-beta-dq-critical`; `dbt_build` is `upstream_failed`.
- **Means:** nothing was merged. Silver and Gold keep the last good numbers. Other Silver tables still load.
- **Check:** `SELECT run_ts, "table", rule, detail FROM edp_beta_silver._dq_results WHERE outcome <> 'Passed' ORDER BY run_ts DESC LIMIT 10` and `SELECT * FROM edp_beta_silver._quarantine ORDER BY quarantined_at DESC LIMIT 20`
- **Fix:** see 1.7. A wrong rule: change `config/silver/<table>.json` in a PR; never skip it.
- **Re-run:** `scripts/restart.sh beta silver_gold <table>`, or trigger `silver_gold`. Safe: MERGE on the key.
- **Tested:** drill (break 1); [numbers/p2-dq.md](numbers/p2-dq.md).

| Rule | What it catches | Level |
|---|---|---|
| 1 | key null or repeated (before and after the MERGE) | critical |
| 2 | required column null | critical |
| 3 | negative money or quantity (not on delete rows) | critical |
| 4 | invalid share > 1% / > 5% | warning / critical |
| 5 | value outside the allowed list | critical |
| 8 | orders status null (unknown code) | critical |
| 9 | blank customer_id | warning |
| 10 | orphan items, payments, statuses (dbt) | warning |
| 11 | rows per day outside the band | warning / critical |

**Note on rule 3:** `IsNonNegative` looks at every row that will be written (not deletes), so one negative amount stops the batch. (Until the 19 Dec drill it looked only at valid rows and could never fire.) The rows are in `edp_beta_silver._quarantine`.

### 2.2 Critical table check after the MERGE (rule 1 on the table, rule 11)
- **Symptom:** `... merged, but the table fails: ...; rolled back to snapshot <id>`.
- **Means:** the job rolled the table back itself. If the message says `ROLLBACK ... FAILED`, the bad MERGE is still there.
- **Check:** `SELECT committed_at, snapshot_id, operation FROM edp_beta_silver."<table>$snapshots" ORDER BY committed_at DESC LIMIT 5`
- **Fix:** fix the source data. After a failed rollback only: run Spark `CALL glue.system.rollback_to_snapshot('edp_beta_silver.<table>', <id>)`.
- **Re-run:** `silver_gold <table>`.
- **Tested:** Spark tests (PR #39); not drilled on beta.

### 2.3 Warnings
- **Symptom:** `DQ WARNING` in the log and on the dashboard (no alarm).
- **Means:** published anyway. Rows per day outside the band, blank customer_id, invalid share over 1%.
- **Check:** `_dq_results` as in 2.1; Gold `dq_daily`.
- **Fix:** tell the source owner. A half day is judged only once a later day exists ([numbers/p2-dq.md](numbers/p2-dq.md)).
- **Tested:** drill (NotBlank customer_id).

### 2.4 Rows without a usable key
- **Symptom:** `rejects` > 0 in `_silver_runs`. No alert.
- **Check:** `SELECT reason, count(*) FROM edp_beta_silver._rejects GROUP BY 1`
- **Fix:** fix at the source and resend.
- **Tested:** unit tests.

### 2.5 MERGE or job error
- **Symptom:** `[HIGH]` with `AnalysisException`, out of memory, or unknown.
- **Check / fix:** [schema change](runbooks.md#glue-failed-schema-change), [unknown](runbooks.md#glue-failed-unknown). Log link is in the alert.
- **Re-run:** safe; `_silver_runs` records `failed`, so the next run reads the same window.
- **Tested:** not drilled.

### 2.6 A past day must be rebuilt (backfill)
- **Fix:** Airflow DAG `backfill_silver` with `start_date`, `end_date`, `tables`. It never overwrites a newer change and does not move the nightly read start. Gold is rebuilt once at the end.
- **Re-run:** safe. Do not run it during the nightly load (6.3).
- **Tested:** PR #40.

### 2.7 A deleted row comes back
- **Means:** fixed bugs (same-time tie, PR #23; read window, PR #41). If seen again it is a regression.
- **Check:** compare the key's rows in Bronze (`_op`, `_change_ts`, `_seq`) with Silver.
- **Tested:** regression tests.

## 3. Gold (dbt)

### 3.1 dbt build or test failure
- **Symptom:** `[MEDIUM]` Airflow `silver_gold.dbt_build`; alarm `edp-beta-dq-critical`.
- **Means:** the idle colour failed; the views stay on the last good colour.
- **Check:** `.venv/bin/python dbt/gold_colour.py live`; the task log's `Failure in test <name>`.
- **Fix:** [runbooks.md](runbooks.md#glue-failed-dbt-test).
- **Re-run:** `scripts/restart.sh beta silver_gold`. Safe.
- **Tested:** forced failure (`gold_fail_probe`, PR #39).

### 3.2 View switch failed
- **Symptom:** `gold switch FAILED` in the `dbt_build` log.
- **Means:** the build passed; some views may point to the new colour and some to the old.
- **Fix:** run the build again; the switch repoints every view.
- **Tested:** not tested.

### 3.3 dbt warnings
- **Symptom:** `WARN=` in the log (orphans, funnel stage order). No alarm; the dashboard shows it.
- **Fix:** usually the other side arrives a run later. Persisting for two runs: check the source.
- **Tested:** seen on 11 and 18 Dec.

### 3.4 Upstream failed, Gold not rebuilt
- **Symptom:** `dbt_build`, features and agent views `upstream_failed`.
- **Means:** one Silver load failed. Gold is as of the last good build.
- **Fix:** fix that load (section 2).
- **Tested:** drill (break 1).

## 4. Streaming (Kafka, Flink, Lambda, DynamoDB)

### 4.1 Kafka or Flink not running
- **Symptom:** `scripts/funnel_monitor.py --once` exits 1 (`cannot be read`, state not RUNNING). **No alarm:** missing data is not breaching.
- **Check:** `docker ps | grep edp-local`; Flink UI http://localhost:8081.
- **Fix:** `scripts/flink_up.sh`, resubmit from the last savepoint ([funnel.md](funnel.md)).
- **Re-run:** safe from a savepoint or checkpoint (exactly-once sinks).
- **Tested:** savepoint stop and restart, 18 Dec ([numbers/p5-parallel-run.md](numbers/p5-parallel-run.md)).

### 4.2 Lag grows, checkpoint fails, job restarts
- **Symptom:** monitor WARN lines.
- **Fix:** wait one checkpoint; if checkpoints stay failed, check the AWS session (4.3) and disk.
- **Tested:** TaskManager killed, 18 Dec: 0 duplicates, 0 missing.

### 4.3 Flink's AWS session expired
- **Symptom:** Bronze `funnel_events` stops growing; `ExpiredToken` in the TaskManager log.
- **Fix:** `aws login`, then `scripts/flink_up.sh`.
- **Tested:** expiry seen 18 Dec (day12 bronze report).

### 4.4 Funnel alarm `edp-beta-mobile-checkout-to-order`
- **Means:** mobile order/checkout ratio under 0.40 for 2 minutes. Low volume makes it noisy; a full outage never fires it.
- **Check:** the newest items in DynamoDB `edp-beta-funnel-live`; `scripts/funnel_monitor.py --once`.
- **Fix:** a real drop: tell the mobile team. Pipeline fault: 4.1, 4.2.
- **Tested:** 18 Dec (day12 monitor/alarm report).

### 4.5 Very late events dropped
- **Symptom:** stream and batch funnel differ in `funnel_reconcile.py`.
- **Means:** events later than the 2-minute watermark are left out of windows; Bronze keeps them.
- **Fix:** use the batch numbers for the day.
- **Tested:** 18 Dec, second parallel run.

### 4.6 DynamoDB stream Lambda errors
- **Symptom:** `[MEDIUM]` alarm `edp-beta-medium-ddb-stream-errors`.
- **Check:** CloudWatch logs `/aws/lambda/edp-beta-ddb-stream-to-landing`.
- **Fix:** fix in a PR. It retries the batch without limit, so later changes wait behind it, and the stream keeps records for 24 h.
- **Re-run:** automatic; duplicates are removed in Silver by key.
- **Tested:** not tested.

## 5. Features and models

### 5.1 `feature_build` fails a check
- **Symptom:** `FeatureCheckError` in the job log; `[HIGH]` and `[MEDIUM]`. Gold is unaffected.
- **Means:** nothing was written.
- **Fix:** read the listed failures (reconciliation with `order_revenue` must be exact).
- **Re-run:** safe; default range is the days not yet written; rows are frozen.
- **Tested:** Spark tests.

### 5.2 Feature Store ingest
- **Means:** off since 16 Dec (online groups torn down). `IngestError` can only appear if it is switched on again.
- **Tested:** not applicable.

### 5.3 Training set or model
- **Symptom:** `TrainingSetError` (no snapshot, leakage check, checksum differs on `--verify_run`).
- **Fix:** a leakage failure stops the write: fix the join, never the check. SageMaker training quota is 0 on beta: use the Glue fallback (`scripts/reorder_run.py glue <run id>`).
- **Re-run:** safe; run by hand, never in Airflow.
- **Tested:** 16 Dec (day11 reports).

## 6. Orchestration

### 6.1 Airflow task failed after retries
- **Symptom:** `[MEDIUM] Airflow task failed after retries: <dag>.<task>`.
- **Check:** task log; a Glue task also has a Step Functions execution in `edp-beta-glue-run`.
- **Fix:** by the error. Glue tasks have no Airflow retries (the state machine retries); others retry once after 5 minutes.
- **Re-run:** `scripts/restart.sh beta <dag> [table]`.
- **Tested:** drill (breaks 1, 3, 4).

### 6.2 Transient Glue failure
- **Symptom:** none if a retry works: 3 retries after 2, 4, 8 minutes. After that `[HIGH] ... gave up after 3 retries`.
- **Check / fix:** [throttling](runbooks.md#retries-exhausted-throttling), [capacity](runbooks.md#retries-exhausted-lost-capacity), [timeout](runbooks.md#retries-exhausted-timeout), [stopped](runbooks.md#retries-exhausted-stopped), [concurrent modification](runbooks.md#retries-exhausted-concurrent-modification).
- **Tested:** stopped run, 5 min 14 s to green ([numbers/p4-recovery.md](numbers/p4-recovery.md)).

### 6.3 `ConcurrentRunsExceededException`
- **Means:** one run per job (Silver: 4). A backfill or manual run holds it.
- **Fix:** [runbooks.md](runbooks.md#retries-exhausted-concurrent-runs).
- **Tested:** seen 11 Dec ([numbers/p2-dq.md](numbers/p2-dq.md)).

### 6.4 Laptop sign-in expired (Airflow)
- **Symptom:** tasks fail with `ExpiredToken`; the alert may fail to send for the same reason (`alert not sent to` in the log).
- **Fix:** `aws login`; `cd airflow && docker compose restart`.
- **Tested:** not drilled.

### 6.5 DAG missing, paused or not triggered
- **Symptom:** nothing runs, no failure. `edp-beta-high-silver-orders-stale` after 26 h is the only alert.
- **Check:** `docker exec airflow-airflow-1 airflow dags list` and `list-import-errors`.
- **Fix:** unpause; trigger `silver_gold` by hand (see top). A bad `config/sources/*.json` hides only its own DAG.
- **Tested:** drill (manual trigger needed).

### 6.6 Disk full
- [runbooks.md](runbooks.md#glue-failed-no-space). `docker system prune` removes only unused images and containers; never `down -v`.
- **Tested:** not tested.

### 6.7 Iceberg maintenance failed
- **Symptom:** `[MEDIUM]` for DAG `iceberg_maintenance`; small files build up, queries slow.
- **Fix:** read the job log; run the job again (`--only <table>`). Safe.
- **Tested:** PRs #50, #51.

### 6.8 Job cost or runtime jump
- **Symptom:** `[MEDIUM]` `edp-beta-medium-job-dpu-ratio`.
- **Check:** `aws glue get-job-runs --job-name <job> --max-results 8 --query 'JobRuns[].[ExecutionTime,DPUSeconds,JobRunState]' --output text`
- **Fix:** bigger input (backfill, full reload) is expected; otherwise find the change.
- **Tested:** not drilled.

### 6.9 AI monitoring alarm `edp-beta-medium-ai-monitoring`
- **Symptom:** `[MEDIUM]` alarm; metric `EDP/AI MonitoringBreaches` above 0.
- **Means:** a feature moved outside its band, or table search recall@5 is below 0.90 ([monitoring.md](monitoring.md)). **With little history, feature drift is expected:** the features are cumulative from 30 September, so counts, recency and coverage grow every day until there are more than 30 days (90 for the 90-day features). It was in ALARM for that reason at the teardown.
- **Check:** `SELECT kind, name, stat, value, baseline, detail FROM edp_beta_features.ai_monitoring WHERE breach ORDER BY kind, name` (newest run). `kind = 'search'` is the one that matters now; `kind = 'feature'` with growing counts is the history effect.
- **Fix:** history effect: nothing. Low recall: check the table profiles (`embed_metadata`, 7.2). A real shift in a feature: find the source change.
- **Quiet it:** `aws cloudwatch disable-alarm-actions --alarm-names edp-beta-medium-ai-monitoring` (no more email; `enable-alarm-actions` turns it back on). Or keep the DAG `ai_monitoring` paused: no new data, and the alarm returns to OK after a day.
- **Tested:** the proof run of 19 Dec ([monitoring.md](monitoring.md)).

## 7. Metadata and search

### 7.1 `publish_metadata` failed
- **Means:** never blocks Gold. Silver table descriptions may be missing after the load.
- **Fix:** run the job `edp-beta-metadata-publish --reviewer <name>`; `--validate_only true` first. A sheet error lists every problem.
- **Tested:** PR #58.

### 7.2 `embed_metadata` or `reload_search_index` failed
- **Symptom:** `[MEDIUM]`; the run still succeeds. `not approved text yet, missing: ...` means a table's text is incomplete: publish first.
- **Re-run:** safe; unchanged text is skipped.
- **Tested:** not drilled.

### 7.3 `metadata_refresh` failed or drafts wait
- **Symptom:** `[INFO] N metadata row(s) wait for review`, or `[MEDIUM]`.
- **Means:** nothing is ever published by it. A failed table keeps its old hash and is retried.
- **Fix:** review the CSV in a PR, merge, run the publish job.
- **Tested:** 15 Dec (PR #68).

### 7.4 Search domain
- **Symptom:** app or `search_index.py` cannot connect; DAG logs `no domain` (normal).
- **Fix:** create with the `deploy-search` workflow, load, and delete with `destroy-search` when done (billed by the hour).
- **Tested:** 15 Dec.

## 8. Text-to-SQL

### 8.1 Guard refusal
- **Symptom:** answer says it cannot run; agent log `status=rejected`, `guard_reason`.
- **Means:** not one SELECT, a comment, or a table outside the agent views. One retry, then a clean failure. Working as designed.
- **Check:** agent log table (docs/text_to_sql.md). Never widen the guard to make a question pass.
- **Tested:** `tests/test_guard.py`.

### 8.2 Query timeout or scan limit
- **Symptom:** `stopped after 30s`, or a bytes-scanned error (workgroup cap 100 MB).
- **Fix:** add a date filter or an aggregate table.
- **Tested:** unit tests.

### 8.3 Model call failed or bad reply
- **Symptom:** `the model call failed` or not JSON; status `failed`.
- **Fix:** ask again; check Bedrock throttling. Only Amazon Nova models.
- **Tested:** unit tests.

### 8.4 Stale or missing agent views
- **Symptom:** `[MEDIUM]` `build_agent_views`; answers show old numbers.
- **Fix:** `.venv/bin/python scripts/build_agent_views.py --stage beta`, then `--verify`; `scripts/probe_agent_views.py`.
- **Re-run:** safe (full rebuild).
- **Tested:** 18 Dec (day13 reports).

## 9. CI/CD

### 9.1 A CI check fails
- **Checks:** tests, dag-check, docker-build, cdk-synth, dbt (`gh pr checks <n>`, `gh run view <id> --log-failed`). The branch must be up to date with main.
- **Fix:** on the branch. Never `--admin`.
- **Tested:** routine (PR #93).

### 9.2 Accuracy gate (`eval-gate`) fails
- **Means:** the PR scores below the baseline by more than the margins in `eval/gate.py` (baseline minus 4 correct pairs, or a drop of 3 in one category), or did not score every pair.
- **Check:** the job summary (regressed ids). Nova varies between runs: see [text_to_sql.md](text_to_sql.md).
- **Fix:** fix the change; move the baseline only with `eval/gate.py --write-baseline`.
- **Tested:** bad change failed, harmless passed (19 Dec, PRs #104, #105).

### 9.3 CD stage check fails (beta or gamma)
- **Means:** the deploy happened and the check after it failed; later stages do not run.
- **Check:** `gh run view <id> --log-failed`; the Bronze job log.
- **Fix:** revert the commit with a PR; CD deploys the revert.
- **Tested:** not drilled.

### 9.4 Rollback by workflow dispatch
- **Warning:** a manual run of `cd` with a `ref` also runs **deploy-prod** (`deploy-prod` runs on every manual run). Prefer a revert PR unless you mean to deploy that ref to prod.
- **Tested:** not tested (read from `cd.yml`).

## 10. Alerts

### 10.1 An alarm fired but no email
- **Check:** `aws sns list-subscriptions-by-topic --topic-arn arn:aws:sns:us-east-1:$A:edp-$S-alerts` (a pending or deleted subscription gets nothing); `aws cloudwatch describe-alarm-history --alarm-name <name> --history-item-type Action`; CloudWatch metric `AWS/SNS NumberOfNotificationsDelivered`; the spam folder.
- **Fix:** subscription and topic policy are CDK (`EDP_ALERT_EMAIL` must be set at deploy, or a beta deploy removes the subscription). Confirm the mail AWS sends.
- **Tested:** real incident, PR #95.

### 10.2 Alarm list
`dq-critical` (email), `high-silver-orders-stale`, `medium-ddb-stream-errors`, `medium-ai-monitoring`, `dms-task-failed` (rule), `medium-job-dpu-ratio`, `mobile-checkout-to-order`, plus the `load-failed` rule for any Glue job.

## 11. Cost

### 11.1 Something billed by the hour was left on
- **Check:** `aws rds describe-db-instances --query 'DBInstances[].[DBInstanceIdentifier,DBInstanceStatus]' --output text`; `aws dms describe-replication-instances`; `aws opensearch list-domain-names`; `aws ec2 describe-instances --filters Name=instance-state-name,Values=running`; `aws sagemaker list-endpoints`
- **Fix:** delete it ([restart.md](restart.md) section 9 has the commands); a stopped RDS instance still bills storage.
- **Tested:** shutdown check after each session.

### 11.2 RDS restarts itself after 7 days stopped
- **Means:** AWS starts a stopped instance after 7 days. No alert.
- **Fix:** stop it again. Put the date in a calendar (stop time + 7 days).
- **Tested:** not observed yet.

### 11.3 Public IPv4 charge on stopped RDS
- **Means:** a publicly accessible instance keeps its address, billed while stopped.
- **Check:** `aws ec2 describe-addresses`
- **Fix:** public access off (done 18 Dec; do not turn it back on).
- **Tested:** real incident, 18 Dec.

## 12. Access

### 12.1 AccessDenied
- **Symptom:** `[HIGH] ... (permanent: no retry)` with `AccessDenied` or `Insufficient Lake Formation permission`. No retries.
- **It can look like something else:** a denied `s3:GetObject` on a landing file reaches the Bronze job as `AnalysisException: [PATH_NOT_FOUND] Path does not exist`. The classifier lists the path: if it exists, the alert is `access_denied` and links [this section](runbooks.md#glue-failed-access-denied); if not, it is `unknown`. (In the drill, before this fix, it said `schema_change`.)
- **Check:** the action and resource in the message; `aws iam get-role-policy --role-name <role> --policy-name <name>`; drift: `aws cloudformation detect-stack-drift --stack-name edp-beta-lakehouse`.
- **Fix:** in CDK, by PR. For a hand edit, restore the CDK document and prove `IN_SYNC`.
- **Re-run:** `scripts/restart.sh`. Safe: the failed load recorded nothing.
- **Tested:** drill (break 4): no retry, alert at once; policy restored and re-run succeeded.

### 12.2 Role session expired
- **Symptom:** `ExpiredToken` mid-run of the agent, Flink or eval (chained roles last 1 h at most).
- **Fix:** start again with a fresh session; `aws login` on the laptop.
- **Tested:** see 4.3.

### 12.3 Known drift: tags on edp-beta-lakehouse
- **Symptom:** `detect-stack-drift` says `DRIFTED`: `edp-beta-glue-role`, the `edp-beta-bronze-load` job and the Bronze bucket. Checked 19 Dec 2026.
- **Means:** only tags differ (the role lacks `project`, `stage`, `component`; the role drifted between 11 Dec and the drill, the cause is not known). No policy difference.
- **Fix:** none yet (known item). Fix it in CDK by PR, never by hand.
- **Tested:** seen in the drill's drift check.
