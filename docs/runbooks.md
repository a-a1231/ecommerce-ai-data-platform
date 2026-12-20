# Runbooks

For the person holding the pager. Every `[HIGH]` Glue alert links to one section here; the anchor is in the alert (`lambdas/classify_failure.py`). Which failures retry by themselves and which do not: `docs/failure-types.md`. Every failure mode by layer, alert or not: [runbook.md](runbook.md).

**Every section starts with the stage line** (`S=beta`, or `gamma`/`prod`): the commands use it.
**How a fix ships:** PR → merge → CD (about 12 minutes; watch the Actions run go green). Nothing is deployed from a laptop and nothing is changed by hand in the console. Restart only after CD is green.
**Restart after a fix, always the same one command:** `scripts/restart.sh $S <what failed> [table]`. Add `--dry-run` to see what it would run.

| What failed | Restart |
|---|---|
| a Bronze load, DAG `bronze_<source>` | `scripts/restart.sh beta bronze_orders` |
| a Silver table or the Gold build, DAG `silver_gold` | `scripts/restart.sh beta silver_gold orders` (that table, then everything after it) or `... silver_gold` (all failed tasks) |
| a Glue job outside Airflow | `scripts/restart.sh $S bronze-load orders` or `silver-load orders` (starts the retry state machine) |

Where to look: **Step Functions** console → state machine `edp-<stage>-glue-run` → the failed execution (its graph shows the step and the error). **Glue** console → ETL jobs → the job → Runs. The alert has the log link. Airflow (beta): http://localhost:8080.
Last runs of a job: `aws glue get-job-runs --job-name edp-$S-bronze-load --max-results 5 --query 'JobRuns[].[JobRunState,StartedOn,ErrorMessage]' --output text`

---

<a id="glue-failed-schema-change"></a>
## Schema change or missing column
**Set the stage first:** `S=beta` (or `gamma` / `prod`)

**Alert means:** a Glue run failed with `AnalysisException: cannot resolve ...` or `Column ... not found`. The source changed shape (a column was renamed, dropped or retyped). A rerun reads the same file, so it will fail again.

**Who is affected / who to tell:** dashboards and Gold show data as of the last good run (the alert says when: "last good run"). Tell the source owner now; post in the team channel if it is not fixed by 9 a.m.

**Check:**
1. Console: CloudWatch → Log groups → `/aws-glue/jobs/error` → the run id from the alert. Find the line `cannot resolve '<column>'`.
2. Compare with Bronze: Athena console → Query editor → workgroup `primary` → database `edp_<stage>_bronze` → run `DESCRIBE <table>`. New source columns are added to Bronze by the job itself; a column that is gone from Bronze is the problem.
3. Compare with the config that asks for it: `config/silver/<table>.json` (Silver) or `config/sources/<source>.json` (Bronze).

**Fix, by cause:**
- *Column renamed in the source:* in `config/silver/<table>.json` change the column name (keep the Silver name with `renames`), and the same in any dbt model that reads it.
- *Column dropped from the source:* remove it from `columns` in the Silver config, and from every dbt model and test that uses it. If it is a key, stop: a person must decide.
- *Type changed:* change `type` in the Silver config; check the new values first: Athena console → Query editor → workgroup `primary` → `SELECT DISTINCT <column> FROM edp_<stage>_bronze.<table>`.
- *One bad file:* move it out of landing (`aws s3 mv s3://edp-$S-landing-496744632397/<key> s3://edp-$S-landing-496744632397/_quarantine/<key>`), and tell the source owner.
- Then: open a PR with the config change and merge it. CD uploads the config; wait for the Actions run to go green before you restart.

**Restart:** `scripts/restart.sh $S silver_gold <table>` for a Silver failure, `scripts/restart.sh $S bronze_<source>` for a Bronze one. Check the new run is green in Airflow before you go back to bed.

---

<a id="glue-failed-data-quality"></a>
## Critical data quality failure
**Set the stage first:** `S=beta` (or `gamma` / `prod`)

**Alert means:** a critical rule failed (for example a half-volume file, duplicate ids, empty keys). Bronze did not load the batch, or Silver rolled the table back to the snapshot before the MERGE. Nothing bad reached Gold.

**Who is affected / who to tell:** dashboards and Gold show data as of the last good run (the alert says when: "last good run"). Tell the source owner now; post in the team channel if it is not fixed by 9 a.m.

**Check:** Athena console → Query editor → workgroup `primary` → run `SELECT run_ts, rule, detail FROM edp_<stage>_<layer>._dq_results WHERE outcome <> 'Passed' ORDER BY run_ts DESC LIMIT 10` where layer is `bronze` or `silver`. Offending rows are in `edp_<stage>_silver._quarantine`.

**Fix, by cause:**
- *File is short or wrong (volume rule):* the source is the problem. Ask the owner to resend; do not lower the threshold at 2 a.m.
- *Duplicate or empty keys:* find them in `_quarantine`, fix at the source, reland the file.
- *The rule is wrong (a real change in the business):* change `config/dq/` or the `dq` block of the Silver config in a PR; do not skip the rule.
- A run that failed after a MERGE needs no cleanup: the rollback already happened (the error says `rolled back to snapshot ...`).

**Restart:** after the data is fixed, `scripts/restart.sh $S bronze_<source>` (or `silver_gold <table>`).

---

<a id="glue-failed-access-denied"></a>
## AccessDenied
**Set the stage first:** `S=beta` (or `gamma` / `prod`)

**Alert means:** the job's role lacks a permission or a Lake Formation grant. Retrying cannot help.
The error may not say so: a denied S3 read reaches Spark as `[PATH_NOT_FOUND] Path does not exist`. The classifier lists that path, and if it exists you get this section (`class: ... PATH_NOT_FOUND, but the path exists`).

**Who is affected / who to tell:** dashboards and Gold show data as of the last good run (the alert says when: "last good run"). Tell the source owner now; post in the team channel if it is not fixed by 9 a.m.

**Check:** the error names the action and resource (`AccessDeniedException ... not authorized to perform ... on ...`). Console: IAM → Roles → the role in the message (`edp-<stage>-glue-role` or `-silver-role`); Lake Formation → Permissions for `Insufficient Lake Formation permission`.

**Fix:** the permission must be in CDK, never added by hand (`infra/stacks/lakehouse.py`). Add it, open a PR, merge; CD applies it (wait for the Actions run to go green). No console grants.
*Lake Formation:* the grant for the database or table named in the message goes in CDK too (same PR → merge → CD path). To see what the role has now: Lake Formation console → Permissions → Data permissions → filter by the role.

**Restart:** `scripts/restart.sh $S <what failed> [table]`.

---

<a id="glue-failed-expired-token"></a>
## ExpiredToken
**Set the stage first:** `S=beta` (or `gamma` / `prod`)

**Alert means:** a sign-in or session expired. On beta this is almost always your laptop sign-in (Airflow reads `~/.aws`); on gamma and prod it should not happen (OIDC), so treat it as a bug.

**Who is affected / who to tell:** dashboards and Gold show data as of the last good run (the alert says when: "last good run"). Tell the source owner now; post in the team channel if it is not fixed by 9 a.m.

**Check:** `aws sts get-caller-identity` (fails with `ExpiredToken` if your sign-in is dead).

**Fix:** sign in again: `aws login`. Airflow picks the new session up from `~/.aws` by itself; if tasks still fail, `cd airflow && docker compose restart`.

**Restart:** `scripts/restart.sh $S <what failed> [table]`.

---

<a id="glue-failed-no-space"></a>
## No space left on device
**Set the stage first:** `S=beta` (or `gamma` / `prod`)

**Alert means:** a disk is full. Either a Glue worker (a huge shuffle) or, on beta, the Airflow host.

**Who is affected / who to tell:** dashboards and Gold show data as of the last good run (the alert says when: "last good run"). Tell the source owner now; post in the team channel if it is not fixed by 9 a.m.

**Check:** Glue: the error line in `/aws-glue/jobs/error`. Airflow host: `df -h /` and `docker system df`.

**Fix:** Airflow host: `docker system prune` (stopped containers and unused images only), free disk, then `cd airflow && docker compose up -d`. Glue: the job needs more workers or a smaller batch: change `number_of_workers` in `infra/stacks/lakehouse.py`, or split the landing files; PR → merge → CD.

**Restart:** `scripts/restart.sh $S <what failed> [table]`.

---

<a id="glue-failed-dbt-test"></a>
## dbt test failure (Gold build)
**Set the stage first:** `S=beta` (or `gamma` / `prod`)

**Alert means:** `dbt build` failed (`Failure in test ...`), reaching you as the Airflow `[MEDIUM]` message for task `dbt_build`. Gold is safe: the build ran in the idle colour and the views stayed on the last good build.

**Who is affected / who to tell:** dashboards and Gold show data as of the last good run (the alert says when: "last good run"). Tell the source owner now; post in the team channel if it is not fixed by 9 a.m.

**Check:** which colour is live: `.venv/bin/python dbt/gold_colour.py live`. Airflow → DAG `silver_gold` → `dbt_build` → Log: the `Failure in test <name>` line and the `Done. PASS= WARN= ERROR=` line.

**Fix, by cause:** the test is right and the data is wrong: fix upstream (see the Critical data quality section). The model is wrong: fix it, PR, merge. The test is wrong: change the test in a PR with a reason; never delete it.

**Restart:** `scripts/restart.sh beta silver_gold` (clears the failed `dbt_build` and rebuilds Gold; the views switch only if every test passes).

---

<a id="glue-failed-unknown"></a>
## Unknown error
**Set the stage first:** `S=beta` (or `gamma` / `prod`)

**Alert means:** the classifier did not recognise the error, so it did not retry (unknown is treated as permanent).

**Who is affected / who to tell:** dashboards and Gold show data as of the last good run (the alert says when: "last good run"). Tell the source owner now; post in the team channel if it is not fixed by 9 a.m.

**Check:** read the `error:` line in the alert, then the full log (link in the alert). Last runs: the `get-job-runs` command at the top.

**Fix:** if it is one of the failure types in this file, follow that section. If it is new: fix the cause, then add it to `docs/failure-types.md`, `lambdas/classify_failure.py` and a test, so the next one is classified (and, if transient, retried).

**Restart:** `scripts/restart.sh $S <what failed> [table]`.

---

<a id="retries-exhausted-concurrent-runs"></a>
## Concurrent runs (retries used up)
**Set the stage first:** `S=beta` (or `gamma` / `prod`)

**Alert means:** `ConcurrentRunsExceededException` for 3 retries: another run of the same Glue job kept running (Glue allows one at a time per job).

**Who is affected / who to tell:** dashboards and Gold show data as of the last good run (the alert says when: "last good run"). Tell the source owner now; post in the team channel if it is not fixed by 9 a.m.

**Check:** `aws glue get-job-runs --job-name edp-$S-silver-load --max-results 5 --query 'JobRuns[].[JobRunState,StartedOn]' --output text` and Airflow: is another DAG (a backfill, a manual run) holding the job?

**Fix:** wait for the other run to end, or stop it if it is stuck: `aws glue batch-stop-job-run --job-name edp-$S-silver-load --job-run-ids <id>`. Do not start backfills during the nightly load.

**Restart:** `scripts/restart.sh $S <what failed> [table]`.

---

<a id="retries-exhausted-throttling"></a>
## Throttling (retries used up)
**Set the stage first:** `S=beta` (or `gamma` / `prod`)

**Alert means:** AWS answered `ThrottlingException` / `Rate exceeded` for 3 retries: too many calls at once, for longer than 14 minutes.

**Who is affected / who to tell:** dashboards and Gold show data as of the last good run (the alert says when: "last good run"). Tell the source owner now; post in the team channel if it is not fixed by 9 a.m.

**Check:** which service the error names; CloudWatch → Service Quotas for it. `aws service-quotas list-service-quotas --service-code <service>`.

**Fix:** find what else is running (a backfill? a dbt build?) and stop it; if it is steady, raise the quota or spread the schedules (`config/sources/*.json` `schedule`).

**Restart:** `scripts/restart.sh $S <what failed> [table]`.

---

<a id="retries-exhausted-concurrent-modification"></a>
## Lake Formation / Glue concurrent modification (retries used up)
**Set the stage first:** `S=beta` (or `gamma` / `prod`)

**Alert means:** `ConcurrentModificationException` for 3 retries: two writers kept changing the same catalog object (table, partition or LF grant).

**Who is affected / who to tell:** dashboards and Gold show data as of the last good run (the alert says when: "last good run"). Tell the source owner now; post in the team channel if it is not fixed by 9 a.m.

**Check:** CloudTrail → Event history → filter `Glue` write events on the table named in the log, or Airflow: two DAGs touching one table at the same time.

**Fix:** stop the second writer (a manual `ALTER TABLE`, an Athena `OPTIMIZE`, a CD run applying a change at the same time: check the Actions tab). Then rerun.

**Restart:** `scripts/restart.sh $S <what failed> [table]`.

---

<a id="retries-exhausted-late-file"></a>
## Late file (2 hours passed)
**Set the stage first:** `S=beta` (or `gamma` / `prod`)

**Alert means:** the expected landing file did not arrive within 2 hours of its time (checked every 15 minutes). It is now someone's problem.

**Who is affected / who to tell:** dashboards and Gold show data as of the last good run (the alert says when: "last good run"). Tell the source owner now; post in the team channel if it is not fixed by 9 a.m.

**Check:** `aws s3 ls s3://edp-$S-landing-496744632397/<path of the source>/ --recursive | tail -5` (the path is in `config/sources/<source>.json`, `inputs[].path`). On beta: is DMS running? `aws dms describe-replication-tasks --query 'ReplicationTasks[].[ReplicationTaskIdentifier,Status]' --output text`.

**Fix:** DMS stopped or failed: restart the task from the DMS console (it bills by the hour; stop it again when done). Source system late: ask its owner. Do not mark the load done.

**Restart:** `scripts/restart.sh $S bronze_<source>` once the file is there.

---

<a id="retries-exhausted-lost-capacity"></a>
## Lost capacity (retries used up)
**Set the stage first:** `S=beta` (or `gamma` / `prod`)

**Alert means:** the Glue run lost its workers (`executor lost`, `container released`) 4 times in a row.

**Who is affected / who to tell:** dashboards and Gold show data as of the last good run (the alert says when: "last good run"). Tell the source owner now; post in the team channel if it is not fixed by 9 a.m.

**Check:** the log for the run id in the alert; Glue console → the run → Metrics. `aws glue get-job-runs --job-name edp-$S-bronze-load --max-results 5 --query 'JobRuns[].[JobRunState,ErrorMessage]' --output text`.

**Fix:** wait 30 minutes (capacity returns), or move to a smaller `number_of_workers` in `infra/stacks/lakehouse.py` (PR → merge → CD). If it repeats every night, the batch is too big.

**Restart:** `scripts/restart.sh $S <what failed> [table]`.

---

<a id="retries-exhausted-timeout"></a>
## Timeout (retries used up)
**Set the stage first:** `S=beta` (or `gamma` / `prod`)

**Alert means:** the Glue run hit its timeout 4 times in a row.

**Who is affected / who to tell:** dashboards and Gold show data as of the last good run (the alert says when: "last good run"). Tell the source owner now; post in the team channel if it is not fixed by 9 a.m.

**Check:** run time of recent runs: `aws glue get-job-runs --job-name edp-$S-silver-load --max-results 8 --query 'JobRuns[].[ExecutionTime,JobRunState]' --output text`. Did the input grow (a full reload, a backfill)?

**Fix:** a one-off big input: run it by day with the backfill DAG (`backfill_silver`) instead. Always slow: more workers or a higher `timeout` for the job in `infra/stacks/lakehouse.py` (PR → merge → CD).

**Restart:** `scripts/restart.sh $S <what failed> [table]`.

---

<a id="retries-exhausted-stopped"></a>
## Run stopped (retries used up)
**Set the stage first:** `S=beta` (or `gamma` / `prod`)

**Alert means:** the Glue run was stopped (by a person, or capacity taken away) 4 times in a row.

**Who is affected / who to tell:** dashboards and Gold show data as of the last good run (the alert says when: "last good run"). Tell the source owner now; post in the team channel if it is not fixed by 9 a.m.

**Check:** Glue console → the run → who stopped it; CloudTrail → `BatchStopJobRun`.

**Fix:** find out who or what is stopping runs (a person testing, a script, an Airflow kill) and make it stop.

**Restart:** `scripts/restart.sh $S <what failed> [table]`.

---

## Other alerts
**Set the stage first:** `S=beta` (or `gamma` / `prod`)

**Who is affected / who to tell:** dashboards and Gold show data as of the last good run (the alert says when: "last good run"). Tell the source owner now; post in the team channel if it is not fixed by 9 a.m.

- **`edp-<stage>-high-silver-orders-stale` (HIGH):** Silver orders not loaded for 26 hours. Check Airflow `silver_gold` (paused? failed?), then `scripts/restart.sh $S silver_gold`.
- **`edp-<stage>-medium-ddb-stream-errors` (MEDIUM):** the DynamoDB stream Lambda threw errors; its batches retry by themselves. Logs: CloudWatch → `/aws/lambda/edp-<stage>-ddb-stream-to-landing`.
- **`edp-<stage>-medium-dms-cdc-latency` and `dms-task-failed` (MEDIUM):** DMS is behind or failed. See *Late file* above.
- **`[MEDIUM] Airflow task failed after retries`:** open the task log from the message; then the section for its error.
- **`edp-beta-dq-critical` (HIGH):** see *Critical data quality failure*.
