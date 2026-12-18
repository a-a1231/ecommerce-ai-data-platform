# Real-time funnel: decisions (Project 5)

Status: decided on Day 12 (Task 1.4). The generator side (Kafka writer) is built; the Flink job is not.
Context: `docs/design.md` section 2 (funnel events: Kafka in Docker, Flink job). Everything here runs locally in Docker, not on AWS.

## 1. Stages

`view` -> `add_cart` -> `checkout` -> `order`. A session can stop at any stage. These are the `event_type` values the generator sends.

## 2. Event contract (Kafka topic `funnel_events`, 3 partitions)

| Field | Type | Rule |
|---|---|---|
| `event_id` | string | Unique per real event. A duplicate delivery carries the same id. |
| `event_type` | string | `view`, `add_cart`, `checkout` or `order`. |
| `session_id` | string | Also the Kafka message key, so one session stays in one partition, in order. |
| `event_time` | string | UTC, ISO-8601 with `Z`, e.g. `2026-10-01T12:00:03.481920Z`. |
| `device` | string | `web` or `mobile`. |
| `category` | string | Product category of the session. |
| `region` | string | Sales region. |

- No product field. The funnel is measured per category, not per product.
- The value is the JSON of exactly these fields. `arrival_time` (the generator's delivery time) is used only to order the replay and is not sent.
- The generator treats its clock as UTC.

## 3. Conversion metric

- Window: 1-minute tumbling windows on `event_time`.
- Per window and per stage: the number of DISTINCT `session_id`.
- Conversion of a stage = its distinct sessions divided by the distinct sessions of the previous stage in the same window. `view` has no ratio.
- The stages in one window are not the same sessions, because a session's stages are minutes apart. This is a rate of volumes, as the design's alert threshold (40%) expects.
- A window where the previous stage has 0 sessions gives no ratio (NULL), not 0.

## 4. Time, lateness, duplicates

- Watermark: 2 minutes (the generator sends late events up to 120 s after `event_time`).
- An event later than the watermark is not counted in the stream. The batch run is the check for what this loses.
- Dedupe by `event_id` before counting. The generator sends about 2% duplicates and about 3% late events on purpose: they are the test.

## 5. Parallel run (streaming against batch)

- Metric: daily distinct sessions per stage, from the stream and from the batch (Gold) side.
- Day = America/New_York.
- They must match within 0.5% per stage. Each stage is compared on its own.

## 6. Technology

- The Flink job is written in Flink SQL (PyFlink only if SQL cannot do something; a Python layer is not built yet).
- Local Docker, one Kafka broker (KRaft, `apache/kafka:3.9.1`), Flink `flink:1.20-java17`.
- Heaps (the Mac has 8 GB, Docker has 3.83 GiB): Kafka 512 MB, JobManager 768 MB, TaskManager 1.5 GB.

## 7. Sending test events

Compose file: `docker/kafka/compose.yml`. Writer: `generator/kafka_sender.py`, CLI mode `--kafka`.

```bash
docker compose -f docker/kafka/compose.yml up -d
.venv/bin/pip install -e ".[kafka]"
# 10 simulated minutes from 12:00 on day 0, 1 simulated minute per 5 s
.venv/bin/python -m generator --kafka --day 0 --start-time 12:00 --minutes 10 --seconds-per-minute 5
# continuous, from day 0 at 12:00, until Ctrl-C
.venv/bin/python -m generator --kafka --day 0 --start-time 12:00 --continuous --seconds-per-minute 5
```

`--seconds-per-minute 0` sends as fast as possible. Events go out in arrival order, so late events and duplicates reach the topic out of event-time order.

## 8. The Flink job

Files: `docker/flink/Dockerfile`, `docker/kafka/compose.yml` (Kafka, JobManager, TaskManager), `sql/flink/funnel.sql`, `scripts/funnel_check.py`.

**Cluster (local Docker, one network with Kafka)**
- Image `edp-flink:1.20-kafka` = `flink:1.20-java17` plus `flink-sql-connector-kafka-3.4.0-1.20.jar` (Maven Central, pinned, `ADD --checksum` sha256 in the Dockerfile).
- JobManager `jobmanager.memory.process.size: 768m`, TaskManager `taskmanager.memory.process.size: 1536m`, 1 task slot. Kafka is reached at `kafka:19092`; the Flink UI and REST API are on `localhost:8081`.
- Checkpoints: every 30 s, EXACTLY_ONCE, files on the named volume `edp-flink-checkpoints` (`/flink-checkpoints`), kept when a job is cancelled.
- State backend: HashMap (state in the JVM heap). The state is small (15 minutes of event ids for the dedupe, plus the open windows: a few MB, 130-175 KB per checkpoint in the test), so a heap backend is faster and has no native-memory risk in a 1.5 GB TaskManager. RocksDB only pays off when state is larger than the heap. HashMap does not use managed memory, so `taskmanager.memory.managed.fraction` is 0.1 and the rest goes to the task heap.

**The job (`sql/flink/funnel.sql`, Flink SQL, run from a file with the SQL client)**
```bash
docker compose -f docker/kafka/compose.yml up -d --build
docker compose -f docker/kafka/compose.yml exec jobmanager ./bin/sql-client.sh -f /sql/funnel.sql
```
1. Source `funnel_events`: JSON per the contract, `event_time` as event time, `WATERMARK = event_time - 2 minutes`, `table.exec.source.idle-timeout` 30 s, consumer group `flink-funnel`, `earliest-offset` on the first run (use `group-offsets` for a restart without a checkpoint).
2. Dedupe: `ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY proc_time) = 1`, state TTL 15 minutes. The first copy to arrive wins.
3. 1-minute `TUMBLE` windows, distinct sessions per stage, the three conversions (`add_cart/view`, `checkout/add_cart`, `order/checkout`; NULL when the denominator is 0), in two grains: `device` (window x device) and `device_category_region`. Each row has a `grain` column; for the `device` grain, `category` and `region` are NULL.
4. Sink: Kafka topic `funnel_metrics` (3 partitions, JSON value, key = `grain|window_start|group`, exactly-once, so rows appear when a checkpoint commits and readers must use `read_committed`) and the console (TaskManager stdout, `docker logs edp-local-flink-tm | grep funnel`).

**Notes**
- A conversion is a ratio of distinct sessions in the same window, so it can be above 1 or odd in small windows: a session's `order` may fall in a later minute than its `checkout`. Small windows (a handful of sessions) are noisy.
- A window closes when the watermark passes its end, i.e. when events from 2 minutes later have arrived. When the generator stops, the last 2 minutes of windows stay open.
- Check: `.venv/bin/python scripts/funnel_check.py` reads `funnel_events`, drops duplicate event ids, buckets by event_time minute and compares distinct sessions per stage per device with Flink's `device` rows for the 3 newest closed windows (the very newest is skipped). Exit code 1 on any difference.

## 9. The live funnel on AWS (beta only)

Flink (local) -> topic `funnel_metrics` -> `scripts/lambda_forwarder.py` (local) -> Lambda `edp-beta-funnel-writer` -> DynamoDB `edp-beta-funnel-live` and one CloudWatch metric -> alarm `edp-beta-mobile-checkout-to-order` -> the alerts SNS topic. CDK: `infra/stacks/funnel.py` (called from the orchestration stack, `Stage.funnel`). All resources are tagged `workload=funnel`.

- **Table:** key `pk` = `<grain>#<group>` (group = device, or `device|category|region`), `sk` = window start (ISO-8601). Provisioned 5/5. TTL attribute `expires_at` = window start + 7 days. Each message is an upsert, so a repeat changes nothing. A NULL conversion is stored as NULL.
- **Metric:** namespace `EDP/Funnel`, `MobileCheckoutToOrder`, no dimensions, only for grain `device` and group `mobile`, value = order / checkout, timestamp = window start. NULL gives no datapoint. A window older than 14 days (CloudWatch's limit) gets no datapoint, but its table row is still written.
- **Alarm:** Minimum under 0.40 for 2 of 2 one-minute periods; missing data does not breach.
- **Forwarder:** group `lambda-forwarder`, batches of up to 100 messages or 5 s, synchronous Invoke, offsets committed only after success, throttling retried with backoff, anything else stops the script. Starts at the end of the topic unless `--from-beginning`. Uses the local AWS session (`aws login` when it has expired).
- **Generator for this:** `--live` sends with event_time = the wall clock at real speed (60 s per simulated minute); `--drop-mobile-orders N [--drop-from M]` sends no mobile order events for N minutes (the alarm test).

```bash
.venv/bin/python scripts/lambda_forwarder.py &        # needs Kafka and Flink running
.venv/bin/python -m generator --kafka --live --day 0 --start-time 19:00 --minutes 6
```

## 10. Bronze: the funnel events in the lakehouse (beta)

The same Flink job (a third sink in `sql/flink/funnel.sql`) appends every deduped event to the Iceberg table `edp_beta_bronze.funnel_events`: the 7 contract columns, `_ingested_at`, `_kafka_partition`, `_kafka_offset`. Iceberg format v2, partitioned by day of `event_time`, in the Bronze bucket's warehouse like the other Bronze tables. A file is committed with each checkpoint (30 s).

- **Table creation:** Flink SQL cannot write `days(event_time)`, so `scripts/flink_up.sh` creates the table once with Athena (`sql/flink/bronze_funnel_events.sql`, `IF NOT EXISTS`); Flink only inserts. Athena makes Iceberg v2 tables and has no `format-version` property. It also sets `write.object-storage.path`, which Iceberg 1.12 refuses, so the script runs `sql/flink/bronze_prepare.sql` (`ALTER TABLE ... RESET`, safe to repeat) after the cluster is up.
- **Jars (Dockerfile):** `iceberg-flink-runtime-1.20` and `iceberg-aws-bundle` 1.12.0, plus `hadoop-client-api` and `hadoop-client-runtime` 3.4.1. Each is pinned with `ADD --checksum` sha256, checked against Maven Central.
- **Credentials:** `scripts/flink_up.sh` checks `aws sts get-caller-identity` (if it fails: `aws login`), then passes the session from `aws configure export-credentials` to the JobManager and TaskManager as environment variables only (never a file, never printed; only the expiry time is). The session is temporary: when it expires the Iceberg sink cannot commit, so run the script again. Without the script, compose still starts.
- **Compaction:** the table is in `config/maintenance/tables.json` (daily, beta only, sorted by `days(event_time)`, `event_id`). The maintenance role got access to this one table (its files and its Glue entry) and nothing else in Bronze. At one file per 30 s the table needs the daily compaction.
- The Bronze names in `funnel.sql` are beta's (the job only runs locally against beta).

## 11. Day grain, time zone and the parallel run (Day 12 Task 7)

**What changed in `sql/flink/funnel.sql`** (the committed file is the one that runs):
- Session time zone `America/New_York` (was UTC), so the daily window starts at New York midnight. A TIMESTAMP_LTZ goes to Kafka JSON as UTC with a Z in any zone, so `window_start`/`window_end` of every row are unchanged. The two places that turned a timestamp into text or a plain TIMESTAMP are written to give UTC explicitly: the message key (`device|2026-10-06 03:50:00.000|web`, as before) and the Bronze columns `event_time` and `_ingested_at`. An event at `2026-10-06T03:50:00Z` is stored as `2026-10-06 03:50:00` (tested in the Flink SQL client with the session in UTC and in New York: same values; also in the repeated DST hour, where `CONVERT_TZ` would have picked the wrong instant).
- New grain `day_device`: a `CUMULATE` window (step 1 minute, size 1 day) over the deduped events, grouped by device. One row per minute with the distinct sessions from New York midnight to `window_end`; `window_start` is the New York midnight (UTC with Z); category and region are NULL; key `day_device|<New York date>|<device>`. Into `funnel_metrics` and the console. A day is complete when a row has `window_end` = the next New York midnight.
- Source: `scan.startup.mode = group-offsets`, group `flink-funnel-bronze`, `properties.auto.offset.reset = earliest` (used only by a brand-new group, which then replays the whole topic into Bronze: commit the offsets first, see the run steps).
- Sink transactional id prefix stays `edp-funnel`. A job stopped with a savepoint leaves no open transaction, so the same prefix is safe. After a crash, an open transaction holds `read_committed` readers back for up to `transaction.timeout.ms` (10 minutes); wait it out, or commit a new prefix in the file before restarting.

**Known risk, not fixed:** with the session in New York, 1-minute windows are assigned by New York wall-clock time, so in the one repeated hour at the end of DST (01:00 to 02:00 on the first Sunday of November: 2026-11-01, 2027-11-07) two different instants map to the same minute window and are merged. Tested: events at 05:50Z and 06:50Z on 2026-11-01 land in one window. The day windows and the Bronze values are not affected. Until this is solved (for example by dropping the 1-minute `device` grain or splitting the job), treat the `device` and `device_category_region` rows of that hour as wrong.

**Lambda not changed yet (Day 14 tidy-up):** the current Lambda keys a row as `<grain>#<group>` with group = `device|category|region` for any grain except `device`, so a `day_device` row is written as `day_device#<device>|None|None` (sk = window_start, which is the same for the whole day, so each new row overwrites the day's row: the table keeps the latest). The Lambda must learn the grain before anyone reads `day_device` from DynamoDB. The forwarder is not used for this run.

**Reconciliation:** `scripts/funnel_reconcile.py --date YYYY-MM-DD` (results in `docs/numbers/p5-parallel-run.md`). Stream = latest `day_device` row per New York day and device (read_committed); batch = Gold `agg_daily_funnel_by_device` for a closed day, or Bronze counted up to the row's `window_end` (marked PARTIAL) for a day still open. PASS = within 0.5% per stage and device.

**Generator for the test:** `--very-late-pct P --very-late-min-s A --very-late-max-s B` (a share of the events is sent A..B simulated seconds after its event_time) and `--late-dup-pct P --late-dup-after-s S` (after the run ends, S seconds of wall clock later, a second copy of that share is sent: past the 15-minute dedupe state). `--manifest FILE` writes their event ids. All default to off.

**Sessions that skip a stage (Task 6's warn test):** 31 `add_cart` without `view`, 11 `order` without `checkout`: every one has its first event within 5 minutes of the start of a generated slice; 26 `checkout` without `add_cart`: 19 within 5 minutes, all within 10. They are sessions that began before the slice started, so it is the way the test data is cut, not a funnel defect.

### Why the local Flink job runs under its own role (Day 12 Task 7)

`scripts/flink_up.sh` used to pass the keys that `aws login` exports to the containers. Those keys last about 15 minutes, so the Iceberg sink lost its credentials during any real run, and they are the admin user's keys, far more than the job needs. Now the script keeps using your own session for the checks and the Athena step, then assumes the role `edp-beta-flink-local` (session name `flink-local`, 2 hours, or 1 hour if refused) and gives the containers only that session (environment variables only, never a file, never printed; the expiry is printed). It refuses to start with under 50 minutes left.

The role (`infra/stacks/funnel.py`, beta only): only `user/akshay-admin` may assume it; max session 2 hours; permissions only for `edp_beta_bronze.funnel_events`: S3 get/put/delete on the table's prefix, `s3:ListBucket` on the Bronze bucket restricted to that prefix, Glue `GetDatabase/GetTable/GetTables/GetPartitions/UpdateTable` on the catalog, the Bronze database and that one table. No other table, no Athena, no IAM. Amazon Managed Service for Apache Flink would also run the job under an execution role, so this is the same shape as the cloud version.

### First parallel run and the cut-over verdict (18 Dec 2026, beta)

Run: the committed `funnel.sql` from the offsets of group `flink-funnel-bronze` (equal to the topic end, nothing replayed: Bronze 1,326 rows before and after the start), then the generator for day 5, 03:40 to 04:20 UTC (New York 23:40 on 5 Oct to 00:20 on 6 Oct), 5 s per simulated minute, 1% very late (180 to 600 s), 0.5% late duplicates after 960 s. Details and per-stage numbers: [numbers/p5-parallel-run.md](numbers/p5-parallel-run.md).

| | result |
|---|---|
| Sent | 203 messages, 198 unique events (5 duplicates, 4 of them inside the 15-minute dedupe state), 7 late by up to 2 minutes |
| Stream against batch, 5 Oct (CLOSED) and 6 Oct (PARTIAL, to 00:17 New York) | **all 16 stage/device rows identical** (diff 0, limit 0.5%) |
| Very late events | **0 sent**: the 1% draw on 198 events picked none (expected about 2). The very-late path was NOT exercised; nothing was dropped by the watermark |
| Late duplicate | 1 sent (`E005-0000918`): Bronze has it twice (offsets 461 and 524), the batch dedupe keeps offset 461, effect on distinct sessions 0 (stream and batch agree) |
| Events per day | all 199 Bronze rows of the run are on UTC 6 Oct; by New York day: 5 Oct 91 rows (90 distinct), 6 Oct 108 |
| Bronze against Kafka | all 198 events: Bronze `event_time` equals the message time (UTC, ms), so the time-zone change did not move any value |
| `funnel_metrics` | 316 rows this run (68 `device`, 173 `device_category_region`, 75 `day_device`): every window UTC with Z on a whole minute, 1-minute windows 60 s long, keys `device|2026-10-06 03:41:00.000|web` as before, `day_device|2026-10-06|web` with `window_start` = `2026-10-06T04:00:00Z` |
| Task 6 warn test | 1 row of the device model and 31 of the segment model warn: the sessions that began before a slice (see above) |

**Verdict: not cut over yet.** The stream matched the batch exactly on this slice (including the day boundary and a late duplicate), so the day grain, the New York day and the Bronze/batch dedupe agree. But the slice is small (199 events) and the test of lateness is empty: no event was held back, so nothing arrived after the watermark and the difference that the 0.5% limit is meant to absorb was never produced. Keep the nightly batch report as the reference (D4) until: (1) a run with very-late events actually sent (use `--very-late-pct 5` or more, check `--manifest` is not empty) shows the differences are the ones the cause analysis names; (2) the DST-hour problem above is solved or accepted; (3) the Lambda knows the `day_device` grain. The first run is a pass for the mechanics, not for the lateness tolerance.

The job was stopped with a savepoint: `file:/flink-checkpoints/savepoints/savepoint-f648e3-4e1e88156612`. Do not restore it in a way that replays events: the group `flink-funnel-bronze` is at the end of this run's messages.

## 12. Monitoring (Day 12 Task 8)

`scripts/funnel_monitor.py [--once] [--interval 30] [--log FILE]` prints one line per poll (default every 30 s): the consumer lag per partition of group `flink-funnel-bronze` on `funnel_events`, and from the Flink REST API the job state, restart count, checkpoints (completed, failed, in progress) and the duration, size and age of the latest completed one. `--once` exits with 1 when there is a WARN.

**What to watch**
- **Consumer lag** = end offset minus committed offset. Flink commits offsets only on a checkpoint (every 30 s), so up to about 30 s of lag is normal; it must come back to 0 when the input stops.
- **Checkpoints:** completed keeps rising, failed stays 0, the latest one is younger than 2 minutes. Sinks commit on a checkpoint (Bronze files, the exactly-once Kafka transaction), so a stalled checkpoint means a stalled sink, and `read_committed` readers (the forwarder, the reconcile script) see nothing new.
- **Job state and restarts:** `RUNNING` and a restart count that does not move.

**WARN rules:** lag grew on 3 polls in a row; a checkpoint failed since the last poll; no checkpoint completed for 2 minutes while the job runs (a new job gets 2 minutes before its first one is due); the job restarted (restart count up, or the state is not `RUNNING`); Kafka or the REST API cannot be read. A job submitted again from a savepoint is a new job id, so its counters start at 0 and are not compared with the old job's.

In AWS (Amazon Managed Service for Apache Flink) the same numbers are sent to CloudWatch by the service (`numRestarts`, `lastCheckpointDuration`, `numberOfFailedCheckpoints`, `millisBehindLatest` for the lag, `uptime`), and the same rules would become CloudWatch alarms.

### The mobile checkout-to-order alarm: known weaknesses

The alarm `edp-beta-mobile-checkout-to-order` fires when the Minimum of the per-minute order/checkout ratio is under 0.40 for 2 of 2 minutes.
- **Noise at low volume:** a minute with 1 checkout and 0 orders is a ratio of 0, a minute with 3 checkouts and 1 order is 0.33. Small minutes cross the threshold with nothing wrong.
- **Ratio above 1:** an order can fall in a later minute than its checkout, so a window can show more orders than checkouts (the ratio is above 1). The Minimum statistic hides that, but the number is not a rate.
- **A full outage never fires:** if Flink, the forwarder or the Lambda stops, no datapoint arrives, and missing data is `notBreaching`. The alarm stays OK exactly when the funnel is dead. (Use the lag/checkpoint WARNs above for that.)

**A better design, not built:** 5-minute sums with CloudWatch metric math: publish the counts of checkout and order sessions as two metrics (not the ratio), and alarm on `SUM(order) / SUM(checkout)` over 5 minutes; add a minimum-volume guard (the alarm expression is only true when `SUM(checkout)` is at least, say, 10, so a quiet night cannot fire it); and a separate alarm for "no mobile checkouts at all for N minutes" with `treat missing data = breaching`, which is the outage case. Not built because it needs a Lambda change (two metrics instead of one) and an infra change, and the single alarm is enough for the test.

### Two notes for later
- **DST (Day 12 Task 7):** with the Flink session in New York, 1-minute windows in the repeated hour at the end of DST (2026-11-01, 01:00 to 02:00; 2027-11-07) merge two instants into one window. Day windows and Bronze values are not affected. See section 11.
- **Lambda and `day_device` (Day 14 tidy-up):** the current Lambda writes a `day_device` row as `day_device#<device>|None|None` (it only knows the `device` grain and treats the others as `device|category|region`). It must learn the grain before anyone reads `day_device` from DynamoDB. See section 11.

## 13. Second parallel run and the verdict (18 Dec 2026, beta; supersedes the verdict in section 11)

**Run:** the committed `funnel.sql`, restored from the savepoint of the first run, then a live generator for 14 minutes (about 500 events, 5% very late by 180 to 600 s, no mobile orders from minute 3 for 5 minutes). During it: the job was stopped with a savepoint at minute 1.5 while the generator kept sending (lag rose to 80 in 90 s) and restarted from that savepoint (lag back to 11 on the next poll); the TaskManager container was killed at minute 10 (1 checkpoint failed, the job restarted from the last checkpoint, restarts 0 -> 1, lag back to 2 in 90 s). Numbers: [numbers/p5-parallel-run.md](numbers/p5-parallel-run.md).

**No loss, no double counting:** the 512 Kafka messages of the run carry 501 unique event ids; Bronze has exactly those 501 rows, 0 duplicates, 0 missing, 0 extra; the 11 repeated messages are the ones Flink's dedupe dropped. This holds across the savepoint stop and the crash.

**Stream against batch (New York 18 Dec, PARTIAL to 17:22, the last window the stream closed):** 5 of 8 stage/device rows identical; 3 differ: mobile add_cart 45 against 46 (-2.17%), web view 125 against 128 (-2.34%), web order 9 against 10 (-10%). All three are over the 0.5% limit.

**Every difference named:** 17 very-late events were sent (all in Bronze); 12 of them belong before 22:22 UTC. The day window is a cumulative window and stays open until the watermark passes its end, so 7 of the 12 arrived in time and are counted. 5 arrived after the 22:22 row had already been written (the watermark, the newest event time minus 2 minutes, had passed it) and are not in it. Removing exactly those 5 events from the batch side gives the stream numbers on all 8 rows (the 5 events are the three differences: 1 + 3 + 1). The model (global running maximum of the event time minus 2 minutes, events in Bronze arrival order) was chosen after seeing the numbers, because the per-partition minimum did not fit; it explains these numbers but is not proof. The cause text in `funnel_reconcile.py` is looser (it counts all late events as the cause, and says "not explained" for events whose session already had the same stage).

**Verdict by the rule (at most 0.5% per stage, every difference named): FAIL. No cut-over.** The differences are fully explained, but they are over the limit. Caveats: 1 event is 2% at this size (about 200 sessions per stage), the lateness was 5% (a heavy setting), and the test stopped the generator right after the last window, so the late events had no later windows to join. A closed day with real volume may land under the limit; it has not been shown.

**Options and their cost**
1. **Gold stays the daily number, streaming is the intraday number (recommended now).** No code change and no new delay. Cost: an intraday figure can be a little low (here 1 to 2% on small stages) until the nightly batch corrects it; the daily `funnel_reconcile.py` run keeps the size of that gap visible. The old report is not retired.
2. **A longer watermark delay** (for example 10 minutes, to cover the 600 s tail used here). Cost: every window closes 10 minutes later, so the 1-minute rows, the DynamoDB numbers and the mobile alarm are 10 minutes late (the alarm today reacts after about 2 minutes), and Flink keeps more state. It still drops anything later than 10 minutes.
3. **Late firing for the day grain** (re-emit the day row when a late event arrives). Not tried; Flink SQL only has it as an experimental setting, and every re-emit is another upsert to DynamoDB.

Decision: option 1. Re-run the comparison on a closed day (after midnight New York) at normal lateness (about 0.5% very late) before asking again.

**Alarm test (same run):** the alarm `edp-beta-mobile-checkout-to-order` went OK -> ALARM at 17:15:31 and back to OK at 17:23:31. **The SNS action failed:** CloudWatch Alarms "is not authorized to perform SNS:Publish" on `edp-beta-alerts` (the topic policy does not let `cloudwatch.amazonaws.com` publish), and the topic has no subscription at all, so no email can have been sent. To fix in CDK (a separate task): topic policy for the CloudWatch service principal with `aws:SourceAccount`, and an email subscription.

