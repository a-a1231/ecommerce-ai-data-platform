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
