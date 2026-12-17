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
