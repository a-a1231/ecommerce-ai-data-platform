"""Watch the local Flink funnel job (docs/funnel.md, "Monitoring"): consumer lag and checkpoints.

    .venv/bin/python scripts/funnel_monitor.py [--once] [--interval 30] [--log FILE]
        [--bootstrap localhost:9092] [--rest http://localhost:8081] [--group flink-funnel-bronze]

Every poll prints one line: lag per partition of the group on funnel_events (end offset minus the
committed offset; Flink commits offsets on each checkpoint, so up to about 30 s of lag is normal),
and from the Flink REST API the job state, restart count and checkpoints (completed, failed, in
progress; duration, size and age of the latest completed one). A WARN is added when
  - the lag grew on 3 polls in a row,
  - a checkpoint failed since the last poll,
  - no checkpoint completed for 2 minutes while the job runs,
  - the job restarted (restart count up, or the state is not RUNNING),
  - the job or Kafka cannot be reached.
--once polls one time and exits with 1 when there is a WARN, else 0.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.request
from collections import namedtuple
from dataclasses import dataclass, field
from datetime import datetime

TOPIC = "funnel_events"
GROUP = "flink-funnel-bronze"
JOB_NAME = "edp-funnel"
LAG_GROWTH_POLLS = 3
NO_CHECKPOINT_S = 120.0


@dataclass
class Snapshot:
    """What one poll saw. `lag` = {partition: end - committed}; None = Kafka unreachable."""

    at: float
    lag: dict[int, int] | None = None
    job_id: str | None = None
    state: str | None = None
    restarts: int | None = None
    completed: int = 0
    failed: int = 0
    in_progress: int = 0
    last_duration_ms: int | None = None
    last_size_bytes: int | None = None
    last_completed_at: float | None = None  # epoch seconds of the latest completed checkpoint
    errors: list[str] = field(default_factory=list)

    @property
    def total_lag(self) -> int | None:
        return None if self.lag is None else sum(self.lag.values())


@dataclass
class Tracker:
    """What the rules remember between polls."""

    totals: list[int] = field(default_factory=list)  # total lag per poll
    failed: int | None = None
    restarts: int | None = None
    job_id: str | None = None
    job_seen_at: float | None = None  # when this job id was first seen (grace for 1st checkpoint)


def evaluate(tracker: Tracker, snap: Snapshot) -> list[str]:
    """The WARNs of this poll; updates the tracker."""
    warns = [f"cannot read: {e}" for e in snap.errors]
    total = snap.total_lag
    if total is not None:
        tracker.totals.append(total)
        recent = tracker.totals[-(LAG_GROWTH_POLLS + 1) :]
        rising = all(b > a for a, b in zip(recent, recent[1:], strict=False))
        if len(recent) == LAG_GROWTH_POLLS + 1 and rising:
            trail = " < ".join(map(str, recent))
            warns.append(f"lag grew on {LAG_GROWTH_POLLS} polls in a row ({trail})")
    if tracker.job_id != snap.job_id:
        tracker.job_seen_at = snap.at
        tracker.failed = None  # counters belong to a job id
        tracker.restarts = None
        tracker.job_id = snap.job_id
    if snap.job_id:
        if tracker.failed is not None and snap.failed > tracker.failed:
            new = snap.failed - tracker.failed
            warns.append(f"{new} checkpoint(s) failed (total {snap.failed})")
        tracker.failed = snap.failed
        if snap.state != "RUNNING":
            warns.append(f"job state {snap.state}")
        if snap.restarts is not None:
            if tracker.restarts is not None and snap.restarts > tracker.restarts:
                warns.append(f"job restarted (restarts {tracker.restarts} -> {snap.restarts})")
            tracker.restarts = snap.restarts
        if snap.state == "RUNNING":
            since = snap.last_completed_at
            if since is None:
                since = tracker.job_seen_at
            if since is not None and snap.at - since > NO_CHECKPOINT_S:
                warns.append(f"no checkpoint completed for {snap.at - since:.0f} s")
    return warns


def format_line(snap: Snapshot, warns: list[str]) -> str:
    stamp = datetime.fromtimestamp(snap.at).strftime("%H:%M:%S")
    if snap.lag is None:
        lag = "lag ?"
    else:
        lag = "lag " + " ".join(f"p{p}={n}" for p, n in sorted(snap.lag.items()))
        lag += f" total={snap.total_lag}"
    if snap.job_id:
        age = "-" if snap.last_completed_at is None else f"{snap.at - snap.last_completed_at:.0f}s"
        size = "-" if snap.last_size_bytes is None else f"{snap.last_size_bytes / 1024:.0f}KB"
        dur = "-" if snap.last_duration_ms is None else f"{snap.last_duration_ms}ms"
        job = (f"job {snap.job_id[:8]} {snap.state} restarts={snap.restarts} | checkpoints "
               f"ok={snap.completed} failed={snap.failed} running={snap.in_progress} "
               f"last {dur} {size} age {age}")
    else:
        job = "job ?"
    line = f"[{stamp}] {lag} | {job}"
    return line + "".join(f" | WARN {w}" for w in warns)


# ---- fetching --------------------------------------------------------------------------------
def get_json(url: str, timeout: float = 5.0):
    with urllib.request.urlopen(url, timeout=timeout) as resp:  # noqa: S310 - local REST only
        return json.load(resp)


def fetch_flink(rest: str, snap: Snapshot, job_name: str = JOB_NAME, fetch=get_json) -> None:
    """Fill the job fields of `snap` from the REST API (the newest job of that name)."""
    try:
        jobs = [j for j in fetch(f"{rest}/jobs/overview")["jobs"] if j["name"] == job_name]
        if not jobs:
            snap.errors.append(f"no job named {job_name}")
            return
        job = max(jobs, key=lambda j: j["start-time"])
        snap.job_id, snap.state = job["jid"], job["state"]
        cps = fetch(f"{rest}/jobs/{job['jid']}/checkpoints")
        counts = cps["counts"]
        snap.completed, snap.failed, snap.in_progress = (
            counts["completed"], counts["failed"], counts["in_progress"])
        done = (cps.get("latest") or {}).get("completed")
        if done:
            snap.last_duration_ms = done.get("end_to_end_duration")
            snap.last_size_bytes = done.get("checkpointed_size", done.get("state_size"))
            snap.last_completed_at = done["latest_ack_timestamp"] / 1000
        metric = fetch(f"{rest}/jobs/{job['jid']}/metrics?get=numRestarts")
        snap.restarts = int(float(metric[0]["value"])) if metric else None
    except Exception as e:  # noqa: BLE001 - a monitor must keep running
        snap.errors.append(f"Flink REST: {e}")


def fetch_lag(bootstrap: str, group: str, topic: str = TOPIC, consumer=None) -> dict[int, int]:
    """{partition: end offset - committed offset}; an uncommitted partition counts from 0."""
    try:
        from kafka import KafkaConsumer, TopicPartition
    except ImportError:  # kafka-python is an optional extra; a consumer passed in needs none
        if consumer is None:
            raise SystemExit("kafka-python is missing: pip install -e '.[kafka]'") from None
        TopicPartition = namedtuple("TopicPartition", "topic partition")  # noqa: N806
    if consumer is None:
        consumer = KafkaConsumer(bootstrap_servers=bootstrap, group_id=group,
                                 enable_auto_commit=False, consumer_timeout_ms=3000)

    parts = [TopicPartition(topic, p) for p in sorted(consumer.partitions_for_topic(topic) or [])]
    ends = consumer.end_offsets(parts)
    lag = {tp.partition: ends[tp] - (consumer.committed(tp) or 0) for tp in parts}
    consumer.close()
    return lag


def poll(args, tracker: Tracker, clock=time.time, lag_fetch=fetch_lag, flink_fetch=fetch_flink):
    snap = Snapshot(at=clock())
    try:
        snap.lag = lag_fetch(args.bootstrap, args.group)
    except Exception as e:  # noqa: BLE001
        snap.errors.append(f"Kafka: {e}")
    flink_fetch(args.rest, snap, args.job_name)
    warns = evaluate(tracker, snap)
    return format_line(snap, warns), warns


def main(argv=None, clock=time.time, sleep=time.sleep, lag_fetch=fetch_lag,
         flink_fetch=fetch_flink) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--once", action="store_true", help="poll once and exit (1 on a WARN)")
    parser.add_argument("--interval", type=float, default=30.0)
    parser.add_argument("--log", help="also append every line to this file")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--rest", default="http://localhost:8081")
    parser.add_argument("--group", default=GROUP)
    parser.add_argument("--job-name", default=JOB_NAME)
    args = parser.parse_args(argv)
    tracker = Tracker()
    logfile = open(args.log, "a") if args.log else None  # noqa: SIM115 - closed below
    try:
        while True:
            line, warns = poll(args, tracker, clock, lag_fetch, flink_fetch)
            print(line, flush=True)
            if logfile:
                logfile.write(line + "\n")
                logfile.flush()
            if args.once:
                return 1 if warns else 0
            sleep(args.interval)
    except KeyboardInterrupt:
        return 0
    finally:
        if logfile:
            logfile.close()


if __name__ == "__main__":
    sys.exit(main())
