"""Summarize a Spark event log (the Glue Spark UI log in S3): one line per stage, plus totals.

    aws s3 cp s3://<bucket>/_spark-logs/<job>/spark-application-<id> log.json
    python scripts/spark_eventlog_summary.py log.json

Per stage: tasks, wall time, input and shuffle sizes, and the memory/disk spill that the Spark UI
shows. Reads the file only; no AWS, no Spark. Stage ids are the ones in the Spark UI.
"""

import json
import re
import sys
from collections import Counter, defaultdict

MB = 1024 * 1024


def summarize(lines):
    """lines: an iterable of event-log lines -> list of per-stage dicts, ordered by stage id."""
    stages = {}
    sums = defaultdict(lambda: defaultdict(int))
    for line in lines:
        line = line.strip()
        if not line:
            continue
        event = json.loads(line)
        kind = event.get("Event")
        if kind == "SparkListenerStageSubmitted":
            info = event["Stage Info"]
            stages[info["Stage ID"]] = {
                "stage": info["Stage ID"],
                "name": info.get("Stage Name", "")[:60],
                "tasks": info.get("Number of Tasks", 0),
            }
        elif kind == "SparkListenerStageCompleted":
            info = event["Stage Info"]
            row = stages.setdefault(info["Stage ID"], {"stage": info["Stage ID"]})
            row["name"] = info.get("Stage Name", "")[:60]
            row["tasks"] = info.get("Number of Tasks", 0)
            done, start = info.get("Completion Time"), info.get("Submission Time")
            row["seconds"] = round((done - start) / 1000, 1) if done and start else None
            row["failed"] = bool(info.get("Failure Reason"))
        elif kind == "SparkListenerTaskEnd":
            m = event.get("Task Metrics") or {}
            s = sums[event["Stage ID"]]
            s["run"] += 1
            s["input_bytes"] += m.get("Input Metrics", {}).get("Bytes Read", 0)
            s["input_records"] += m.get("Input Metrics", {}).get("Records Read", 0)
            s["shuffle_read"] += (m.get("Shuffle Read Metrics", {}).get("Remote Bytes Read", 0)
                                  + m.get("Shuffle Read Metrics", {}).get("Local Bytes Read", 0))
            s["shuffle_write"] += m.get("Shuffle Write Metrics", {}).get("Shuffle Bytes Written", 0)
            s["mem_spill"] += m.get("Memory Bytes Spilled", 0)
            s["disk_spill"] += m.get("Disk Bytes Spilled", 0)
    out = []
    for stage_id in sorted(stages):
        row, s = stages[stage_id], sums[stage_id]
        row.update(
            tasks_run=s["run"],
            input_mb=round(s["input_bytes"] / MB, 1),
            input_rows=s["input_records"],
            shuffle_read_mb=round(s["shuffle_read"] / MB, 1),
            shuffle_write_mb=round(s["shuffle_write"] / MB, 1),
            spill_memory_mb=round(s["mem_spill"] / MB, 1),
            spill_disk_mb=round(s["disk_spill"] / MB, 1),
        )
        out.append(row)
    return out


JOINS = ("BroadcastHashJoin", "SortMergeJoin", "ShuffledHashJoin", "BroadcastNestedLoopJoin")
PLAN_EVENTS = ("SparkListenerSQLExecutionStart", "SparkListenerSQLAdaptiveExecutionUpdate")


def plan_facts(lines):
    """For each SQL execution that has a join: the join operators of its latest plan (with AQE
    that is the final plan) and whether it has runtime (dynamic pruning) filters.
    -> list of {"execution": id, "joins": Counter, "runtime_filters": int, "final": bool}"""
    latest = {}
    for line in lines:
        if "physicalPlanDescription" not in line:
            continue
        event = json.loads(line)
        if event.get("Event", "").rsplit(".", 1)[-1] in PLAN_EVENTS:
            latest[event["executionId"]] = event["physicalPlanDescription"]
    out = []
    for execution, text in sorted(latest.items()):
        text = text.split("== Initial Plan ==")[0]  # an AQE plan lists the plan twice
        joins = Counter(re.findall("|".join(JOINS), text))
        if not joins:
            continue
        out.append({
            "execution": execution,
            "joins": dict(joins),
            "runtime_filters": len(re.findall(r"dynamicpruning", text, re.IGNORECASE)),
            "final": "isFinalPlan=true" in text,
        })
    return out


def main(argv=None):
    path = (sys.argv[1:] if argv is None else argv)[0]
    with open(path) as f:
        lines = f.readlines()
    rows = summarize(lines)
    print("stage  tasks  sec    in_MB  shufR_MB shufW_MB spillMem_MB spillDisk_MB  name")
    for r in rows:
        print(f"{r['stage']:>5} {r['tasks']:>6} {r.get('seconds') or 0:>5} {r['input_mb']:>8} "
              f"{r['shuffle_read_mb']:>8} {r['shuffle_write_mb']:>8} {r['spill_memory_mb']:>11} "
              f"{r['spill_disk_mb']:>12}  {r.get('name', '')}")
    for plan in plan_facts(lines):
        print(f"plan of execution {plan['execution']}: joins {plan['joins']}, "
              f"dynamic pruning mentions {plan['runtime_filters']}, final plan {plan['final']}")
    print("total spill disk MB", round(sum(r["spill_disk_mb"] for r in rows), 1),
          "memory MB", round(sum(r["spill_memory_mb"] for r in rows), 1))


if __name__ == "__main__":
    main()
