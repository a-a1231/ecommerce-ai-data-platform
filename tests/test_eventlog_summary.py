"""scripts/spark_eventlog_summary.py on a few hand-made event-log lines."""
import importlib.util
import json
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "spark_eventlog_summary.py"
spec = importlib.util.spec_from_file_location("eventlog_summary", SCRIPT)
summary = importlib.util.module_from_spec(spec)
spec.loader.exec_module(summary)

MB = 1024 * 1024


def line(**event):
    return json.dumps(event)


LOG = [
    line(Event="SparkListenerStageSubmitted", **{"Stage Info": {
        "Stage ID": 5, "Stage Name": "createOrReplace", "Number of Tasks": 4}}),
    line(Event="SparkListenerTaskEnd", **{"Stage ID": 5, "Task Metrics": {
        "Memory Bytes Spilled": 100 * MB, "Disk Bytes Spilled": 10 * MB,
        "Shuffle Read Metrics": {"Remote Bytes Read": 50 * MB, "Local Bytes Read": 0},
        "Input Metrics": {"Bytes Read": 0, "Records Read": 0}}}),
    line(Event="SparkListenerTaskEnd", **{"Stage ID": 5, "Task Metrics": {
        "Memory Bytes Spilled": 300 * MB, "Disk Bytes Spilled": 30 * MB,
        "Shuffle Read Metrics": {"Remote Bytes Read": 0, "Local Bytes Read": 50 * MB}}}),
    line(Event="SparkListenerStageCompleted", **{"Stage Info": {
        "Stage ID": 5, "Stage Name": "createOrReplace", "Number of Tasks": 4,
        "Submission Time": 1000, "Completion Time": 11000}}),
]


def test_stage_totals():
    (row,) = summary.summarize(LOG)
    assert (row["stage"], row["tasks"], row["tasks_run"], row["seconds"]) == (5, 4, 2, 10.0)
    assert row["spill_memory_mb"] == 400.0 and row["spill_disk_mb"] == 40.0
    assert row["shuffle_read_mb"] == 100.0


def test_plan_facts_use_the_latest_plan_of_each_execution():
    start = "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart"
    update = "org.apache.spark.sql.execution.ui.SparkListenerSQLAdaptiveExecutionUpdate"
    lines = [
        line(Event=start, executionId=1,
             physicalPlanDescription="SortMergeJoin a, SortMergeJoin b"),
        line(Event=update, executionId=1,
             physicalPlanDescription="isFinalPlan=true BroadcastHashJoin x, SortMergeJoin y, "
                                     "dynamicpruning#1 == Initial Plan == SortMergeJoin z"),
        line(Event=start, executionId=2, physicalPlanDescription="no joins here"),
    ]
    (plan,) = summary.plan_facts(lines)
    assert plan == {"execution": 1, "joins": {"BroadcastHashJoin": 1, "SortMergeJoin": 1},
                    "runtime_filters": 1, "final": True}


def test_task_max_and_median_show_skew():
    def task(stage, start, end, read):
        return line(Event="SparkListenerTaskEnd", **{
            "Stage ID": stage, "Task Info": {"Launch Time": start, "Finish Time": end},
            "Task Metrics": {"Shuffle Read Metrics": {"Remote Bytes Read": read * MB,
                                                      "Local Bytes Read": 0}}})

    lines = [line(Event="SparkListenerStageSubmitted", **{"Stage Info": {
        "Stage ID": 7, "Stage Name": "join", "Number of Tasks": 5}})]
    lines += [task(7, 0, 2000, 10)] * 4 + [task(7, 0, 40000, 400)]  # one hot task
    (row,) = summary.summarize(lines)
    assert (row["task_max_s"], row["task_median_s"]) == (40.0, 2.0)
    assert (row["read_max_mb"], row["read_median_mb"]) == (400.0, 10.0)
    assert summary.task_spread([], []) == {
        "task_max_s": 0, "task_median_s": 0, "read_max_mb": 0, "read_median_mb": 0}
