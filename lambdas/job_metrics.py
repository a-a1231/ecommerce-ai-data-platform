"""Put one metric per finished Glue run: how many DPU-seconds it used (runtime x DPUs, so a longer
run and a bigger run both show). Alarms in edp-<stage>-orchestration watch it.

Triggered by the EventBridge rule edp-<stage>-job-succeeded: Glue "state change" events of the
tracked jobs only (env TRACKED_JOBS, comma separated). Perf jobs are never tracked, so a perf run
neither writes a metric nor can raise an alarm. One metric per tracked job (dimension JobName):
the account's free tier holds 10 custom metrics and the data quality ones already use 7.
Nothing outside the standard library at module level except boto3 inside the handler.
"""

from __future__ import annotations

import os
import time

REGION = os.environ.get("AWS_REGION", "us-east-1")
NAMESPACE = "EDP/Jobs"  # keep in step with stacks/common.py JOBS_NAMESPACE
METRIC = "JobDpuSeconds"
LOOKUPS = 4  # DPUSeconds can be missing for a moment after the state change
LOOKUP_WAIT_SECONDS = 5


def tracked_jobs() -> set[str]:
    return {j.strip() for j in os.environ.get("TRACKED_JOBS", "").split(",") if j.strip()}


def is_perf_job(job_name: str) -> bool:
    parts = job_name.split("-", 2)
    return len(parts) == 3 and parts[0] == "edp" and parts[2].startswith("perf-")


def dpu_seconds(run: dict) -> float | None:
    """From a Glue JobRun: its DPUSeconds, else execution seconds x capacity; None if neither."""
    if run.get("DPUSeconds") is not None:
        return float(run["DPUSeconds"])
    capacity = run.get("MaxCapacity") or run.get("AllocatedCapacity")
    if run.get("ExecutionTime") is not None and capacity:
        return float(run["ExecutionTime"]) * float(capacity)
    return None


def handle(event: dict, glue=None, cloudwatch=None, sleep=time.sleep) -> dict:
    detail = event.get("detail", {})
    job = str(detail.get("jobName", ""))
    if is_perf_job(job) or job not in tracked_jobs():
        return {"published": False, "reason": "job is not tracked"}
    if glue is None:
        import boto3

        glue = boto3.client("glue", region_name=REGION)
    value = None
    for attempt in range(LOOKUPS):
        run = glue.get_job_run(JobName=job, RunId=detail["jobRunId"])["JobRun"]
        value = dpu_seconds(run)
        if value is not None:
            break
        if attempt < LOOKUPS - 1:
            sleep(LOOKUP_WAIT_SECONDS)
    if value is None:
        return {"published": False, "reason": "the run has no DPU seconds"}
    if cloudwatch is None:
        import boto3

        cloudwatch = boto3.client("cloudwatch", region_name=REGION)
    cloudwatch.put_metric_data(
        Namespace=NAMESPACE,
        MetricData=[{"MetricName": METRIC, "Dimensions": [{"Name": "JobName", "Value": job}],
                     "Value": value, "Unit": "Seconds"}],
    )
    print(f"{job} run {detail['jobRunId']}: {value} DPU-seconds")
    return {"published": True, "job": job, "value": value}


def handler(event, context=None):
    return handle(event)
