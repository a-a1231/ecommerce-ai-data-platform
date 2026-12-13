"""Put ONE metric per finished Glue run of a tracked job: its DPU-seconds divided by what that job
usually uses (runtime x DPUs, so a longer run and a bigger run both raise it). One alarm in
edp-<stage>-orchestration fires [MEDIUM] when the ratio is above 2.0.

Triggered by the EventBridge rule edp-<stage>-job-succeeded: Glue "state change" events of the
tracked jobs only. The usual values are config/jobs/usual_dpu_seconds.json,
passed in the environment (USUAL_DPU_SECONDS, JSON: job name -> DPU-seconds); its keys are the
tracked jobs. Perf jobs are never tracked, so a perf run neither writes the metric nor can raise the
alarm. One custom metric in all (the free tier holds 10; the data quality ones use 7); it has no
dimension, so the run that raised it is in this function's log.
Nothing outside the standard library at module level except boto3 inside the handler.
"""

from __future__ import annotations

import json
import os
import time

REGION = os.environ.get("AWS_REGION", "us-east-1")
NAMESPACE = "EDP/Jobs"  # keep in step with stacks/common.py JOBS_NAMESPACE
METRIC = "JobDpuRatio"
LOOKUPS = 4  # DPUSeconds can be missing for a moment after the state change
LOOKUP_WAIT_SECONDS = 5


def usual_dpu_seconds() -> dict[str, float]:
    """Job name -> what a normal run uses, from the environment the stack sets."""
    usual = json.loads(os.environ.get("USUAL_DPU_SECONDS", "{}"))
    return {job: float(seconds) for job, seconds in usual.items()}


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
    usual = usual_dpu_seconds().get(job)
    if is_perf_job(job) or not usual:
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
    ratio = round(value / usual, 3)
    cloudwatch.put_metric_data(
        Namespace=NAMESPACE,
        MetricData=[{"MetricName": METRIC, "Value": ratio, "Unit": "None"}],
    )
    print(f"{job} run {detail['jobRunId']}: {value} DPU-seconds, usual {usual}, ratio {ratio}")
    return {"published": True, "job": job, "value": value, "ratio": ratio}


def handler(event, context=None):
    return handle(event)
