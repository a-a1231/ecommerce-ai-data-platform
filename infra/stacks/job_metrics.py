"""Job cost alarm: "a Glue job's runtime or cost jumps well above its usual".

A Lambda (lambdas/job_metrics.py) puts ONE metric per finished run of a tracked job: its DPU-seconds
divided by the job's usual (config/jobs/usual_dpu_seconds.json). ONE alarm fires [MEDIUM] when the
ratio is above the config's limit (2.0). DPU-seconds are runtime x DPUs, and cost is DPU-hours x
$0.44, so a longer run and a bigger run both raise it. Perf jobs are not tracked.
Free tier: 1 custom metric and 1 alarm; nothing here is a paid service.
"""

from __future__ import annotations

import json

from aws_cdk import Duration
from aws_cdk import aws_cloudwatch as cloudwatch
from aws_cdk import aws_cloudwatch_actions as cw_actions
from aws_cdk import aws_events as events
from aws_cdk import aws_events_targets as targets
from aws_cdk import aws_iam as iam
from aws_cdk import aws_lambda as lambda_
from aws_cdk import aws_sns as sns
from constructs import Construct

from stacks.common import (
    JOBS_METRIC,
    JOBS_NAMESPACE,
    aws_managed,
    keep_logs_14_days,
    put_metric_statement,
    tag_component,
)
from stages import REPO_ROOT, Stage

USUAL_FILE = REPO_ROOT / "config" / "jobs" / "usual_dpu_seconds.json"


def load_usual(stage: Stage) -> tuple[dict[str, float], float]:
    """({job name: usual DPU-seconds}, ratio limit) from the config file. The usual values are the
    normal runs of 13 Dec (docs/numbers/p5-baseline.md); the maintenance job has no history yet."""
    cfg = json.loads(USUAL_FILE.read_text())
    usual = {stage.resource(suffix): float(v) for suffix, v in cfg["usual_dpu_seconds"].items()}
    return usual, float(cfg["ratio_limit"])


def add_job_metrics(scope: Construct, stage: Stage, topic: sns.ITopic) -> None:
    usual, ratio_limit = load_usual(stage)
    jobs = list(usual)
    job_arns = [f"arn:aws:glue:{stage.region}:{stage.account}:job/{job}" for job in jobs]
    role = iam.Role(
        scope,
        "JobMetricsRole",
        role_name=stage.resource("job-metrics-role"),
        assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
        managed_policies=[aws_managed("service-role/AWSLambdaBasicExecutionRole")],
        inline_policies={
            "job-metrics": iam.PolicyDocument(
                statements=[
                    iam.PolicyStatement(actions=["glue:GetJobRun"], resources=job_arns),
                    put_metric_statement(JOBS_NAMESPACE),
                ]
            )
        },
    )
    tag_component(role, "alerts")
    function = lambda_.Function(
        scope,
        "JobMetrics",
        function_name=stage.resource("job-metrics"),
        runtime=lambda_.Runtime.PYTHON_3_12,
        architecture=lambda_.Architecture.X86_64,
        handler="job_metrics.handler",
        code=lambda_.Code.from_asset(
            str(REPO_ROOT / "lambdas"), exclude=["__pycache__", "*.pyc"]
        ),
        role=role,
        memory_size=128,
        timeout=Duration.seconds(30),
        environment={"USUAL_DPU_SECONDS": json.dumps(usual, sort_keys=True)},
    )
    tag_component(function, "alerts")
    keep_logs_14_days(scope, "JobMetricsLogs", f"/aws/lambda/{stage.resource('job-metrics')}")

    # only the tracked jobs, by exact name: a perf job never reaches the Lambda
    rule = events.Rule(
        scope,
        "JobSucceeded",
        rule_name=stage.resource("job-succeeded"),
        description="a tracked Glue job finished: record its DPU-seconds for the cost alarms",
        event_pattern=events.EventPattern(
            source=["aws.glue"],
            detail_type=["Glue Job State Change"],
            detail={"jobName": jobs, "state": ["SUCCEEDED"]},
        ),
    )
    rule.add_target(targets.LambdaFunction(function))
    tag_component(rule, "alerts")

    alarm = cloudwatch.Alarm(
        scope,
        "JobDpuRatio",
        alarm_name=stage.resource("medium-job-dpu-ratio"),
        alarm_description=(
            f"[MEDIUM] A Glue run of {', '.join(jobs)} used more than {ratio_limit:g} times its "
            "usual DPU-seconds: its runtime or cost jumped. The job and run are in the log of "
            f"{stage.resource('job-metrics')}."
        ),
        metric=cloudwatch.Metric(
            namespace=JOBS_NAMESPACE,
            metric_name=JOBS_METRIC,
            statistic="Maximum",
            period=Duration.hours(1),
        ),
        threshold=ratio_limit,
        comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
        evaluation_periods=1,
        treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING,
    )
    alarm.add_alarm_action(cw_actions.SnsAction(topic))
    tag_component(alarm, "alerts")
