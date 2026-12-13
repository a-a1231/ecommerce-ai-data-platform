"""Job cost alarms: "a Glue job's runtime or cost jumps well above its usual".

A Lambda (lambdas/job_metrics.py) puts the DPU-seconds of each finished run of the tracked jobs on
a CloudWatch metric (one metric per job); one alarm per job fires [MEDIUM] if a run used more than
its limit. DPU-seconds are runtime x DPUs, and cost is DPU-hours x $0.44, so a longer run and a
bigger run both raise it. Perf jobs are not tracked. Free tier: 3 custom metrics + 3 alarms, which
brings the account to exactly 10 and 10; nothing here is a paid service.
"""

from __future__ import annotations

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
    put_metric_statement,
    tag_component,
)
from stages import REPO_ROOT, Stage

# job suffix -> (most DPU-seconds a run may use, what a normal run uses). The limits are 2.5 to 5
# times the normal runs of 13 Dec (docs/numbers/p5-baseline.md): Bronze 133-295 (one 483), Silver
# 243-390; the maintenance job has no history yet, so its limit is a first guess (15 minutes).
LIMITS = {
    "bronze-load": (1000, "about 200"),
    "silver-load": (1200, "about 310"),
    "maintenance": (1800, "not known yet"),
}


def tracked_jobs(stage: Stage) -> list[str]:
    return [stage.resource(suffix) for suffix in LIMITS]


def add_job_metrics(scope: Construct, stage: Stage, topic: sns.ITopic) -> None:
    jobs = tracked_jobs(stage)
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
        environment={"TRACKED_JOBS": ",".join(jobs)},
    )
    tag_component(function, "alerts")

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

    for suffix, (limit, usual) in LIMITS.items():
        job = stage.resource(suffix)
        alarm = cloudwatch.Alarm(
            scope,
            "JobDpu" + "".join(part.capitalize() for part in suffix.split("-")),
            alarm_name=stage.resource(f"medium-job-{suffix}-dpu"),
            alarm_description=(
                f"[MEDIUM] A run of {job} used more than {limit} DPU-seconds "
                f"(usual: {usual}): its runtime or cost jumped. See the run in Glue."
            ),
            metric=cloudwatch.Metric(
                namespace=JOBS_NAMESPACE,
                metric_name=JOBS_METRIC,
                dimensions_map={"JobName": job},
                statistic="Maximum",
                period=Duration.hours(1),
            ),
            threshold=limit,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
            evaluation_periods=1,
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING,
        )
        alarm.add_alarm_action(cw_actions.SnsAction(topic))
        tag_component(alarm, "alerts")
