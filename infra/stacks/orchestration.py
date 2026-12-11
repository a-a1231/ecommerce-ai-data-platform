"""OrchestrationStack: an SNS topic for alerts, and a rule that sends it every Bronze or Silver
job failure. In beta only, one alarm on the critical data quality metric, with no action yet
(email is Phase 7).

A plain CloudWatch metric alarm would need --enable-metrics on the job and still miss a script
that crashes before Spark starts. The Glue job state-change event covers every failure.
"""

from __future__ import annotations

from aws_cdk import Duration, Stack
from aws_cdk import aws_cloudwatch as cloudwatch
from aws_cdk import aws_events as events
from aws_cdk import aws_events_targets as targets
from aws_cdk import aws_sns as sns
from constructs import Construct

from stacks.common import DQ_METRIC, DQ_NAMESPACE, tag_component
from stages import Stage


class OrchestrationStack(Stack):
    def __init__(self, scope: Construct, id: str, *, stage: Stage, **kwargs) -> None:
        super().__init__(scope, id, **kwargs)
        tag_component(self, "orchestration")

        topic = sns.Topic(self, "Alerts", topic_name=stage.resource("alerts"))
        tag_component(topic, "alerts")

        rule = events.Rule(
            self,
            "LoadFailed",
            rule_name=stage.resource("load-failed"),
            description=f"{stage.glue_job} or {stage.silver_job} failed or timed out",
            event_pattern=events.EventPattern(
                source=["aws.glue"],
                detail_type=["Glue Job State Change"],
                detail={
                    "jobName": [stage.glue_job, stage.silver_job],
                    "state": ["FAILED", "TIMEOUT"],
                },
            ),
        )
        rule.add_target(targets.SnsTopic(topic))
        tag_component(rule, "alerts")


        if stage.name != "beta":
            return
        # The metric has no stage dimension (6 metrics in all, inside the free tier), so there is
        # one alarm for the account, in beta. 3 alarm metrics.
        period = Duration.minutes(5)
        critical = cloudwatch.MathExpression(
            expression="SUM([bronze, silver, gold])",
            label="critical data quality issues",
            period=period,
            using_metrics={
                layer: cloudwatch.Metric(
                    namespace=DQ_NAMESPACE,
                    metric_name=DQ_METRIC,
                    dimensions_map={"Layer": layer, "Level": "critical"},
                    statistic="Sum",
                    period=period,
                )
                for layer in ("bronze", "silver", "gold")
            },
        )
        alarm = cloudwatch.Alarm(
            self,
            "DqCritical",
            alarm_name=stage.resource("dq-critical"),
            alarm_description="A critical data quality check failed. See _dq_results.",
            metric=critical,
            threshold=0,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
            evaluation_periods=1,
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING,
        )
        tag_component(alarm, "alerts")
