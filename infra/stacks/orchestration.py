"""OrchestrationStack: an SNS topic for alerts, and a rule that sends it every Bronze or Silver
job failure. In beta only, one alarm each on the critical and the warning data quality metrics,
with no action yet (email is Phase 7), and a data quality dashboard.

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

LAYERS = ("bronze", "silver", "gold")
LEVELS = ("critical", "warning")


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
        # The metric has no stage dimension (6 metrics in all, inside the free tier), so the
        # alarms and the dashboard are the account's, in beta. 3 alarm metrics per alarm.
        alarms = [
            self._dq_alarm(stage, "DqCritical", "critical", "A critical DQ check failed."),
            self._dq_alarm(stage, "DqWarning", "warning", "A data quality warning was raised."),
        ]
        self._dq_dashboard(stage, alarms)

    def _dq_alarm(
        self, stage: Stage, id: str, level: str, description: str
    ) -> cloudwatch.Alarm:
        period = Duration.minutes(5)
        total = cloudwatch.MathExpression(
            expression="SUM([bronze, silver, gold])",
            label=f"{level} data quality issues",
            period=period,
            using_metrics={layer: _dq_metric(layer, level, period) for layer in LAYERS},
        )
        alarm = cloudwatch.Alarm(
            self,
            id,
            alarm_name=stage.resource(f"dq-{level}"),
            alarm_description=f"{description} See _dq_results.",
            metric=total,
            threshold=0,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
            evaluation_periods=1,
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING,
        )
        tag_component(alarm, "alerts")
        return alarm

    def _dq_dashboard(self, stage: Stage, alarms: list[cloudwatch.Alarm]) -> None:
        day = Duration.days(1)
        dashboard = cloudwatch.Dashboard(
            self,
            "DqDashboard",
            dashboard_name=stage.resource("data-quality"),
            default_interval=Duration.days(30),
        )
        dashboard.add_widgets(
            cloudwatch.GraphWidget(
                title="DQ issues per day, by layer and level",
                left=[
                    _dq_metric(layer, level, day, label=f"{layer} {level}")
                    for layer in LAYERS
                    for level in LEVELS
                ],
                width=24,
                height=8,
            )
        )
        dashboard.add_widgets(
            cloudwatch.AlarmStatusWidget(title="Data quality alarms", alarms=alarms, width=12),
            cloudwatch.TextWidget(
                markdown=(
                    "**History in Athena:** every result is in "
                    f"`{stage.gold_database}.dq_history`, the daily pass rate in "
                    f"`{stage.gold_database}.dq_daily`."
                ),
                width=12,
            ),
        )
        tag_component(dashboard, "data-quality")


def _dq_metric(
    layer: str, level: str, period: Duration, label: str | None = None
) -> cloudwatch.Metric:
    return cloudwatch.Metric(
        namespace=DQ_NAMESPACE,
        metric_name=DQ_METRIC,
        dimensions_map={"Layer": layer, "Level": level},
        statistic="Sum",
        period=period,
        label=label,
    )
