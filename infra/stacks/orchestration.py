"""OrchestrationStack: an SNS topic for alerts, and everything that publishes to it.

HIGH (a person acts now): any Glue job edp-<stage>-* FAILED, TIMEOUT or STOPPED (an EventBridge
rule, not an alarm: it also covers a script that dies before Spark starts); the critical data quality alarm;
Silver orders not loaded for more than 26 h (the Silver job puts a metric on success; missing data
counts as breaching, so a job that never runs alarms too).
MEDIUM (look today): Lambda errors in the DynamoDB stream function; DMS CDC latency over 15 min
(missing data is fine: DMS only runs in sessions); a DMS task that failed (EventBridge rule);
Airflow tasks that failed after their retries publish to the topic themselves (airflow/dags/
edp_alerts.py), no alarm.
Alarm and event messages start with [HIGH] or [MEDIUM]. A CloudWatch alarm's email subject is
fixed by AWS ('ALARM: "<alarm name>"'), so the new alarms carry the level in their name.
The email address is not in git: set EDP_ALERT_EMAIL when deploying (beta from the laptop).
MEDIUM: a Glue run of Bronze, Silver or the maintenance job used far more DPU-seconds than usual
(stacks/job_metrics.py; perf jobs excluded).
MEDIUM, beta: the weekly AI monitoring breached (feature drift or search recall@5).
Alarms follow Stage.alarms and Stage.silver_nightly; the account keeps to 10.
"""

from __future__ import annotations

import os

from aws_cdk import Duration, Stack
from aws_cdk import aws_cloudwatch as cloudwatch
from aws_cdk import aws_cloudwatch_actions as cw_actions
from aws_cdk import aws_events as events
from aws_cdk import aws_events_targets as targets
from aws_cdk import aws_iam as iam
from aws_cdk import aws_sns as sns
from aws_cdk import aws_sns_subscriptions as subscriptions
from constructs import Construct

from stacks.common import (
    AI_METRIC,
    AI_NAMESPACE,
    DQ_METRIC,
    DQ_NAMESPACE,
    FRESHNESS_METRIC,
    FRESHNESS_TABLE,
    tag_component,
)
from stacks.funnel import add_funnel
from stacks.glue_run import add_glue_run
from stacks.job_metrics import add_job_metrics
from stages import Stage

LAYERS = ("bronze", "silver", "gold")
LEVELS = ("critical", "warning")


class OrchestrationStack(Stack):
    def __init__(self, scope: Construct, id: str, *, stage: Stage, **kwargs) -> None:
        super().__init__(scope, id, **kwargs)
        tag_component(self, "orchestration")

        topic = sns.Topic(self, "Alerts", topic_name=stage.resource("alerts"))
        tag_component(topic, "alerts")

        # CloudWatch alarms publish as the service principal. A topic policy that has any statement
        # (the EventBridge rules add one) replaces SNS's default policy, so this statement is what
        # lets the alarms in. Limited to this account and to this stage's alarms.
        topic.add_to_resource_policy(
            iam.PolicyStatement(
                sid="CloudWatchAlarmsPublish",
                principals=[iam.ServicePrincipal("cloudwatch.amazonaws.com")],
                actions=["sns:Publish"],
                resources=[topic.topic_arn],
                conditions={
                    "StringEquals": {"aws:SourceAccount": stage.account},
                    "ArnLike": {
                        "aws:SourceArn": f"arn:aws:cloudwatch:{stage.region}:{stage.account}"
                        f":alarm:edp-{stage.name}-*"
                    },
                },
            )
        )

        email = os.environ.get("EDP_ALERT_EMAIL")  # not in git; AWS mails a confirmation link
        if email and stage.name == "beta":
            # Beta's first subscription was never confirmed, so SNS dropped it after 3 days while
            # CloudFormation still lists it (it will not create it again). A new logical id makes
            # CloudFormation create a fresh one, and the id no longer carries the address.
            sns.Subscription(
                self, "AlertsEmail", topic=topic, protocol=sns.SubscriptionProtocol.EMAIL,
                endpoint=email,
            )
        elif email:  # gamma and prod keep the construct (and the confirmed gamma subscription)
            topic.add_subscription(subscriptions.EmailSubscription(email))

        classifier, _ = add_glue_run(self, stage, topic)
        rule = events.Rule(
            self,
            "LoadFailed",
            rule_name=stage.resource("load-failed"),
            description=f"[HIGH] any edp-{stage.name}-* Glue job failed, timed out or was stopped",
            event_pattern=events.EventPattern(
                source=["aws.glue"],
                detail_type=["Glue Job State Change"],
                detail={
                    "jobName": events.Match.prefix(f"edp-{stage.name}-"),
                    "state": ["FAILED", "TIMEOUT", "STOPPED"],
                },
            ),
        )
        # The Lambda publishes the [HIGH] message, except for runs the state machine started
        # (--edp_managed): it retries those and alerts for itself, so a transient blip is silent.
        rule.add_target(targets.LambdaFunction(classifier))
        tag_component(rule, "alerts")

        if stage.job_alarms:
            add_job_metrics(self, stage, topic)
        if stage.funnel:
            add_funnel(self, stage, topic)
        if stage.alarms or stage.silver_nightly:
            self._alarms(stage, topic)

        if stage.name != "beta":
            return
        # The metric has no stage dimension (6 metrics in all, inside the free tier), so the
        # alarms and the dashboard are the account's, in beta. 3 alarm metrics per alarm.
        alarms = [
            self._dq_alarm(
                stage, "DqCritical", "critical", "[HIGH] A critical DQ check failed.", topic
            ),
            self._dq_alarm(stage, "DqWarning", "warning", "A data quality warning was raised."),
        ]
        self._dq_dashboard(stage, alarms)
        self._ai_monitoring_alarm(stage, topic)

    def _ai_monitoring_alarm(self, stage: Stage, topic: sns.ITopic) -> None:
        """MEDIUM: the weekly AI monitoring run (scripts/ai_monitoring.py) found a feature outside
        its band, or table search recall@5 below 0.90. The run puts the number of breaches."""
        alarm = cloudwatch.Alarm(
            self,
            "AiMonitoring",
            alarm_name=stage.resource("medium-ai-monitoring"),
            alarm_description=(
                "[MEDIUM] AI monitoring: a feature drifted outside its band or table search "
                f"recall@5 is below 0.90. See {stage.features_database}.ai_monitoring."
            ),
            metric=cloudwatch.Metric(
                namespace=AI_NAMESPACE, metric_name=AI_METRIC, statistic="Maximum",
                period=Duration.days(1),
            ),
            threshold=0,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
            evaluation_periods=1,
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING,
        )
        alarm.add_alarm_action(cw_actions.SnsAction(topic))
        tag_component(alarm, "monitoring")

    def _dq_alarm(
        self, stage: Stage, id: str, level: str, description: str,
        topic: sns.ITopic | None = None,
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
        if topic is not None:
            alarm.add_alarm_action(cw_actions.SnsAction(topic))
        tag_component(alarm, "alerts")
        return alarm

    def _alarms(self, stage: Stage, topic: sns.ITopic) -> None:
        action = cw_actions.SnsAction(topic)

        def alarm(id, name, description, metric, *, threshold, operator, missing, periods=1,
                  datapoints=None):
            a = cloudwatch.Alarm(
                self, id, alarm_name=stage.resource(name), alarm_description=description,
                metric=metric, threshold=threshold, comparison_operator=operator,
                evaluation_periods=periods, datapoints_to_alarm=datapoints,
                treat_missing_data=missing,
            )
            a.add_alarm_action(action)
            tag_component(a, "alerts")
            return a

        # HIGH: Silver orders loaded within 26 h. One datapoint per success; 26 hourly periods
        # with none (missing counts as breaching) is more than 26 h.
        if stage.silver_nightly:
            alarm(
                "SilverOrdersStale", "high-silver-orders-stale",
                "[HIGH] Silver orders has not been loaded for more than 26 hours.",
                cloudwatch.Metric(
                    namespace=DQ_NAMESPACE, metric_name=FRESHNESS_METRIC, statistic="Sum",
                    dimensions_map={"Stage": stage.name, "Table": FRESHNESS_TABLE},
                    period=Duration.hours(1),
                ),
                threshold=1, operator=cloudwatch.ComparisonOperator.LESS_THAN_THRESHOLD,
                missing=cloudwatch.TreatMissingData.BREACHING, periods=26, datapoints=26,
            )
        if not stage.alarms:
            return
        # MEDIUM: the DynamoDB stream function threw an error in the last 5 minutes.
        alarm(
            "StreamLambdaErrors", "medium-ddb-stream-errors",
            "[MEDIUM] The DynamoDB stream Lambda had errors; its batches retry, check the logs.",
            cloudwatch.Metric(
                namespace="AWS/Lambda", metric_name="Errors", statistic="Sum",
                dimensions_map={"FunctionName": stage.resource("ddb-stream-to-landing")},
                period=Duration.minutes(5),
            ),
            threshold=0, operator=cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
            missing=cloudwatch.TreatMissingData.NOT_BREACHING,
        )
        if not stage.dms_tasks:
            return
        # MEDIUM: DMS CDC latency over 15 minutes (900 s), worst of the tasks and both ends.
        period = Duration.minutes(5)
        parts = {}
        for i, (instance, task) in enumerate(stage.dms_tasks):
            for end in ("Source", "Target"):
                parts[f"{end[0].lower()}{i}"] = cloudwatch.Metric(
                    namespace="AWS/DMS", metric_name=f"CDCLatency{end}", statistic="Maximum",
                    dimensions_map={
                        "ReplicationInstanceIdentifier": instance,
                        "ReplicationTaskIdentifier": task,
                    },
                    period=period,
                )
        alarm(
            "DmsCdcLatency", "medium-dms-cdc-latency",
            "[MEDIUM] DMS CDC latency is over 15 minutes.",
            cloudwatch.MathExpression(
                expression=f"MAX([{', '.join(parts)}])", label="CDC latency (s)",
                period=period, using_metrics=parts,
            ),
            threshold=900, operator=cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
            missing=cloudwatch.TreatMissingData.NOT_BREACHING,
        )
        # MEDIUM: a DMS task failed. No CloudWatch metric says so; the DMS event does.
        field = events.EventField.from_path
        rule = events.Rule(
            self, "DmsTaskFailed", rule_name=stage.resource("dms-task-failed"),
            description="[MEDIUM] a DMS replication task failed",
            event_pattern=events.EventPattern(
                source=["aws.dms"],
                detail_type=["DMS Replication Task State Change"],
                detail={"eventType": ["REPLICATION_TASK_FAILED"]},
            ),
        )
        rule.add_target(
            targets.SnsTopic(
                topic,
                message=events.RuleTargetInput.from_text(
                    f"[MEDIUM] DMS task failed: {field('$.detail.detailMessage')} "
                    f"({field('$.resources[0]')})"
                ),
            )
        )
        tag_component(rule, "alerts")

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
