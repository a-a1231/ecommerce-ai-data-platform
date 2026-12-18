"""The live funnel (docs/funnel.md): a DynamoDB table, a writer Lambda and one alarm. Beta only.

scripts/lambda_forwarder.py reads Kafka funnel_metrics and invokes edp-<stage>-funnel-writer
(lambdas/funnel_writer.py), which upserts the rows into edp-<stage>-funnel-live and puts one metric,
EDP/Funnel MobileCheckoutToOrder (order / checkout for mobile, per minute). The alarm
edp-<stage>-mobile-checkout-to-order fires when its minimum is under 0.40 for 2 of 2 minutes
(the generator's anomaly: mobile conversion drops to 15%). Missing data is fine: no data, no alarm.
Free tier: 5 RCU + 5 WCU, 1 custom metric, 1 alarm, a Lambda that runs a few minutes a day.
"""

from __future__ import annotations

from aws_cdk import Duration, RemovalPolicy
from aws_cdk import aws_cloudwatch as cloudwatch
from aws_cdk import aws_cloudwatch_actions as cw_actions
from aws_cdk import aws_dynamodb as dynamodb
from aws_cdk import aws_iam as iam
from aws_cdk import aws_lambda as lambda_
from aws_cdk import aws_logs as logs
from aws_cdk import aws_sns as sns
from constructs import Construct

from stacks.common import put_metric_statement, tag_component, tag_workload
from stages import REPO_ROOT, Stage

FUNNEL_NAMESPACE = "EDP/Funnel"  # lambdas/funnel_writer.py
FUNNEL_METRIC = "MobileCheckoutToOrder"
ALARM_THRESHOLD = 0.40


def add_funnel(scope: Construct, stage: Stage, topic: sns.ITopic) -> None:
    table_name = stage.resource("funnel-live")
    function_name = stage.resource("funnel-writer")

    table = dynamodb.Table(
        scope,
        "FunnelLive",
        table_name=table_name,
        partition_key=dynamodb.Attribute(name="pk", type=dynamodb.AttributeType.STRING),
        sort_key=dynamodb.Attribute(name="sk", type=dynamodb.AttributeType.STRING),
        billing_mode=dynamodb.BillingMode.PROVISIONED,
        read_capacity=5,
        write_capacity=5,
        time_to_live_attribute="expires_at",
        removal_policy=RemovalPolicy.DESTROY,
    )

    log_group = logs.LogGroup(
        scope,
        "FunnelWriterLogs",
        log_group_name=f"/aws/lambda/{function_name}",
        retention=logs.RetentionDays.ONE_WEEK,
        removal_policy=RemovalPolicy.DESTROY,
    )
    role = iam.Role(
        scope,
        "FunnelWriterRole",
        role_name=stage.resource("funnel-writer-role"),
        assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
        inline_policies={
            "funnel-writer": iam.PolicyDocument(
                statements=[
                    iam.PolicyStatement(actions=["dynamodb:PutItem"], resources=[table.table_arn]),
                    put_metric_statement(FUNNEL_NAMESPACE),
                    iam.PolicyStatement(
                        actions=["logs:CreateLogStream", "logs:PutLogEvents"],
                        resources=[log_group.log_group_arn, f"{log_group.log_group_arn}:*"],
                    ),
                ]
            )
        },
    )
    function = lambda_.Function(
        scope,
        "FunnelWriter",
        function_name=function_name,
        runtime=lambda_.Runtime.PYTHON_3_12,
        architecture=lambda_.Architecture.X86_64,
        handler="funnel_writer.handler",
        code=lambda_.Code.from_asset(str(REPO_ROOT / "lambdas"), exclude=["__pycache__", "*.pyc"]),
        role=role,
        memory_size=128,
        timeout=Duration.seconds(60),
        log_group=log_group,
        environment={"FUNNEL_TABLE": table_name},
    )

    alarm = cloudwatch.Alarm(
        scope,
        "MobileCheckoutToOrder",
        alarm_name=stage.resource("mobile-checkout-to-order"),
        alarm_description=(
            "Mobile checkout to order conversion was under 40% for 2 minutes in a row "
            "(order / checkout, one-minute windows from the Flink funnel job)."
        ),
        metric=cloudwatch.Metric(
            namespace=FUNNEL_NAMESPACE,
            metric_name=FUNNEL_METRIC,
            statistic="Minimum",
            period=Duration.minutes(1),
        ),
        threshold=ALARM_THRESHOLD,
        comparison_operator=cloudwatch.ComparisonOperator.LESS_THAN_THRESHOLD,
        evaluation_periods=2,
        datapoints_to_alarm=2,
        treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING,
    )
    alarm.add_alarm_action(cw_actions.SnsAction(topic))

    for resource in (table, log_group, role, function):
        tag_component(resource, "funnel")
        tag_workload(resource, "funnel")
    tag_component(alarm, "alerts")
    tag_workload(alarm, "funnel")
