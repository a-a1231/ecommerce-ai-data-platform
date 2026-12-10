"""OrchestrationStack: an SNS topic for alerts, and a rule that sends it every Bronze or Silver
job failure.

A plain CloudWatch metric alarm would need --enable-metrics on the job and still miss a script
that crashes before Spark starts. The Glue job state-change event covers every failure.
"""

from __future__ import annotations

from aws_cdk import Stack
from aws_cdk import aws_events as events
from aws_cdk import aws_events_targets as targets
from aws_cdk import aws_sns as sns
from constructs import Construct

from stacks.common import tag_component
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
