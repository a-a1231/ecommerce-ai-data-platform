"""IngestionStack: landing bucket, and the DynamoDB-stream -> landing Lambda."""

from __future__ import annotations

import json

from aws_cdk import Duration, Stack
from aws_cdk import aws_iam as iam
from aws_cdk import aws_lambda as lambda_
from aws_cdk import aws_s3 as s3
from constructs import Construct

from stacks.common import (
    aws_managed,
    keep_logs_14_days,
    plain_bucket,
    retain,
    tag_component,
)
from stages import REPO_ROOT, Stage

LIFECYCLE_FILE = REPO_ROOT / "config" / "s3" / "landing-lifecycle.json"


def lifecycle_rules() -> list[s3.LifecycleRule]:
    """config/s3/landing-lifecycle.json (S3 API shape) -> CDK lifecycle rules."""
    rules = []
    for rule in json.loads(LIFECYCLE_FILE.read_text())["Rules"]:
        prefix = rule.get("Filter", {}).get("Prefix") or None
        rules.append(
            s3.LifecycleRule(
                id=rule["ID"],
                enabled=rule["Status"] == "Enabled",
                prefix=prefix,
                expiration=Duration.days(rule["Expiration"]["Days"]),
                noncurrent_version_expiration=Duration.days(
                    rule["NoncurrentVersionExpiration"]["NoncurrentDays"]
                ),
                abort_incomplete_multipart_upload_after=Duration.days(
                    rule["AbortIncompleteMultipartUpload"]["DaysAfterInitiation"]
                ),
            )
        )
    return rules


class IngestionStack(Stack):
    def __init__(self, scope: Construct, id: str, *, stage: Stage, **kwargs) -> None:
        super().__init__(scope, id, **kwargs)
        tag_component(self, "ingestion")

        plain_bucket(
            self,
            "Landing",
            name=stage.landing_bucket,
            component="landing",
            lifecycle_rules=lifecycle_rules(),
        )

        # The role's permissions live inside the Role (inline_policies), not in a separate
        # AWS::IAM::Policy: a separate policy cannot be imported. Never call grant_* on this role.
        role = iam.Role(
            self,
            "StreamLambdaRole",
            role_name=stage.resource("ddb-stream-lambda-role"),
            assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
            managed_policies=[aws_managed("service-role/AWSLambdaDynamoDBExecutionRole")],
            inline_policies={
                "landing-ddb-write": iam.PolicyDocument(
                    statements=[
                        iam.PolicyStatement(
                            actions=["s3:PutObject"],
                            resources=[f"arn:aws:s3:::{stage.landing_bucket}/ddb/*"],
                        )
                    ]
                )
            },
        )
        tag_component(role, "ddb-stream")

        function = lambda_.Function(
            self,
            "StreamToLanding",
            function_name=stage.resource("ddb-stream-to-landing"),
            runtime=lambda_.Runtime.PYTHON_3_12,
            architecture=lambda_.Architecture.X86_64,
            handler="ddb_stream_to_landing.handler",
            code=lambda_.Code.from_asset(
                str(REPO_ROOT / "lambdas"), exclude=["__pycache__", "*.pyc"]
            ),
            role=role,
            memory_size=256,
            timeout=Duration.seconds(60),
            environment={"LANDING_BUCKET": stage.landing_bucket},
        )
        tag_component(function, "ddb-stream")
        keep_logs_14_days(self, "StreamToLandingLogs",
                          f"/aws/lambda/{stage.resource('ddb-stream-to-landing')}")

        # One mapping per source table (beta only). L1, so CDK adds no policy of its own: the
        # role already reads the streams through the managed policy.
        mappings = []
        for table, stream_arn in stage.ddb_streams:
            mapping = lambda_.CfnEventSourceMapping(
                self,
                f"Stream-{table}",
                function_name=function.function_name,
                event_source_arn=stream_arn,
                enabled=True,
                starting_position="LATEST",
                batch_size=500,
                maximum_batching_window_in_seconds=60,
                maximum_retry_attempts=-1,
                maximum_record_age_in_seconds=-1,
                bisect_batch_on_function_error=False,
                parallelization_factor=1,
            )
            tag_component(mapping, "ddb-stream")
            mappings.append(mapping)

        retain(role, function, *mappings)
