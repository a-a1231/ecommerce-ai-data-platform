"""Helpers shared by the stacks."""

from __future__ import annotations

from aws_cdk import RemovalPolicy, Tags
from aws_cdk import aws_iam as iam
from aws_cdk import aws_s3 as s3
from constructs import Construct

DQ_NAMESPACE = "EDP/DataQuality"  # glue/dq_alerts.py
DQ_METRIC = "DQIssues"
FRESHNESS_METRIC = "SilverLoadSuccess"  # glue/dq_alerts.py
FRESHNESS_TABLE = "orders"
# Glue job size, explicit on every job. G.1X x 2 is the minimum (decision D1). The nightly jobs
# (Bronze, Silver, maintenance) run FLEX: cheaper, may start later; perf jobs stay STANDARD.
WORKER_TYPE = "G.1X"
WORKER_COUNT = 2
EXEC_FLEX = "FLEX"
EXEC_STANDARD = "STANDARD"
SILVER_CONCURRENT_RUNS = 4  # silver_gold runs the Silver loads 4 at a time (pool glue_silver)
JOBS_NAMESPACE = "EDP/Jobs"  # lambdas/job_metrics.py
JOBS_METRIC = "JobDpuRatio"
AI_NAMESPACE = "EDP/AI"  # scripts/ai_monitoring.py
AI_METRIC = "MonitoringBreaches"


def put_dq_metric_statement() -> iam.PolicyStatement:
    """PutMetricData has no resource-level permissions, so the namespace condition is the limit."""
    return iam.PolicyStatement(
        actions=["cloudwatch:PutMetricData"],
        resources=["*"],
        conditions={"StringEquals": {"cloudwatch:namespace": DQ_NAMESPACE}},
    )


def put_metric_statement(namespace: str) -> iam.PolicyStatement:
    """PutMetricData has no resource-level permissions, so the namespace condition is the limit."""
    return iam.PolicyStatement(
        actions=["cloudwatch:PutMetricData"],
        resources=["*"],
        conditions={"StringEquals": {"cloudwatch:namespace": namespace}},
    )


def tag_component(construct: Construct, component: str) -> None:
    """project and stage come from the stack; every resource gets its own component tag."""
    Tags.of(construct).add("component", component)


def tag_workload(construct: Construct, workload: str) -> None:
    """The cost allocation tag: what a Glue job or state machine's bill belongs to (bronze,
    silver, gold, backfill, recovery, perf, maintenance, metadata). Activate it under Billing and
    Cost Management > Cost allocation tags."""
    Tags.of(construct).add("workload", workload)


def retain(*resources) -> None:
    """Keep the real resource if it ever leaves the stack. CloudFormation import also needs a
    deletion policy on everything it imports."""
    for resource in resources:
        resource.apply_removal_policy(RemovalPolicy.RETAIN)


def aws_managed(name: str) -> iam.IManagedPolicy:
    return iam.ManagedPolicy.from_aws_managed_policy_name(name)


def plain_bucket(
    scope: Construct,
    id: str,
    *,
    name: str,
    component: str,
    lifecycle_rules: list[s3.LifecycleRule] | None = None,
    enforce_ssl: bool = False,
) -> s3.Bucket:
    """A bucket exactly like the beta ones: SSE-S3, no public access, owner-enforced, no
    versioning, no bucket policy, kept when the stack is deleted, never emptied by CDK.
    enforce_ssl=True (new buckets only) adds the bucket policy that denies non-TLS requests."""
    bucket = s3.Bucket(
        scope,
        id,
        bucket_name=name,
        encryption=s3.BucketEncryption.S3_MANAGED,
        block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
        object_ownership=s3.ObjectOwnership.BUCKET_OWNER_ENFORCED,
        enforce_ssl=enforce_ssl,  # True adds a bucket policy, which the beta buckets lack
        versioned=False,
        removal_policy=RemovalPolicy.RETAIN,
        auto_delete_objects=False,
        lifecycle_rules=lifecycle_rules,
        transition_default_minimum_object_size=(
            s3.TransitionDefaultMinimumObjectSize.ALL_STORAGE_CLASSES_128_K
        ),
    )
    tag_component(bucket, component)
    return bucket
