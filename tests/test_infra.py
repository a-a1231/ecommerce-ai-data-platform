"""Tests for the CDK app in infra/. They only synthesize templates: no AWS access.

The "beta matches" tests hold the values read from the live beta resources (2026-12-08), because
the next step imports those resources into these stacks. If a value here changes, the real
resource has to change with it, or the import will not match.
"""

from __future__ import annotations

import json
import re
import shutil
import sys
from pathlib import Path

import pytest

import dq_alerts
from stages import ACCOUNT, BETA, GAMMA, PROD, REPO_ROOT, STAGES

pytest.importorskip("aws_cdk")
pytestmark = pytest.mark.skipif(not shutil.which("node"), reason="CDK needs node (jsii)")

LANDING_LIFECYCLE = json.loads((REPO_ROOT / "config/s3/landing-lifecycle.json").read_text())
COMPONENTS = ("ingestion", "lakehouse", "orchestration")

# Every IAM statement we write or generate is checked for "*". These are the only wildcard
# resources allowed, each with its reason. Empty on purpose: nothing needs one.
ALLOWED_WILDCARD_RESOURCES: dict[str, str] = {
    "TrainReorderRole": "ecr:GetAuthorizationToken cannot be limited to a repository (the "
                        "SageMaker training job pulls AWS's scikit-learn image with it)",
}

TAGGABLE = {
    "AWS::S3::Bucket",
    "AWS::IAM::Role",
    "AWS::Lambda::Function",
    "AWS::Lambda::EventSourceMapping",
    "AWS::Glue::Job",  # AWS::Glue::Database has no Tags property in CloudFormation
    "AWS::SageMaker::FeatureGroup",
    "AWS::SageMaker::Pipeline",
    "AWS::SNS::Topic",
    "AWS::Events::Rule",
    "AWS::Athena::WorkGroup",
    "AWS::CloudWatch::Alarm",
    "AWS::CloudWatch::Dashboard",
}
DQ_METRIC_STATEMENT = {
    "Action": "cloudwatch:PutMetricData",
    "Effect": "Allow",
    "Resource": "*",  # PutMetricData has no resource-level permissions
    "Condition": {"StringEquals": {"cloudwatch:namespace": "EDP/DataQuality"}},
}
FUNNEL_METRIC_STATEMENT = {  # the funnel writer: limited by its namespace
    "Action": "cloudwatch:PutMetricData",
    "Effect": "Allow",
    "Resource": "*",
    "Condition": {"StringEquals": {"cloudwatch:namespace": "EDP/Funnel"}},
}
# Resources CDK adds for BucketDeployment: its helper function and role, no choice of ours.
HELPER_PREFIX = "CustomCDKBucketDeployment"
JOBS_METRIC_STATEMENT = {  # the job-metrics Lambda: limited by its namespace instead
    "Action": "cloudwatch:PutMetricData",
    "Effect": "Allow",
    "Resource": "*",
    "Condition": {"StringEquals": {"cloudwatch:namespace": "EDP/Jobs"}},
}


@pytest.fixture(scope="module")
def templates(tmp_path_factory) -> dict[str, dict]:
    from aws_cdk.assertions import Template

    from app import build_app

    app = build_app(outdir=str(tmp_path_factory.mktemp("cdk-out")))
    return {
        stack.stack_name: Template.from_stack(stack).to_json()
        for stack in app.node.children
        if hasattr(stack, "stack_name")
    }


def resources(templates, stack, type_) -> dict[str, dict]:
    """Without CDK's log retention helper (LogRetention*), which has its own tests below."""
    return {k: v for k, v in templates[stack]["Resources"].items()
            if v["Type"] == type_ and not k.startswith("LogRetention")}


def one(templates, stack, type_) -> dict:
    found = resources(templates, stack, type_)
    assert len(found) == 1, f"{stack}: expected one {type_}, found {len(found)}"
    return next(iter(found.values()))


def named(templates, stack, type_, key, value) -> tuple[str, dict]:
    """The one resource of this type whose property `key` equals value."""
    found = [
        (name, res)
        for name, res in resources(templates, stack, type_).items()
        if res["Properties"].get(key) == value
    ]
    assert len(found) == 1, f"{stack}: expected one {type_} with {key}={value}, got {len(found)}"
    return found[0]


def glue_db(templates, stack, name) -> dict:
    found = [
        r
        for r in resources(templates, stack, "AWS::Glue::Database").values()
        if r["Properties"]["DatabaseInput"]["Name"] == name
    ]
    assert len(found) == 1, name
    return found[0]["Properties"]


def as_dict(tags) -> dict[str, str]:
    if isinstance(tags, dict):
        return tags
    return {t["Key"]: t["Value"] for t in tags or []}


def logical_name(where: str) -> str:
    """A CDK logical id without its 8-hex hash: TrainReorderRole0C2D8707 -> TrainReorderRole."""
    return re.sub(r"[0-9A-F]{8}$", "", where)


def statements(template: dict) -> list[tuple[str, dict]]:
    """Every IAM/resource-policy statement in a template, with where it lives."""
    out = []
    for name, res in template["Resources"].items():
        props = res.get("Properties", {})
        if res["Type"] == "AWS::IAM::Role":
            for policy in props.get("Policies", []):
                out += [(name, s) for s in policy["PolicyDocument"]["Statement"]]
        elif res["Type"] in ("AWS::IAM::Policy", "AWS::SNS::TopicPolicy", "AWS::S3::BucketPolicy"):
            out += [(name, s) for s in props["PolicyDocument"]["Statement"]]
    return out


def as_list(value) -> list:
    return value if isinstance(value, list) else [value]


# ---------- shape of the app ----------
def test_nine_stage_stacks_plus_beta_search_and_the_account_stack(templates):
    expected = {f"edp-{s.name}-{c}" for s in STAGES for c in COMPONENTS} | {
        "edp-account", "edp-beta-search"}  # the search stack is beta only (infra/stacks/search.py)
    assert set(templates) == expected


@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_names_carry_the_stage(templates, stage):
    n = stage.name
    ing, lake, orch = (f"edp-{n}-{c}" for c in COMPONENTS)
    buckets = {
        r["Properties"]["BucketName"]
        for stack in (ing, lake)
        for r in resources(templates, stack, "AWS::S3::Bucket").values()
    }
    assert buckets == {
        f"edp-{n}-landing-{ACCOUNT}",
        f"edp-{n}-bronze-{ACCOUNT}",
        f"edp-{n}-silver-{ACCOUNT}",
        f"edp-{n}-gold-{ACCOUNT}",
    }

    dbs = {
        r["Properties"]["DatabaseInput"]["Name"]
        for r in resources(templates, lake, "AWS::Glue::Database").values()
    }
    assert dbs == {
        f"edp_{n}_bronze",
        f"edp_{n}_silver",
        f"edp_{n}_gold",
        f"edp_{n}_gold_blue",  # blue-green Gold: dbt builds into one, the views in edp_<n>_gold
        f"edp_{n}_gold_green",  # point at the other
    } | ({f"edp_{n}_metadata"} if stage.metadata else set()) | (  # the review decisions (Iceberg)
        {f"edp_{n}_features", f"edp_{n}_featurestore"}  # the daily features (Iceberg), and the
        if stage.features else set()) | (  # Feature Store's offline tables
        {f"edp_{n}_agent_views", f"edp_{n}_agent_logs"}  # the Text-to-SQL agent's tables, log
        if stage.agent else set())
    jobs = {r["Properties"]["Name"] for r in resources(templates, lake, "AWS::Glue::Job").values()}
    perf_jobs = {f"edp-{n}-perf-build", f"edp-{n}-perf-join"} if stage.perf else set()
    maintenance_job = {f"edp-{n}-maintenance"} if stage.maintenance else set()
    metadata_job = {f"edp-{n}-metadata-context"} if stage.metadata else set()
    enrich_job = {f"edp-{n}-metadata-enrich"} if stage.metadata else set()
    publish_job = {f"edp-{n}-metadata-publish"} if stage.metadata else set()
    embed_job = {f"edp-{n}-metadata-embed"} if stage.metadata else set()
    features_job = ({f"edp-{n}-feature-build", f"edp-{n}-feature-ingest", f"edp-{n}-training-set",
                    f"edp-{n}-train-reorder"}
                    if stage.features else set())
    assert jobs == ({f"edp-{n}-bronze-load", f"edp-{n}-silver-load"} | perf_jobs | maintenance_job
                    | metadata_job | enrich_job | publish_job | embed_job | features_job)
    fn = one(templates, ing, "AWS::Lambda::Function")["Properties"]["FunctionName"]
    assert fn == f"edp-{n}-ddb-stream-to-landing"
    role_names = {
        r["Properties"]["RoleName"]
        for stack in (ing, lake)
        for r in resources(templates, stack, "AWS::IAM::Role").values()
        if "RoleName" in r["Properties"]
    }
    assert role_names == {
        f"edp-{n}-ddb-stream-lambda-role",
        f"edp-{n}-glue-role",
        f"edp-{n}-silver-role",
    } | ({f"edp-{n}-perf-role"} if stage.perf else set()) | (
        {f"edp-{n}-maintenance-role"} if stage.maintenance else set()) | (
        {f"edp-{n}-metadata-context-role", f"edp-{n}-metadata-enrich-role",
         f"edp-{n}-metadata-publish-role", f"edp-{n}-metadata-embed-role"}
        if stage.metadata else set()) | (
        {f"edp-{n}-features-role", f"edp-{n}-feature-ingest-role",
         f"edp-{n}-featurestore-offline-role", f"edp-{n}-training-set-role",
         f"edp-{n}-train-reorder-role", f"edp-{n}-train-reorder-glue-role"}
        if stage.features else set()) | (
        {f"edp-{n}-text2sql-agent", f"edp-{n}-ci-eval"} if stage.agent else set())
    assert one(templates, orch, "AWS::SNS::Topic")["Properties"]["TopicName"] == f"edp-{n}-alerts"
    rules = {r["Properties"]["Name"]
             for r in resources(templates, orch, "AWS::Events::Rule").values()}
    dms = {f"edp-{n}-dms-task-failed"} if stage.dms else set()
    metrics = {f"edp-{n}-job-succeeded"} if stage.job_alarms else set()
    assert rules == {f"edp-{n}-load-failed"} | dms | metrics


# ---------- nothing stateful can be deleted by CDK ----------
@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_buckets_and_database_are_retained_and_never_emptied(templates, stage):
    for component in ("ingestion", "lakehouse"):
        stack = f"edp-{stage.name}-{component}"
        for type_ in ("AWS::S3::Bucket", "AWS::Glue::Database"):
            for name, res in resources(templates, stack, type_).items():
                assert res["DeletionPolicy"] == "Retain", f"{stack}/{name}"
                assert res["UpdateReplacePolicy"] == "Retain", f"{stack}/{name}"
    for stack, template in templates.items():
        types = {r["Type"] for r in template["Resources"].values()}
        assert "Custom::S3AutoDeleteObjects" not in types, stack


def test_the_bronze_bucket_is_retained_in_beta(templates):
    bronze = [
        r
        for r in resources(templates, "edp-beta-lakehouse", "AWS::S3::Bucket").values()
        if r["Properties"]["BucketName"] == BETA.bronze_bucket
    ]
    assert len(bronze) == 1
    assert bronze[0]["DeletionPolicy"] == "Retain"


@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_everything_that_will_be_imported_is_retained(templates, stage):
    ing, lake = f"edp-{stage.name}-ingestion", f"edp-{stage.name}-lakehouse"
    for stack, type_ in [
        (ing, "AWS::IAM::Role"),
        (ing, "AWS::Lambda::Function"),
        (ing, "AWS::Lambda::EventSourceMapping"),
        (lake, "AWS::Glue::Job"),
    ]:
        for res in resources(templates, stack, type_).values():
            assert res["DeletionPolicy"] == "Retain", f"{stack} {type_}"
    glue_role = [
        r
        for r in resources(templates, lake, "AWS::IAM::Role").values()
        if r["Properties"].get("RoleName") == f"edp-{stage.name}-glue-role"
    ]
    assert glue_role and glue_role[0]["DeletionPolicy"] == "Retain"


# ---------- IAM ----------
@pytest.mark.parametrize("stack", [f"edp-{s.name}-{c}" for s in STAGES for c in COMPONENTS])
def test_no_wildcard_action_and_no_unexplained_wildcard_resource(templates, stack):
    for where, statement in statements(templates[stack]):
        assert "*" not in as_list(statement["Action"]), f"{stack}/{where}: Action *"
        if statement in (  # limited by a condition
            DQ_METRIC_STATEMENT, JOBS_METRIC_STATEMENT, FUNNEL_METRIC_STATEMENT
        ):
            continue
        for resource in as_list(statement.get("Resource", [])):
            if resource == "*":
                assert logical_name(where) in ALLOWED_WILDCARD_RESOURCES, (
                    f"{stack}/{where}: Resource * (why?)")


def test_wildcard_allow_list_has_no_stale_entries(templates):
    """Each entry is one role, one action, and still needed."""
    for where in ALLOWED_WILDCARD_RESOURCES:
        found = [st for name, st in statements(templates["edp-beta-lakehouse"])
                 if logical_name(name) == where and "*" in as_list(st["Resource"])]
        assert len(found) == 1, where
        assert as_list(found[0]["Action"]) == ["ecr:GetAuthorizationToken"], where
    assert set(ALLOWED_WILDCARD_RESOURCES) == {"TrainReorderRole"}


def test_managed_policies_are_exactly_the_ones_beta_has_today(templates):
    """Both are broader than ideal (Resource * inside AWS's own policy). They are attached by
    ARN, so they are not statements in our templates. Tightening them is a follow-up after the
    import; until then a change here would stop matching beta."""

    def managed(stack, role_name):
        for res in resources(templates, stack, "AWS::IAM::Role").values():
            if res["Properties"].get("RoleName") == role_name:
                return [a["Fn::Join"][1][-1] for a in res["Properties"]["ManagedPolicyArns"]]
        raise AssertionError(role_name)

    assert managed("edp-beta-ingestion", "edp-beta-ddb-stream-lambda-role") == [
        ":iam::aws:policy/service-role/AWSLambdaDynamoDBExecutionRole"
    ]
    assert managed("edp-beta-lakehouse", "edp-beta-glue-role") == [
        ":iam::aws:policy/service-role/AWSGlueServiceRole"
    ]


@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_role_permissions_are_inline_so_the_roles_can_be_imported(templates, stage):
    ing, lake = f"edp-{stage.name}-ingestion", f"edp-{stage.name}-lakehouse"
    assert not resources(templates, ing, "AWS::IAM::Policy")

    ours = {
        name: res
        for name, res in resources(templates, lake, "AWS::IAM::Role").items()
        if "RoleName" in res["Properties"]
    }
    # the Bronze role, the Silver role, and beta's perf, maintenance and metadata roles (context,
    # enrich, publish, embed)
    assert len(ours) == (
        2 + stage.perf + stage.maintenance + 4 * stage.metadata + 6 * stage.features + 2 * stage.agent
    )
    assert all("Policies" in res["Properties"] for res in ours.values())
    for policy in resources(templates, lake, "AWS::IAM::Policy").values():
        attached = {ref["Ref"] for ref in policy["Properties"]["Roles"]}
        assert not attached & set(ours), "a separate AWS::IAM::Policy is attached to our role"
        assert all(a.startswith(HELPER_PREFIX) for a in attached)

    lambda_role = next(iter(resources(templates, ing, "AWS::IAM::Role").values()))
    assert [p["PolicyName"] for p in lambda_role["Properties"]["Policies"]] == ["landing-ddb-write"]


@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_no_bucket_policy_except_silver_and_gold_tls_because_beta_has_none(templates, stage):
    """The landing and Bronze buckets exist in beta without a policy. Silver and Gold are new:
    TLS only."""
    for component in ("ingestion", "orchestration"):
        assert not resources(templates, f"edp-{stage.name}-{component}", "AWS::S3::BucketPolicy")
    lake = f"edp-{stage.name}-lakehouse"
    silver_id, _ = named(templates, lake, "AWS::S3::Bucket", "BucketName", stage.silver_bucket)
    gold_id, _ = named(templates, lake, "AWS::S3::Bucket", "BucketName", stage.gold_bucket)
    policies = resources(templates, lake, "AWS::S3::BucketPolicy").values()
    attached = sorted(p["Properties"]["Bucket"]["Ref"] for p in policies)
    assert attached == sorted([silver_id, gold_id])
    for policy in policies:
        (deny,) = policy["Properties"]["PolicyDocument"]["Statement"]
        assert deny["Effect"] == "Deny"
        assert deny["Condition"] == {"Bool": {"aws:SecureTransport": "false"}}
        assert deny["Principal"] == {"AWS": "*"}


# ---------- tags ----------
@pytest.mark.parametrize("stack", [f"edp-{s.name}-{c}" for s in STAGES for c in COMPONENTS])
def test_every_taggable_resource_has_project_stage_component(templates, stack):
    stage = stack.split("-")[1]
    for name, res in templates[stack]["Resources"].items():
        if res["Type"] not in TAGGABLE:
            continue
        tags = as_dict(res["Properties"].get("Tags"))
        assert tags.get("project") == "edp", f"{stack}/{name}"
        assert tags.get("stage") == stage, f"{stack}/{name}"
        assert tags.get("component"), f"{stack}/{name}"
        assert tags.get("owner") == "data-eng", f"{stack}/{name}"


# ---------- landing lifecycle comes from the JSON file ----------
@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_landing_lifecycle_matches_the_config_file(templates, stage):
    expected = LANDING_LIFECYCLE["Rules"][0]
    bucket = one(templates, f"edp-{stage.name}-ingestion", "AWS::S3::Bucket")
    (rule,) = bucket["Properties"]["LifecycleConfiguration"]["Rules"]
    assert rule["Id"] == expected["ID"]
    assert rule["Status"] == expected["Status"]
    assert rule["ExpirationInDays"] == expected["Expiration"]["Days"] == 30
    assert rule["NoncurrentVersionExpiration"] == expected["NoncurrentVersionExpiration"]
    assert rule["AbortIncompleteMultipartUpload"] == expected["AbortIncompleteMultipartUpload"]


# ---------- beta matches what exists today ----------
def test_beta_buckets_match_the_live_settings(templates):
    for stack, name in (
        ("edp-beta-ingestion", f"edp-beta-landing-{ACCOUNT}"),
        ("edp-beta-lakehouse", BETA.bronze_bucket),
    ):
        _, bucket = named(templates, stack, "AWS::S3::Bucket", "BucketName", name)
        props = bucket["Properties"]
        assert props["BucketEncryption"]["ServerSideEncryptionConfiguration"] == [
            {"ServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}}
        ]
        assert props["PublicAccessBlockConfiguration"] == {
            "BlockPublicAcls": True,
            "BlockPublicPolicy": True,
            "IgnorePublicAcls": True,
            "RestrictPublicBuckets": True,
        }
        assert props["OwnershipControls"] == {"Rules": [{"ObjectOwnership": "BucketOwnerEnforced"}]}
        assert "VersioningConfiguration" not in props


def test_beta_glue_job_matches_the_live_job(templates):
    _, job = named(
        templates, "edp-beta-lakehouse", "AWS::Glue::Job", "Name", "edp-beta-bronze-load"
    )
    props = job["Properties"]
    assert props["Command"] == {
        "Name": "glueetl",
        "PythonVersion": "3",
        "ScriptLocation": "s3://edp-beta-bronze-496744632397/_jobs/glue/bronze_load.py",
    }
    assert props["GlueVersion"] == "5.0"
    assert (props["WorkerType"], props["NumberOfWorkers"]) == ("G.1X", 2)
    assert (props["Timeout"], props["MaxRetries"]) == (30, 0)
    assert props["ExecutionClass"] == "FLEX"
    assert props["ExecutionProperty"] == {"MaxConcurrentRuns": 1}
    assert props["DefaultArguments"] == {
        "--datalake-formats": "iceberg",
        "--landing_bucket": "edp-beta-landing-496744632397",
        "--bronze_bucket": "edp-beta-bronze-496744632397",
        "--source": "orders",
        "--stage": "beta",  # new: the live job gets it at the first deploy
        "--dq_metrics": "true",
        "--enable-continuous-cloudwatch-log": "true",
        "--enable-spark-ui": "true",
        "--spark-event-logs-path": (
            "s3://edp-beta-bronze-496744632397/_spark-logs/edp-beta-bronze-load/"
        ),
        "--extra-py-files": (
            "s3://edp-beta-bronze-496744632397/_jobs/glue/bronze_dq.py,"
            "s3://edp-beta-bronze-496744632397/_jobs/glue/dq_alerts.py,"
            "s3://edp-beta-bronze-496744632397/_jobs/glue/iceberg_maintenance.py"
        ),
    }


@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_only_beta_jobs_send_the_dq_metric(templates, stage):
    lake = f"edp-{stage.name}-lakehouse"
    for job_name in (stage.glue_job, stage.silver_job):
        _, job = named(templates, lake, "AWS::Glue::Job", "Name", job_name)
        sent = job["Properties"]["DefaultArguments"]["--dq_metrics"]
        assert sent == ("true" if stage.name == "beta" else "false")


@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_bronze_job_gets_its_dq_module_and_configs(templates, stage):
    lake = f"edp-{stage.name}-lakehouse"
    _, job = named(templates, lake, "AWS::Glue::Job", "Name", stage.glue_job)
    args = job["Properties"]["DefaultArguments"]
    prefix = f"s3://{stage.bronze_bucket}/_jobs/glue/"
    assert args["--extra-py-files"] == (
        f"{prefix}bronze_dq.py,{prefix}dq_alerts.py,{prefix}iceberg_maintenance.py"
    )

    bucket_id, _ = named(templates, lake, "AWS::S3::Bucket", "BucketName", stage.bronze_bucket)
    prefixes = {
        r["Properties"]["DestinationBucketKeyPrefix"]
        for r in resources(templates, lake, "Custom::CDKBucketDeployment").values()
        if r["Properties"]["DestinationBucketName"] == {"Ref": bucket_id}
    }
    assert prefixes == {
        "_jobs/glue/",
        "_jobs/config/sources/",
        "_jobs/config/silver/",
        "_jobs/config/dq/",
    }


@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_glue_data_quality_needs_no_extra_statement_on_the_bronze_role(templates, stage):
    """AWSGlueServiceRole (checked above) already allows glue:*, which covers the DQ actions."""
    lake = f"edp-{stage.name}-lakehouse"
    _, role = named(
        templates, lake, "AWS::IAM::Role", "RoleName", f"edp-{stage.name}-glue-role"
    )
    (inline,) = role["Properties"]["Policies"]
    actions = [a for s in inline["PolicyDocument"]["Statement"] for a in as_list(s["Action"])]
    assert not [a for a in actions if a.startswith("glue:")]


def test_beta_glue_database_and_role_match(templates):
    db = glue_db(templates, "edp-beta-lakehouse", "edp_beta_bronze")
    assert db["DatabaseInput"]["Description"] == "Bronze layer: raw changes from the 8 sources"
    assert db["DatabaseInput"]["CreateTableDefaultPermissions"] == [
        {
            "Principal": {"DataLakePrincipalIdentifier": "IAM_ALLOWED_PRINCIPALS"},
            "Permissions": ["ALL"],
        }
    ]
    _, glue_role = named(
        templates, "edp-beta-lakehouse", "AWS::IAM::Role", "RoleName", "edp-beta-glue-role"
    )
    (inline,) = glue_role["Properties"]["Policies"]
    assert inline["PolicyName"] == "edp-beta-glue-s3"
    landing, bronze, quarantine, metric = inline["PolicyDocument"]["Statement"]
    assert quarantine == {  # the only write the role has in landing
        "Action": "s3:PutObject",
        "Effect": "Allow",
        "Resource": "arn:aws:s3:::edp-beta-landing-496744632397/_quarantine/*",
    }
    assert metric == DQ_METRIC_STATEMENT
    assert landing["Action"] == ["s3:GetObject", "s3:ListBucket"]
    assert landing["Resource"] == [
        "arn:aws:s3:::edp-beta-landing-496744632397",
        "arn:aws:s3:::edp-beta-landing-496744632397/*",
    ]
    assert bronze["Action"] == ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"]
    assert bronze["Resource"] == [
        "arn:aws:s3:::edp-beta-bronze-496744632397",
        "arn:aws:s3:::edp-beta-bronze-496744632397/*",
    ]


def test_beta_lambda_and_its_role_match_the_live_ones(templates):
    fn = one(templates, "edp-beta-ingestion", "AWS::Lambda::Function")["Properties"]
    assert fn["Runtime"] == "python3.12"
    assert fn["Handler"] == "ddb_stream_to_landing.handler"
    assert (fn["MemorySize"], fn["Timeout"]) == (256, 60)
    assert fn["Architectures"] == ["x86_64"]
    assert fn["Environment"]["Variables"] == {"LANDING_BUCKET": "edp-beta-landing-496744632397"}

    role = one(templates, "edp-beta-ingestion", "AWS::IAM::Role")["Properties"]
    assert role["RoleName"] == "edp-beta-ddb-stream-lambda-role"
    (inline,) = role["Policies"]
    assert inline["PolicyName"] == "landing-ddb-write"
    assert inline["PolicyDocument"]["Statement"] == [
        {
            "Action": "s3:PutObject",
            "Effect": "Allow",
            "Resource": "arn:aws:s3:::edp-beta-landing-496744632397/ddb/*",
        }
    ]


def test_beta_has_the_four_live_event_source_mappings(templates):
    mappings = resources(templates, "edp-beta-ingestion", "AWS::Lambda::EventSourceMapping")
    assert sorted(m["Properties"]["EventSourceArn"] for m in mappings.values()) == [
        "arn:aws:dynamodb:us-east-1:496744632397:table/edp-beta-carts/stream/2026-12-05T19:10:14.330",
        "arn:aws:dynamodb:us-east-1:496744632397:table/edp-beta-order-status/stream/2026-12-05T19:10:14.931",
        "arn:aws:dynamodb:us-east-1:496744632397:table/edp-beta-sessions/stream/2026-12-05T19:10:15.629",
        "arn:aws:dynamodb:us-east-1:496744632397:table/edp-beta-wishlists/stream/2026-12-07T03:54:39.681",
    ]
    for mapping in mappings.values():
        props = mapping["Properties"]
        assert props["BatchSize"] == 500
        assert props["MaximumBatchingWindowInSeconds"] == 60
        assert props["StartingPosition"] == "LATEST"
        assert props["MaximumRetryAttempts"] == -1
        assert props["MaximumRecordAgeInSeconds"] == -1
        assert props["BisectBatchOnFunctionError"] is False
        assert props["ParallelizationFactor"] == 1


@pytest.mark.parametrize("stage", [GAMMA, PROD], ids=lambda s: s.name)
def test_gamma_and_prod_have_no_event_source_mappings_yet(templates, stage):
    assert not resources(
        templates, f"edp-{stage.name}-ingestion", "AWS::Lambda::EventSourceMapping"
    )


# ---------- Silver ----------
@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_silver_job_matches_the_brief(templates, stage):
    n = stage.name
    lake = f"edp-{n}-lakehouse"
    _, job = named(templates, lake, "AWS::Glue::Job", "Name", f"edp-{n}-silver-load")
    props = job["Properties"]
    assert props["Command"] == {
        "Name": "glueetl",
        "PythonVersion": "3",
        "ScriptLocation": f"s3://edp-{n}-silver-{ACCOUNT}/_jobs/glue/silver_load.py",
    }
    _, bronze = named(templates, lake, "AWS::Glue::Job", "Name", f"edp-{n}-bronze-load")
    for same in ("GlueVersion", "WorkerType", "NumberOfWorkers", "Timeout", "MaxRetries"):
        assert props[same] == bronze["Properties"][same]
    assert props["GlueVersion"] == "5.0"
    assert (props["WorkerType"], props["NumberOfWorkers"]) == ("G.1X", 2)
    assert (props["Timeout"], props["MaxRetries"]) == (30, 0)
    assert props["ExecutionClass"] == "FLEX"
    assert props["ExecutionProperty"] == {"MaxConcurrentRuns": 4}  # one run per Silver table
    assert props["DefaultArguments"] == {
        "--datalake-formats": "iceberg",
        "--silver_bucket": f"edp-{n}-silver-{ACCOUNT}",
        "--stage": n,
        "--dq_metrics": "true" if n == "beta" else "false",
        "--enable-continuous-cloudwatch-log": "true",
        "--enable-spark-ui": "true",
        "--spark-event-logs-path": f"s3://edp-{n}-silver-{ACCOUNT}/_spark-logs/edp-{n}-silver-load/",
        "--extra-py-files": (
            f"s3://edp-{n}-silver-{ACCOUNT}/_jobs/glue/silver_dq.py,"
            f"s3://edp-{n}-silver-{ACCOUNT}/_jobs/glue/dq_alerts.py,"
            f"s3://edp-{n}-silver-{ACCOUNT}/_jobs/glue/iceberg_maintenance.py"
        ),
        "--extra-jars": (
            f"s3://edp-{n}-silver-{ACCOUNT}/_jobs/jars/deequ-2.0.21-spark-3.5.jar,"
            f"s3://edp-{n}-silver-{ACCOUNT}/_jobs/jars/dqdl-1.0.0.jar"
        ),
        "--additional-python-modules": (
            f"s3://edp-{n}-silver-{ACCOUNT}/_jobs/python/pydeequ-1.7.0-py3-none-any.whl"
        ),
    }
    assert job["DeletionPolicy"] == "Retain"
    role_id, _ = named(templates, lake, "AWS::IAM::Role", "RoleName", f"edp-{n}-silver-role")
    assert props["Role"] == {"Fn::GetAtt": [role_id, "Arn"]}


@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_silver_database_and_bucket(templates, stage):
    lake = f"edp-{stage.name}-lakehouse"
    glue_db(templates, lake, f"edp_{stage.name}_silver")
    _, bucket = named(templates, lake, "AWS::S3::Bucket", "BucketName", stage.silver_bucket)
    assert bucket["DeletionPolicy"] == "Retain"
    assert bucket["Properties"]["PublicAccessBlockConfiguration"] == {
        "BlockPublicAcls": True,
        "BlockPublicPolicy": True,
        "IgnorePublicAcls": True,
        "RestrictPublicBuckets": True,
    }


# ---------- Gold ----------
@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_gold_has_a_bucket_and_a_database_but_no_job_or_role(templates, stage):
    lake = f"edp-{stage.name}-lakehouse"
    db = glue_db(templates, lake, f"edp_{stage.name}_gold")
    assert db["CatalogId"]
    _, bucket = named(templates, lake, "AWS::S3::Bucket", "BucketName", stage.gold_bucket)
    assert stage.gold_bucket == f"edp-{stage.name}-gold-{ACCOUNT}"
    assert bucket["DeletionPolicy"] == "Retain"
    assert bucket["UpdateReplacePolicy"] == "Retain"
    assert bucket["Properties"]["PublicAccessBlockConfiguration"] == {
        "BlockPublicAcls": True,
        "BlockPublicPolicy": True,
        "IgnorePublicAcls": True,
        "RestrictPublicBuckets": True,
    }
    # dbt runs from the laptop: nothing in the stack is named for Gold except these two
    jobs = [r["Properties"]["Name"] for r in resources(templates, lake, "AWS::Glue::Job").values()]
    roles = [
        r["Properties"]["RoleName"]
        for r in resources(templates, lake, "AWS::IAM::Role").values()
        if "RoleName" in r["Properties"]
    ]
    assert not [n for n in jobs + roles if "gold" in n]


@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_dbt_workgroup_owns_its_results_and_caps_the_scan(templates, stage):
    lake = f"edp-{stage.name}-lakehouse"
    _, wg = named(
        templates, lake, "AWS::Athena::WorkGroup", "Name", f"edp-{stage.name}-dbt"
    )
    assert stage.dbt_workgroup == f"edp-{stage.name}-dbt"
    config = wg["Properties"]["WorkGroupConfiguration"]
    assert config["ResultConfiguration"] == {
        "OutputLocation": f"s3://edp-{stage.name}-gold-{ACCOUNT}/_athena/"
    }
    assert config["EnforceWorkGroupConfiguration"] is True
    assert config["BytesScannedCutoffPerQuery"] == 1024**3
    assert config["ManagedQueryResultsConfiguration"] == {"Enabled": False}
    assert wg["DeletionPolicy"] == "Retain"
    assert wg["UpdateReplacePolicy"] == "Retain"


@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_dbt_profile_uses_the_stage_workgroup(stage):
    # No YAML library: the cdk-synth job installs only .[dev,infra]. Read the stage's block.
    text = (REPO_ROOT / "dbt" / "profiles.yml").read_text()
    block = re.search(rf"^    {stage.name}:\n((?:      .*\n)+)", text, re.MULTILINE)
    assert block, f"no {stage.name} output in dbt/profiles.yml"
    out = dict(re.findall(r"^      (\w+): (\S+)$", block.group(1), re.MULTILINE))
    assert out["work_group"] == stage.dbt_workgroup
    assert out["s3_staging_dir"] == f"s3://{stage.gold_bucket}/_athena/"
    assert out["s3_data_dir"] == f"s3://{stage.gold_bucket}/tables/"


@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_silver_role_can_do_only_what_the_job_does(templates, stage):
    n = stage.name
    _, role = named(
        templates, f"edp-{n}-lakehouse", "AWS::IAM::Role", "RoleName", f"edp-{n}-silver-role"
    )
    props = role["Properties"]
    assert "ManagedPolicyArns" not in props  # nothing broader than the statements below
    assert role["DeletionPolicy"] == "Retain"
    (policy,) = props["Policies"]
    assert policy["PolicyName"] == f"edp-{n}-silver-glue"
    statements_ = policy["PolicyDocument"]["Statement"]
    bronze_s3, silver_s3, bronze_glue, silver_glue, logs, metric = statements_
    assert metric == DQ_METRIC_STATEMENT
    g = f"arn:aws:glue:us-east-1:{ACCOUNT}"

    assert bronze_s3["Action"] == ["s3:GetObject", "s3:ListBucket"]  # read only
    assert bronze_s3["Resource"] == [
        f"arn:aws:s3:::edp-{n}-bronze-{ACCOUNT}",
        f"arn:aws:s3:::edp-{n}-bronze-{ACCOUNT}/*",
    ]
    assert set(silver_s3["Action"]) == {
        "s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket",
    }
    assert silver_s3["Resource"] == [
        f"arn:aws:s3:::edp-{n}-silver-{ACCOUNT}",
        f"arn:aws:s3:::edp-{n}-silver-{ACCOUNT}/*",
    ]
    assert set(bronze_glue["Action"]) == {
        "glue:GetDatabase", "glue:GetTable", "glue:GetTables", "glue:GetPartitions",
    }
    assert bronze_glue["Resource"] == [
        f"{g}:catalog", f"{g}:database/edp_{n}_bronze", f"{g}:table/edp_{n}_bronze/*",
    ]
    assert set(silver_glue["Action"]) == {
        "glue:GetDatabase", "glue:GetTable", "glue:GetTables", "glue:GetPartitions",
        "glue:CreateTable", "glue:UpdateTable",
    }
    assert silver_glue["Resource"] == [
        f"{g}:catalog", f"{g}:database/edp_{n}_silver", f"{g}:table/edp_{n}_silver/*",
    ]
    assert set(logs["Action"]) == {
        "logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents",
    }
    assert logs["Resource"] == f"arn:aws:logs:us-east-1:{ACCOUNT}:log-group:/aws-glue/jobs/*"
    for st in policy["PolicyDocument"]["Statement"]:
        assert st["Effect"] == "Allow"


# ---------- the job's files, and the alert ----------
@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_configs_and_script_are_uploaded_without_pruning(templates, stage):
    deployments = resources(
        templates, f"edp-{stage.name}-lakehouse", "Custom::CDKBucketDeployment"
    ).values()
    props = [d["Properties"] for d in deployments]
    prefixes = sorted(p["DestinationBucketKeyPrefix"] for p in props)
    perf_scripts = ["_jobs/glue/"] if stage.perf else []  # the perf scripts, beta only
    maintenance_config = ["_jobs/config/maintenance/"] if stage.maintenance else []
    enrich_files = ["_metadata/code/", "_metadata/code/",  # the enrich and publish scripts
                    "_metadata/code/",  # the embed script
                    "_metadata/config/", "_metadata/prompts/",
                    "_metadata/review/"] if stage.metadata else []  # the merged review sheet
    ml_code = ["ml/reorder/code/"] if stage.features else []  # the reorder model's script
    features_docs = ["_jobs/config/features/"] if stage.features else []  # the table text
    assert prefixes == [
        "_jobs/config/dq/",
        *features_docs,
        *maintenance_config,
        "_jobs/config/silver/",  # for the Silver job
        "_jobs/config/silver/",  # the Bronze job's copy, for its column check
        "_jobs/config/sources/",
        "_jobs/glue/",  # the Bronze script and bronze_dq.py
        "_jobs/glue/",  # the Silver script and silver_dq.py
        *perf_scripts,
        "_jobs/jars/",  # Deequ for the Silver job
        "_jobs/python/",  # the pydeequ wheel
        *enrich_files,  # the enrich script, the business areas and price, the prompt
        *ml_code,
    ]
    for p in props:
        assert p["Prune"] is False
        assert p["RetainOnDelete"] is True
    lake = f"edp-{stage.name}-lakehouse"
    silver_id, _ = named(templates, lake, "AWS::S3::Bucket", "BucketName", stage.silver_bucket)
    bronze_id, _ = named(templates, lake, "AWS::S3::Bucket", "BucketName", stage.bronze_bucket)

    def into(bucket_id):
        return sorted(
            p["DestinationBucketKeyPrefix"]
            for p in props
            if p["DestinationBucketName"] == {"Ref": bucket_id}
        )

    to_silver, to_bronze = into(silver_id), into(bronze_id)
    assert to_silver == [
        *features_docs, *maintenance_config, "_jobs/config/silver/", "_jobs/glue/", *perf_scripts,
        "_jobs/jars/", "_jobs/python/", *enrich_files,
    ]
    assert to_bronze == [
        "_jobs/config/dq/",
        "_jobs/config/silver/",
        "_jobs/config/sources/",
        "_jobs/glue/",
    ]


def rule_named(templates, stage, name):
    return named(templates, f"edp-{stage.name}-orchestration", "AWS::Events::Rule",
                 "Name", f"edp-{stage.name}-{name}")[1]["Properties"]


def message_text(target) -> str:
    """The text an EventBridge input transformer sends, with <fields> shown as <name>."""
    return target["InputTransformer"]["InputTemplate"]


def machine_definition(templates, stage) -> dict:
    """The state machine's ASL, with every Ref/GetAtt shown as a placeholder."""
    res = one(templates, f"edp-{stage.name}-orchestration", "AWS::StepFunctions::StateMachine")
    parts = res["Properties"]["DefinitionString"]["Fn::Join"][1]
    return json.loads("".join(p if isinstance(p, str) else "<ref>" for p in parts))


@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_failure_rule_watches_every_stage_job_and_calls_the_classifier(templates, stage):
    stack = f"edp-{stage.name}-orchestration"
    rule = rule_named(templates, stage, "load-failed")
    assert rule["EventPattern"] == {
        "source": ["aws.glue"],
        "detail-type": ["Glue Job State Change"],
        "detail": {
            "jobName": [{"prefix": f"edp-{stage.name}-"}],  # any job of the stage, not a list
            "state": ["FAILED", "TIMEOUT", "STOPPED"],  # a stopped run is a load nobody reruns
        },
    }
    # The target is the classifier Lambda, which publishes [HIGH] unless the state machine owns
    # the run (--edp_managed); it, not the rule, writes to the topic.
    (target,) = rule["Targets"]
    fn_id, fn = named(templates, stack, "AWS::Lambda::Function", "FunctionName",
                      f"edp-{stage.name}-classify-failure")
    assert target["Arn"] == {"Fn::GetAtt": [fn_id, "Arn"]}
    assert "TOPIC_ARN" in fn["Properties"]["Environment"]["Variables"]
    permissions = resources(templates, stack, "AWS::Lambda::Permission").values()
    assert len(permissions) == 1 + stage.job_alarms  # this rule, and beta's job-succeeded rule
    assert all(p["Properties"]["Principal"] == "events.amazonaws.com" for p in permissions)


@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_glue_run_state_machine_retries_only_in_the_machine(templates, stage):
    states = machine_definition(templates, stage)["States"]
    run = states["RunGlueJob"]
    assert run["Resource"].endswith(":states:::glue:startJobRun.sync")  # waits for the run
    assert run["Catch"] == [{"ErrorEquals": ["States.ALL"], "ResultPath": "$.failure",
                             "Next": "Classify failure"}]
    assert "Retry" not in run  # no second retry layer
    # every run it starts carries the marker the Glue-failed Lambda looks for
    assert "--edp_managed" in states["MarkManaged"]["Parameters"]["arguments.$"]
    (choice,) = states["Retry?"]["Choices"]
    assert {"Variable": "$.classification.class", "StringEquals": "transient"} in choice["And"]
    assert {"Variable": "$.tries", "NumericLessThanPath": "$.classification.max_tries"} \
        in choice["And"]
    assert choice["Next"] == "Wait before rerun" and states["Retry?"]["Default"] == "Build alert"
    assert states["Wait before rerun"]["SecondsPath"] == "$.classification.wait_seconds"
    assert states["Count the retry"]["Parameters"]["tries.$"] == "States.MathAdd($.tries, 1)"
    assert states["Count the retry"]["Next"] == "RunGlueJob"
    # a permanent, unknown or exhausted failure: one alert, then the execution fails
    assert states["Build alert"]["Next"] == "Send alert"
    assert states["Send alert"]["Resource"].endswith(":states:::sns:publish")
    assert states["Send alert"]["Next"] == "Glue job failed"
    assert states["Glue job failed"]["Type"] == "Fail"
    assert states["Done"]["Type"] == "Succeed"


def test_glue_run_role_can_start_the_stage_jobs(templates):
    """CDK's own Glue statement names job/$.job_name (a path, not a job); this is the real one."""
    policy = one(templates, "edp-beta-orchestration", "AWS::IAM::Policy")["Properties"]
    glue = [st for st in policy["PolicyDocument"]["Statement"]
            if "glue:StartJobRun" in st["Action"]]
    resources_ = {json.dumps(st["Resource"]) for st in glue}
    assert any("job/edp-beta-*" in r for r in resources_)


def test_glue_run_machine_and_classifier_roles_are_named_and_scoped(templates):
    stack = "edp-beta-orchestration"
    machine = one(templates, stack, "AWS::StepFunctions::StateMachine")["Properties"]
    assert machine["StateMachineName"] == "edp-beta-glue-run"
    roles = {r["Properties"]["RoleName"]
             for r in resources(templates, stack, "AWS::IAM::Role").values()}
    assert {"edp-beta-glue-run-role", "edp-beta-classify-role"} <= roles
    _, classify_role = named(templates, stack, "AWS::IAM::Role", "RoleName",
                             "edp-beta-classify-role")
    actions = {a for p in classify_role["Properties"]["Policies"]
               for st in p["PolicyDocument"]["Statement"]
               for a in ([st["Action"]] if isinstance(st["Action"], str) else st["Action"])}
    assert actions == {"glue:GetJobRun", "glue:GetJobRuns", "sns:Publish", "s3:ListBucket"}
    listed = [st["Resource"] for p in classify_role["Properties"]["Policies"]
              for st in p["PolicyDocument"]["Statement"] if st["Action"] == "s3:ListBucket"]
    assert listed == [[f"arn:aws:s3:::edp-beta-{layer}-496744632397"
                       for layer in ("landing", "bronze", "silver", "gold")]]


def alarm_props(templates, stage, name):
    return named(templates, f"edp-{stage.name}-orchestration", "AWS::CloudWatch::Alarm",
                 "AlarmName", f"edp-{stage.name}-{name}")[1]["Properties"]


ALARM_STAGES = [s for s in STAGES if s.alarms]


FRESH_STAGES = [s for s in STAGES if s.silver_nightly]


def test_which_stages_have_which_alarms():
    assert [s.name for s in ALARM_STAGES] == ["beta", "gamma"]  # Lambda errors (and DMS in beta)
    # Freshness only where a nightly Silver load runs: gamma would sit in ALARM for nothing
    assert [s.name for s in FRESH_STAGES] == ["beta", "prod"]


@pytest.mark.parametrize("stage", FRESH_STAGES, ids=lambda s: s.name)
def test_silver_orders_freshness_alarm_is_high_and_missing_data_breaches(templates, stage):
    props = alarm_props(templates, stage, "high-silver-orders-stale")
    assert props["AlarmDescription"].startswith("[HIGH]")
    assert (props["Namespace"], props["MetricName"]) == (
        dq_alerts.NAMESPACE, dq_alerts.FRESHNESS_METRIC)
    assert {(d["Name"], d["Value"]) for d in props["Dimensions"]} == {
        ("Stage", stage.name), ("Table", "orders")}
    assert (props["Statistic"], props["Period"]) == ("Sum", 3600)
    # 26 hourly periods without a success (26 of 26) = more than 26 hours
    assert (props["EvaluationPeriods"], props["DatapointsToAlarm"]) == (26, 26)
    assert (props["Threshold"], props["ComparisonOperator"]) == (1, "LessThanThreshold")
    assert props["TreatMissingData"] == "breaching"
    assert "Alerts" in props["AlarmActions"][0]["Ref"]


def test_the_job_publishes_the_metric_the_alarm_reads():
    assert dq_alerts.FRESHNESS_TABLES == ("orders",)
    (datum,) = dq_alerts.freshness_data("beta", "orders")
    assert datum["MetricName"] == dq_alerts.FRESHNESS_METRIC and datum["Value"] == 1
    assert {(d["Name"], d["Value"]) for d in datum["Dimensions"]} == {
        ("Stage", "beta"), ("Table", "orders")}
    assert dq_alerts.freshness_data("beta", "payments") == []


@pytest.mark.parametrize("stage", ALARM_STAGES, ids=lambda s: s.name)
def test_stream_lambda_errors_alarm_is_medium(templates, stage):
    props = alarm_props(templates, stage, "medium-ddb-stream-errors")
    assert props["AlarmDescription"].startswith("[MEDIUM]")
    assert (props["Namespace"], props["MetricName"]) == ("AWS/Lambda", "Errors")
    assert props["Dimensions"] == [
        {"Name": "FunctionName", "Value": f"edp-{stage.name}-ddb-stream-to-landing"}]
    assert (props["Statistic"], props["Period"], props["EvaluationPeriods"]) == ("Sum", 300, 1)
    assert (props["Threshold"], props["ComparisonOperator"]) == (0, "GreaterThanThreshold")
    assert props["TreatMissingData"] == "notBreaching"
    assert "Alerts" in props["AlarmActions"][0]["Ref"]


def test_dms_failed_rule_is_medium(templates):
    rule = rule_named(templates, BETA, "dms-task-failed")
    assert rule["EventPattern"]["source"] == ["aws.dms"]
    assert message_text(rule["Targets"][0]).startswith('"[MEDIUM] DMS task failed')


def test_gamma_and_prod_alarms_are_only_what_their_stage_needs(templates):
    def names(stage):
        found = resources(templates, f"edp-{stage}-orchestration", "AWS::CloudWatch::Alarm")
        return {r["Properties"]["AlarmName"] for r in found.values()}

    # gamma: no nightly Silver, no DMS. prod: the freshness alarm only.
    assert names("gamma") == {"edp-gamma-medium-ddb-stream-errors"}
    assert names("prod") == {"edp-prod-high-silver-orders-stale"}


def test_no_email_address_is_in_the_templates(templates):
    """The subscription comes from EDP_ALERT_EMAIL at deploy time; the repo carries no address."""
    text = json.dumps(templates)
    assert "AWS::SNS::Subscription" not in text

def test_beta_has_the_ai_monitoring_alarm(templates):
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import ai_monitoring

    props = alarm_props(templates, BETA, "medium-ai-monitoring")
    assert (props["Namespace"], props["MetricName"]) == (
        ai_monitoring.NAMESPACE, ai_monitoring.METRIC)
    assert (props["Threshold"], props["Period"]) == (0, 86400)
    assert props["ComparisonOperator"] == "GreaterThanThreshold"
    assert props["TreatMissingData"] == "notBreaching"
    assert "Alerts" in props["AlarmActions"][0]["Ref"]



def test_beta_has_one_dq_alarm_for_critical_issues_only(templates):
    level = "critical"
    _, alarm = named(
        templates, "edp-beta-orchestration", "AWS::CloudWatch::Alarm",
        "AlarmName", f"edp-beta-dq-{level}",
    )
    props = alarm["Properties"]
    assert props["Threshold"] == 0
    assert props["ComparisonOperator"] == "GreaterThanThreshold"
    assert props["EvaluationPeriods"] == 1
    assert props["TreatMissingData"] == "notBreaching"
    assert props["AlarmDescription"].startswith("[HIGH]")
    assert "Alerts" in props["AlarmActions"][0]["Ref"]
    (math,) = [m for m in props["Metrics"] if "Expression" in m]
    assert math["Expression"] == "SUM([bronze, silver, gold])"
    stats = [m["MetricStat"] for m in props["Metrics"] if "MetricStat" in m]
    assert {(m["Stat"], m["Period"]) for m in stats} == {("Sum", 300)}
    metrics = [m["Metric"] for m in stats]
    assert {m["Namespace"] for m in metrics} == {dq_alerts.NAMESPACE}
    assert {m["MetricName"] for m in metrics} == {dq_alerts.METRIC}
    got = sorted(tuple((d["Name"], d["Value"]) for d in m["Dimensions"]) for m in metrics)
    assert got == [(("Layer", layer), ("Level", level))
                   for layer in ("bronze", "gold", "silver")]


def test_beta_dq_dashboard(templates):
    dashboard = one(templates, "edp-beta-orchestration", "AWS::CloudWatch::Dashboard")
    props = dashboard["Properties"]
    assert props["DashboardName"] == "edp-beta-data-quality"
    # The body is an Fn::Join around the region and the alarm ARNs: put a placeholder for those.
    parts = props["DashboardBody"]["Fn::Join"][1]
    body = json.loads("".join(p if isinstance(p, str) else "TOKEN" for p in parts))
    assert body["start"] == "-P30D"
    graph, status, text = (w["properties"] for w in body["widgets"])
    pairs = []
    for metric in graph["metrics"]:
        namespace, name, d1, v1, d2, v2, options = metric
        assert (namespace, name) == (dq_alerts.NAMESPACE, dq_alerts.METRIC)
        assert (options["stat"], options["period"]) == ("Sum", 86400)
        dimensions = {d1: v1, d2: v2}
        pairs.append((dimensions["Layer"], dimensions["Level"]))
    assert sorted(pairs) == sorted(
        (layer, level)
        for layer in ("bronze", "silver", "gold")
        for level in ("critical", "warning")
    )
    assert len(status["alarms"]) == 1
    assert "edp_beta_gold.dq_history" in text["markdown"]
    assert "edp_beta_gold.dq_daily" in text["markdown"]


@pytest.mark.parametrize("stage", [GAMMA, PROD], ids=lambda s: s.name)
def test_gamma_and_prod_have_no_dq_alarm_or_dashboard(templates, stage):
    """The metric has no stage dimension, so a second set would only repeat beta's."""
    stack = f"edp-{stage.name}-orchestration"
    alarms = resources(templates, stack, "AWS::CloudWatch::Alarm").values()
    assert not [a for a in alarms if "-dq-" in a["Properties"]["AlarmName"]]
    assert not resources(templates, stack, "AWS::CloudWatch::Dashboard")


def test_alarms_stay_within_the_ten_the_account_keeps_to(templates):
    alarms = [
        res for template in templates.values() for res in template["Resources"].values()
        if res["Type"] == "AWS::CloudWatch::Alarm"
    ]
    # CloudWatch bills per alarm METRIC (10 free): a math expression counts once per metric in it.
    # beta: dq critical (3 layers), freshness, lambda, job DPU ratio, mobile checkout to order, AI
    # monitoring; gamma: lambda; prod: freshness. 10 in all, with prod's.
    metrics = sum(
        sum("MetricStat" in m for m in a["Properties"].get("Metrics", [])) or 1 for a in alarms
    )
    assert len(alarms) == 8
    assert metrics == 10
    dashboards = sum(
        res["Type"] == "AWS::CloudWatch::Dashboard"
        for template in templates.values()
        for res in template["Resources"].values()
    )
    assert dashboards == 1  # free tier: 3


# ---------- nothing costs money while idle ----------
def test_the_funnel_table_is_on_demand(templates):
    table = one(templates, "edp-beta-orchestration", "AWS::DynamoDB::Table")["Properties"]
    assert table["BillingMode"] == "PAY_PER_REQUEST"
    assert "ProvisionedThroughput" not in table


@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_log_groups_are_kept_14_days(templates, stage):
    names, kept = [], []
    for component in COMPONENTS:
        stack = f"edp-{stage.name}-{component}"
        for res in templates[stack]["Resources"].values():
            if res["Type"] == "Custom::LogRetention":
                assert res["Properties"]["RetentionInDays"] == 14
                names.append(json.dumps(res["Properties"]["LogGroupName"]))
            elif res["Type"] == "AWS::Lambda::Function":
                kept.append(res["Properties"].get("FunctionName"))
    for function in ("ddb-stream-to-landing", "classify-failure"):
        assert f'"/aws/lambda/edp-{stage.name}-{function}"' in names
    assert any("CustomCDKBucketDeployment" in n for n in names)
    assert any("/aws-glue/" in n for n in names) == (stage.name == "beta")  # account-wide


@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_the_log_retention_role_reaches_only_this_stages_log_groups(templates, stage):
    for component in COMPONENTS:
        stack = f"edp-{stage.name}-{component}"
        template = templates[stack]["Resources"]
        (role,) = [r["Properties"] for k, r in template.items()
                   if r["Type"] == "AWS::IAM::Role" and k.startswith("LogRetentionRole")]
        assert role["RoleName"] == f"edp-{stage.name}-{component}-logs-role"
        assert "ManagedPolicyArns" not in role
        (statement,) = role["Policies"][0]["PolicyDocument"]["Statement"]
        text = json.dumps(statement["Resource"])
        assert f"log-group:/aws/lambda/edp-{stage.name}-*" in text
        assert "*" not in as_list(statement["Resource"])
        assert not [k for k, r in template.items()
                    if r["Type"] == "AWS::IAM::Policy" and k.startswith("LogRetention")]


# ---------- account stack (edp-account): GitHub OIDC role and the deny policy ----------
ACCOUNT_STACK = "edp-account"
OIDC_HOST = "token.actions.githubusercontent.com"
# The sub GitHub really sends for this repo (immutable form: owner and repo ids). Seen in CloudTrail
# on the first CD run: repo:a-a1231@211587116/ecommerce-ai-data-platform@1482820522:environment:beta
REPO = "a-a1231@211587116/ecommerce-ai-data-platform@1482820522"


def deploy_role(templates) -> dict:
    return one(templates, ACCOUNT_STACK, "AWS::IAM::Role")["Properties"]


def test_account_stack_holds_only_the_oidc_provider_the_role_and_the_deny_policy(templates):
    types = sorted(r["Type"] for r in templates[ACCOUNT_STACK]["Resources"].values())
    assert types == ["AWS::IAM::ManagedPolicy", "AWS::IAM::OIDCProvider", "AWS::IAM::Role"]
    for res in templates[ACCOUNT_STACK]["Resources"].values():
        assert res["DeletionPolicy"] == "Retain", "deleting the stack must not remove a guardrail"


def test_oidc_provider_is_github_with_the_sts_audience(templates):
    props = one(templates, ACCOUNT_STACK, "AWS::IAM::OIDCProvider")["Properties"]
    assert props["Url"] == f"https://{OIDC_HOST}"
    assert props["ClientIdList"] == ["sts.amazonaws.com"]


def test_deploy_role_trusts_only_this_repo_main_and_the_three_environments(templates):
    role = deploy_role(templates)
    assert role["RoleName"] == "edp-github-deploy"
    assert role["MaxSessionDuration"] == 3600
    (trust,) = role["AssumeRolePolicyDocument"]["Statement"]
    assert trust["Effect"] == "Allow"
    assert trust["Action"] == "sts:AssumeRoleWithWebIdentity"
    assert trust["Principal"] == {"Federated": {"Fn::GetAtt": ["GitHubOidc", "Arn"]}}
    assert trust["Condition"] == {
        "StringEquals": {
            f"{OIDC_HOST}:aud": "sts.amazonaws.com",
            f"{OIDC_HOST}:sub": [
                f"repo:{REPO}:ref:refs/heads/main",
                f"repo:{REPO}:environment:beta",
                f"repo:{REPO}:environment:gamma",
                f"repo:{REPO}:environment:prod",
            ],
        }
    }, "exact StringEquals on aud and sub: no StringLike, no wildcard, pull requests excluded"


def test_deploy_role_can_only_assume_the_bootstrap_roles_and_use_edp_spark_ecr(templates):
    role = deploy_role(templates)
    (policy,) = role["Policies"]
    by_sid = {s["Sid"]: s for s in policy["PolicyDocument"]["Statement"]}
    assert set(by_sid) == {
        "AssumeCdkBootstrapRoles",
        "PushPullEdpSparkImages",
        "EcrLogin",
        "RunBronzeLoadJobs",
        "AthenaPrimaryWorkgroup",
        "ReadBronzeCatalog",
        "ReadBronzeAndBetaLanding",
        "WriteGammaLanding",
        "RunGammaSilverJob",
        "ReadGammaSilverCatalog",
        "ReadGammaSilver",
    }
    assert by_sid["AssumeCdkBootstrapRoles"]["Action"] == "sts:AssumeRole"
    assert by_sid["AssumeCdkBootstrapRoles"]["Resource"] == (
        f"arn:aws:iam::{ACCOUNT}:role/cdk-hnb659fds-*-role-{ACCOUNT}-us-east-1"
    )
    ecr = by_sid["PushPullEdpSparkImages"]
    assert ecr["Resource"] == f"arn:aws:ecr:us-east-1:{ACCOUNT}:repository/edp-spark"
    assert all(a.startswith("ecr:") for a in ecr["Action"])
    assert "ecr:DeleteRepository" not in ecr["Action"]
    # The one wildcard: ecr:GetAuthorizationToken does not support resource-level permissions.
    login = by_sid["EcrLogin"]
    assert login["Action"] == "ecr:GetAuthorizationToken"
    assert login["Resource"] == "*"
    for statement in policy["PolicyDocument"]["Statement"]:
        assert "*" not in as_list(statement["Action"])


def test_deploy_role_has_no_managed_policies_and_no_separate_policy_resource(templates):
    assert (
        "ManagedPolicyArns" not in deploy_role(templates)
        or not deploy_role(templates)["ManagedPolicyArns"]
    )
    assert not resources(templates, ACCOUNT_STACK, "AWS::IAM::Policy")


def test_deny_policy_denies_marketplace_subscribe_and_non_amazon_models(templates):
    props = one(templates, ACCOUNT_STACK, "AWS::IAM::ManagedPolicy")["Properties"]
    assert props["ManagedPolicyName"] == "deny-third-party-models-and-marketplace"
    by_sid = {s["Sid"]: s for s in props["PolicyDocument"]["Statement"]}
    assert set(by_sid) == {"DenyNewMarketplaceSubscriptions", "DenyNonAmazonBedrockModels"}
    for statement in by_sid.values():
        assert statement["Effect"] == "Deny"
    assert by_sid["DenyNewMarketplaceSubscriptions"]["Action"] == "aws-marketplace:Subscribe"
    models = by_sid["DenyNonAmazonBedrockModels"]
    assert models["Action"] == ["bedrock:InvokeModel*", "bedrock:Converse*"]
    assert "Resource" not in models, "NotResource: deny everything except Amazon models"
    assert models["NotResource"] == [
        "arn:aws:bedrock:*::foundation-model/amazon.*",
        "arn:aws:bedrock:*:*:inference-profile/*amazon.*",
    ]


def test_deny_policy_is_attached_to_the_admins_group_and_the_deploy_role(templates):
    props = one(templates, ACCOUNT_STACK, "AWS::IAM::ManagedPolicy")["Properties"]
    assert props["Groups"] == ["admins"]
    assert len(props["Roles"]) == 1
    role_ref = props["Roles"][0]
    role_id = next(
        k for k, v in templates[ACCOUNT_STACK]["Resources"].items() if v["Type"] == "AWS::IAM::Role"
    )
    assert role_ref == {"Ref": role_id}
    # The admins group itself is not created or changed here (its old inline policy stays).
    assert not resources(templates, ACCOUNT_STACK, "AWS::IAM::Group")


def test_account_role_is_tagged(templates):
    tags = as_dict(deploy_role(templates)["Tags"])
    assert tags["project"] == "edp"
    assert tags["stage"] == "account"
    assert tags["component"] == "github-oidc"
    assert tags["owner"] == "data-eng"


def test_deploy_role_stage_check_permissions_are_exactly_what_the_pipeline_needs(templates):
    (policy,) = deploy_role(templates)["Policies"]
    by_sid = {s["Sid"]: s for s in policy["PolicyDocument"]["Statement"]}
    p = f"us-east-1:{ACCOUNT}"

    def check(sid, actions, resources):
        statement = by_sid[sid]
        assert statement["Effect"] == "Allow"
        assert sorted(as_list(statement["Action"])) == sorted(actions), sid
        assert sorted(as_list(statement["Resource"])) == sorted(resources), sid

    check(
        "RunBronzeLoadJobs",
        ["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns"],
        [f"arn:aws:glue:{p}:job/edp-*-bronze-load"],
    )
    check(
        "AthenaPrimaryWorkgroup",
        ["athena:StartQueryExecution", "athena:GetQueryExecution", "athena:GetQueryResults"],
        [f"arn:aws:athena:{p}:workgroup/primary"],
    )
    check(
        "ReadBronzeCatalog",
        ["glue:GetDatabase", "glue:GetTable", "glue:GetPartitions"],
        [
            f"arn:aws:glue:{p}:catalog",
            f"arn:aws:glue:{p}:database/edp_*_bronze",
            f"arn:aws:glue:{p}:table/edp_*_bronze/*",
        ],
    )
    check(
        "ReadBronzeAndBetaLanding",
        ["s3:GetObject", "s3:ListBucket", "s3:GetBucketLocation"],
        [
            "arn:aws:s3:::edp-*-bronze-*",
            "arn:aws:s3:::edp-*-bronze-*/*",
            "arn:aws:s3:::edp-beta-landing-*",
            "arn:aws:s3:::edp-beta-landing-*/*",
        ],
    )
    check(
        "WriteGammaLanding",
        ["s3:PutObject", "s3:ListBucket"],
        ["arn:aws:s3:::edp-gamma-landing-*", "arn:aws:s3:::edp-gamma-landing-*/*"],
    )


def test_deploy_role_gamma_silver_permissions_are_exactly_these(templates):
    (policy,) = deploy_role(templates)["Policies"]
    by_sid = {s["Sid"]: s for s in policy["PolicyDocument"]["Statement"]}
    p = f"us-east-1:{ACCOUNT}"
    expected = {
        "RunGammaSilverJob": (
            ["glue:GetJobRun", "glue:StartJobRun"],
            [f"arn:aws:glue:{p}:job/edp-gamma-silver-load"],
        ),
        "ReadGammaSilverCatalog": (
            ["glue:GetDatabase", "glue:GetPartitions", "glue:GetTable"],
            [f"arn:aws:glue:{p}:catalog", f"arn:aws:glue:{p}:database/edp_gamma_silver",
             f"arn:aws:glue:{p}:table/edp_gamma_silver/*"],
        ),
        "ReadGammaSilver": (
            ["s3:GetBucketLocation", "s3:GetObject", "s3:ListBucket"],
            [f"arn:aws:s3:::edp-gamma-silver-{ACCOUNT}",
             f"arn:aws:s3:::edp-gamma-silver-{ACCOUNT}/*"],
        ),
    }
    for sid, (actions, resources_) in expected.items():
        assert by_sid[sid]["Effect"] == "Allow"
        assert sorted(as_list(by_sid[sid]["Action"])) == actions, sid
        assert sorted(as_list(by_sid[sid]["Resource"])) == sorted(resources_), sid


def test_deploy_role_writes_only_to_gamma_landing_and_deletes_nothing(templates):
    (policy,) = deploy_role(templates)["Policies"]
    statements_ = policy["PolicyDocument"]["Statement"]
    writers = [
        s
        for s in statements_
        if any(a.startswith("s3:Put") or a.startswith("s3:Delete") for a in as_list(s["Action"]))
    ]
    assert [w["Sid"] for w in writers] == ["WriteGammaLanding"]
    every_action = {a for s in statements_ for a in as_list(s["Action"])}
    assert not {
        a for a in every_action if a.startswith(("s3:Delete", "glue:Delete", "glue:Create"))
    }
    assert not {a for a in every_action if a.startswith(("iam:", "cloudformation:"))}
    # beta landing is readable but not writable, and only the one wildcard resource remains
    stars = [s["Sid"] for s in statements_ if "*" in as_list(s["Resource"])]
    assert stars == ["EcrLogin"]


def test_every_dbt_model_and_source_has_an_owner():
    """docs/standards.md S8: dbt meta.owner on every model, source and source table.

    Plain text scan (no YAML library in the CDK job): a model or source is a `  - name:` line,
    a source table is a `      - name:` line; each must be followed by `meta:` / `owner: data-eng`.
    """
    # schema.yml: models only (its columns sit at the same indent as source tables)
    for name, prefixes in (
        ("schema.yml", ("  - name: ",)),
        ("sources.yml", ("  - name: ", "      - name: ")),
    ):
        lines = (REPO_ROOT / "dbt" / "models" / name).read_text().splitlines()
        found = 0
        for i, line in enumerate(lines):
            if line.startswith(prefixes):
                found += 1
                assert lines[i + 1].strip() == "meta:", f"{name}: {line.strip()}"
                assert lines[i + 2].strip() == "owner: data-eng", f"{name}: {line.strip()}"
        assert found


# ---------- P5: cost tags, Spark UI, perf copy ----------
def test_workload_tag_on_every_glue_job_and_state_machine(templates):
    expected = {
        "bronze-load": "bronze",
        "silver-load": "silver",
        "perf-build": "perf",
        "perf-join": "perf",
        "maintenance": "maintenance",
        "metadata-context": "metadata",
        "metadata-enrich": "metadata",
        "metadata-publish": "metadata",
        "metadata-embed": "metadata",
        "feature-build": "features",
        "feature-ingest": "features",
        "training-set": "features",
        "train-reorder": "features",
    }
    for stage in STAGES:
        found = {}
        for res in resources(templates, f"edp-{stage.name}-lakehouse", "AWS::Glue::Job").values():
            name = res["Properties"]["Name"].removeprefix(f"edp-{stage.name}-")
            found[name] = as_dict(res["Properties"]["Tags"]).get("workload")
        beta_only = {"perf-build", "perf-join", "maintenance", "metadata-context",
                     "metadata-enrich", "metadata-publish", "metadata-embed", "feature-build",
                     "feature-ingest", "training-set", "train-reorder"}
        assert found == {k: v for k, v in expected.items() if stage.perf or k not in beta_only}
        orch = f"edp-{stage.name}-orchestration"
        for res in resources(templates, orch, "AWS::StepFunctions::StateMachine").values():
            tags = as_dict(res["Properties"]["Tags"])
            assert tags.get("workload") == "recovery", res["Properties"]["StateMachineName"]
            assert tags.get("component") == "retry"


@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_every_glue_job_writes_a_spark_ui_event_log_to_its_own_folder(templates, stage):
    for res in resources(templates, f"edp-{stage.name}-lakehouse", "AWS::Glue::Job").values():
        args = res["Properties"]["DefaultArguments"]
        name = res["Properties"]["Name"]
        if res["Properties"]["Command"]["Name"] == "pythonshell":
            continue  # no Spark, no Spark UI
        assert args["--enable-spark-ui"] == "true", name
        path = args["--spark-event-logs-path"]
        assert path.startswith("s3://edp-") and path.endswith(f"/_spark-logs/{name}/"), name


def test_perf_copy_is_beta_only_and_keeps_the_workers(templates):
    for stage in (GAMMA, PROD):
        text = json.dumps(templates[f"edp-{stage.name}-lakehouse"])
        assert "perf" not in text.replace("performance", "")
    lake = "edp-beta-lakehouse"
    _, bronze = named(templates, lake, "AWS::Glue::Job", "Name", "edp-beta-bronze-load")
    for name in ("edp-beta-perf-build", "edp-beta-perf-join"):
        _, job = named(templates, lake, "AWS::Glue::Job", "Name", name)
        props = job["Properties"]
        for same in ("GlueVersion", "WorkerType", "NumberOfWorkers", "MaxRetries"):
            assert props[same] == bronze["Properties"][same]
        assert job["DeletionPolicy"] == "Retain"
    # the role can write only the perf database and read Silver; it cannot touch Bronze or Gold
    role = named(templates, lake, "AWS::IAM::Role", "RoleName", "edp-beta-perf-role")[1]
    text = json.dumps(role["Properties"]["Policies"])
    assert "edp_beta_perf" in text and "bronze" not in text and "gold" not in text


# ---------- P5 compaction job ----------
@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_only_beta_has_the_maintenance_job(templates, stage):
    jobs = resources(templates, f"edp-{stage.name}-lakehouse", "AWS::Glue::Job").values()
    names = {r["Properties"]["Name"] for r in jobs}
    assert (f"edp-{stage.name}-maintenance" in names) is (stage.name == "beta")


def test_maintenance_job_runs_the_shipped_script_with_the_config_and_keeps_the_workers(templates):
    lake = "edp-beta-lakehouse"
    _, job = named(templates, lake, "AWS::Glue::Job", "Name", "edp-beta-maintenance")
    _, silver = named(templates, lake, "AWS::Glue::Job", "Name", "edp-beta-silver-load")
    props = job["Properties"]
    assert props["Command"]["ScriptLocation"] == (
        f"s3://{BETA.silver_bucket}/_jobs/glue/iceberg_maintenance.py")  # the one Silver ships
    for same in ("GlueVersion", "WorkerType", "NumberOfWorkers", "MaxRetries"):
        assert props[same] == silver["Properties"][same]
    args = props["DefaultArguments"]
    assert args["--config"] == f"s3://{BETA.silver_bucket}/_jobs/config/maintenance/tables.json"
    assert args["--datalake-formats"] == "iceberg" and args["--enable-spark-ui"] == "true"
    assert job["DeletionPolicy"] == "Retain"


def test_maintenance_role_reaches_silver_perf_and_only_the_bronze_funnel_table(templates):
    role = named(templates, "edp-beta-lakehouse", "AWS::IAM::Role", "RoleName",
                 "edp-beta-maintenance-role")[1]
    text = json.dumps(role["Properties"]["Policies"])
    assert "edp_beta_silver" in text and "edp_beta_perf" in text
    for other in ("gold", "landing"):
        assert other not in text
    assert "glue:DeleteTable" not in text and "glue:CreateTable" not in text
    # Bronze: the one Flink table and nothing else (no database-wide or bucket-wide reach)
    assert "table/edp_beta_bronze/funnel_events" in text
    assert "table/edp_beta_bronze/*" not in text
    stmts = role["Properties"]["Policies"][0]["PolicyDocument"]["Statement"]
    bronze_s3 = [st for st in stmts if "bronze" in json.dumps(st) and "s3:" in json.dumps(st)]
    assert bronze_s3
    for st in bronze_s3:
        if st["Action"] == "s3:ListBucket":  # the bucket, but only the table's prefix
            assert st["Condition"]["StringLike"]["s3:prefix"][0].endswith("funnel_events/*")
        else:
            assert "warehouse/edp_beta_bronze.db/funnel_events/*" in json.dumps(st["Resource"])


@pytest.mark.parametrize("stage", ["gamma", "prod"])
def test_gamma_and_prod_maintenance_are_not_touched_by_the_bronze_funnel_table(templates, stage):
    assert "funnel_events" not in json.dumps(templates[f"edp-{stage}-lakehouse"])


def test_the_state_machine_can_start_the_maintenance_job(templates):
    # one statement covers every job of the stage by prefix
    text = json.dumps(templates["edp-beta-orchestration"])
    assert "job/edp-beta-*" in text


# ---------- P5 job cost alarm: one metric, one alarm ----------
TRACKED = ("edp-beta-bronze-load", "edp-beta-silver-load", "edp-beta-maintenance")
USUAL = json.loads((REPO_ROOT / "config/jobs/usual_dpu_seconds.json").read_text())


def alarms_named(templates, stage_name):
    found = resources(templates, f"edp-{stage_name}-orchestration", "AWS::CloudWatch::Alarm")
    return {r["Properties"]["AlarmName"]: r["Properties"] for r in found.values()}


def test_one_job_alarm_in_beta_and_none_elsewhere(templates):
    beta = alarms_named(templates, "beta")
    assert [k for k in beta if "-job-" in k] == ["edp-beta-medium-job-dpu-ratio"]  # one alarm
    for stage in ("gamma", "prod"):
        assert not [k for k in alarms_named(templates, stage) if "-job-" in k]
        assert f"edp-{stage}-job-metrics" not in json.dumps(
            templates[f"edp-{stage}-orchestration"])


def test_the_alarm_fires_medium_when_the_ratio_is_above_2(templates):
    alarm = alarms_named(templates, "beta")["edp-beta-medium-job-dpu-ratio"]
    topic_id, _ = named(templates, "edp-beta-orchestration", "AWS::SNS::Topic", "TopicName",
                        "edp-beta-alerts")
    assert alarm["AlarmDescription"].startswith("[MEDIUM] ")
    assert (alarm["Namespace"], alarm["MetricName"]) == ("EDP/Jobs", "JobDpuRatio")
    assert "Dimensions" not in alarm  # the one metric has no dimension
    assert alarm["Statistic"] == "Maximum" and alarm["Period"] == 3600
    assert (alarm["Threshold"], alarm["ComparisonOperator"]) == (2.0, "GreaterThanThreshold")
    assert alarm["TreatMissingData"] == "notBreaching"
    assert alarm["AlarmActions"] == [{"Ref": topic_id}]
    assert USUAL["ratio_limit"] == 2.0


def test_the_usual_values_come_from_the_config_file_and_cover_the_three_jobs(templates):
    assert sorted(USUAL["usual_dpu_seconds"]) == ["bronze-load", "maintenance", "silver-load"]
    _, fn = named(templates, "edp-beta-orchestration", "AWS::Lambda::Function", "FunctionName",
                  "edp-beta-job-metrics")
    env = json.loads(fn["Properties"]["Environment"]["Variables"]["USUAL_DPU_SECONDS"])
    assert env == {f"edp-beta-{k}": float(v) for k, v in USUAL["usual_dpu_seconds"].items()}
    # normal runs of 13 Dec (docs/numbers/p5-baseline.md): Bronze 133-295, Silver 243-390
    assert 133 <= USUAL["usual_dpu_seconds"]["bronze-load"] <= 295
    assert 243 <= USUAL["usual_dpu_seconds"]["silver-load"] <= 390


def test_the_job_succeeded_rule_sends_only_the_tracked_jobs_to_the_metrics_lambda(templates):
    stack = "edp-beta-orchestration"
    rule = rule_named(templates, BETA, "job-succeeded")
    jobs = rule["EventPattern"]["detail"]["jobName"]
    assert sorted(jobs) == sorted(TRACKED)  # exact names
    assert not [j for j in jobs if "perf" in j]  # perf jobs never reach it
    assert rule["EventPattern"]["detail"]["state"] == ["SUCCEEDED"]
    fn_id, _ = named(templates, stack, "AWS::Lambda::Function", "FunctionName",
                     "edp-beta-job-metrics")
    assert rule["Targets"][0]["Arn"] == {"Fn::GetAtt": [fn_id, "Arn"]}


def test_the_job_metrics_role_reads_only_the_tracked_runs_and_writes_one_namespace(templates):
    role = named(templates, "edp-beta-orchestration", "AWS::IAM::Role", "RoleName",
                 "edp-beta-job-metrics-role")[1]
    (policy,) = role["Properties"]["Policies"]
    glue, put = policy["PolicyDocument"]["Statement"]
    assert glue["Action"] == "glue:GetJobRun"
    assert sorted(glue["Resource"]) == sorted(
        f"arn:aws:glue:us-east-1:{ACCOUNT}:job/{job}" for job in TRACKED)
    assert put == JOBS_METRIC_STATEMENT


def test_the_stacks_stay_inside_the_free_alarms(templates):
    alarms = [r for t in templates.values() for r in t["Resources"].values()
              if r["Type"] == "AWS::CloudWatch::Alarm"]
    assert len(alarms) == 8  # 10 alarm metrics, see test_alarms_stay_within_the_ten...
    # Custom metrics: the 7 data quality ones live in beta today (6 layer/level pairs and the
    # freshness one, `aws cloudwatch list-metrics --namespace EDP/DataQuality`), the job one, the
    # funnel one and the AI monitoring one = 10 of the 10 the free tier holds.


# ---------- P5 Task 5: Flex for the nightly jobs, perf jobs stay STANDARD ----------
def glue_jobs(templates, stage_name):
    found = resources(templates, f"edp-{stage_name}-lakehouse", "AWS::Glue::Job")
    return {r["Properties"]["Name"]: r["Properties"] for r in found.values()}


@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_every_glue_job_states_its_size_and_execution_class(templates, stage):
    jobs = glue_jobs(templates, stage.name)
    assert jobs  # bronze, silver (and in beta maintenance, perf)
    for name, props in jobs.items():
        if props["Command"]["Name"] == "pythonshell":
            continue  # the enrich job: Python shell has no workers and no Flex class
        assert (props["WorkerType"], props["NumberOfWorkers"]) == ("G.1X", 2), name
        want = "STANDARD" if "-perf-" in name else "FLEX"
        assert props["ExecutionClass"] == want, name
    nightly = {n for n in jobs if "-perf-" not in n
               and not n.endswith(("-metadata-enrich", "-metadata-publish", "-metadata-embed",
                                       "-train-reorder"))}
    assert nightly == {f"edp-{stage.name}-bronze-load", f"edp-{stage.name}-silver-load"} | {
        n for n in jobs if n.endswith(("-maintenance", "-metadata-context", "-feature-build",
                                      "-feature-ingest", "-training-set"))}


@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_only_silver_allows_four_concurrent_runs(templates, stage):
    for name, props in glue_jobs(templates, stage.name).items():
        want = 4 if name.endswith("-silver-load") else 1
        assert props["ExecutionProperty"] == {"MaxConcurrentRuns": want}, name


def test_a_busy_job_is_still_a_transient_failure_the_machine_retries():
    classifier = (REPO_ROOT / "lambdas/classify_failure.py").read_text()
    docs = (REPO_ROOT / "docs/failure-types.md").read_text()
    assert "ConcurrentRunsExceededException" in classifier
    assert "| Glue concurrent runs | transient |" in docs


# ---------- Day 10: table context job ----------
def test_metadata_context_job_is_beta_only_flex_and_reads_not_writes(templates):
    lake = "edp-beta-lakehouse"
    _, job = named(templates, lake, "AWS::Glue::Job", "Name", "edp-beta-metadata-context")
    props = job["Properties"]
    assert props["Command"]["ScriptLocation"] == (
        f"s3://{BETA.silver_bucket}/_jobs/glue/metadata_context.py")
    assert (props["WorkerType"], props["NumberOfWorkers"], props["ExecutionClass"]) == (
        "G.1X", 2, "FLEX")
    assert props["ExecutionProperty"] == {"MaxConcurrentRuns": 1}
    args = props["DefaultArguments"]
    assert args["--stage"] == "beta"
    assert args["--dbt_manifest"] == f"s3://{BETA.silver_bucket}/_metadata/dbt/manifest.json"
    assert args["--extra-py-files"].endswith("/_jobs/glue/iceberg_maintenance.py")
    assert "deequ-2.0.21-spark-3.5.jar" in args["--extra-jars"]
    assert "pydeequ-1.7.0" in args["--additional-python-modules"]
    assert job["DeletionPolicy"] == "Retain"
    for stage in (GAMMA, PROD):
        assert "metadata-context" not in json.dumps(templates[f"edp-{stage.name}-lakehouse"])
    _, role = named(templates, lake, "AWS::IAM::Role", "RoleName", "edp-beta-metadata-context-role")
    statements = [st for p in role["Properties"]["Policies"]
                  for st in p["PolicyDocument"]["Statement"]]
    actions = {a for st in statements for a in ([st["Action"]] if isinstance(st["Action"], str)
                                                 else st["Action"])}
    assert not [a for a in actions if not a.startswith("logs:") and a.split(":")[1].startswith(
        ("Create", "Update", "Delete", "Batch", "Start"))]  # it can read tables, not change them
    puts = [st for st in statements if "s3:PutObject" in st["Action"]]
    assert len(puts) == 1  # one place to write, and only these two prefixes
    assert puts[0]["Resource"] == [f"arn:aws:s3:::{BETA.silver_bucket}/_metadata/*",
                                   f"arn:aws:s3:::{BETA.silver_bucket}/_spark-logs/*"]


def test_metadata_embed_job_can_only_read_the_catalog_write_embeddings_and_call_titan(templates):
    lake = "edp-beta-lakehouse"
    _, job = named(templates, lake, "AWS::Glue::Job", "Name", "edp-beta-metadata-embed")
    props = job["Properties"]
    assert props["Command"] == {
        "Name": "pythonshell", "PythonVersion": "3.9",
        "ScriptLocation": f"s3://{BETA.silver_bucket}/_metadata/code/metadata_embed.py"}
    assert props["MaxCapacity"] == 0.0625 and "WorkerType" not in props
    assert props["DefaultArguments"]["--additional-python-modules"] == "boto3==1.35.99"
    assert as_dict(props["Tags"])["workload"] == "metadata" and job["DeletionPolicy"] == "Retain"
    _, role = named(templates, lake, "AWS::IAM::Role", "RoleName", "edp-beta-metadata-embed-role")
    (policy,) = role["Properties"]["Policies"]
    statements = policy["PolicyDocument"]["Statement"]
    by_action = {(st["Action"] if isinstance(st["Action"], str) else tuple(st["Action"])): st
                 for st in statements}
    bucket = f"arn:aws:s3:::{BETA.silver_bucket}"
    assert by_action["bedrock:InvokeModel"]["Resource"] == (
        "arn:aws:bedrock:us-east-1::foundation-model/amazon.titan-embed-text-v2:0")  # one model
    assert by_action["s3:PutObject"]["Resource"] == f"{bucket}/_metadata/embeddings/*"  # only here
    assert by_action["s3:GetObject"]["Resource"] == f"{bucket}/_metadata/*"
    assert by_action["s3:ListBucket"]["Condition"] == {"StringLike": {"s3:prefix": ["_metadata/*"]}}
    glue_read = by_action[("glue:GetDatabase", "glue:GetTable")]  # read only, named databases
    arn = "arn:aws:glue:us-east-1:496744632397"
    assert sorted(glue_read["Resource"]) == sorted(
        [f"{arn}:catalog"]
        + [f"{arn}:database/edp_beta_{d}" for d in ("silver", "gold", "gold_blue", "gold_green")]
        + [f"{arn}:table/edp_beta_{d}/*" for d in ("silver", "gold", "gold_blue", "gold_green")])
    actions = {a for st in statements for a in ([st["Action"]] if isinstance(st["Action"], str)
                                                 else st["Action"])}
    assert not [a for a in actions
                if a.startswith("glue:") and not a.startswith("glue:Get")]  # read only
    assert not [a for a in actions if a.startswith("bedrock:") and a != "bedrock:InvokeModel"]
    assert not [a for a in actions if "*" in a]
    for stage in (GAMMA, PROD):
        assert "metadata-embed" not in json.dumps(templates[f"edp-{stage.name}-lakehouse"])


def test_the_embedding_config_is_deployed_and_names_titan_v2_with_cosine():
    config = json.loads((REPO_ROOT / "config/metadata/embedding.json").read_text())
    assert (config["model_id"], config["dims"], config["space"], config["normalize"]) == (
        "amazon.titan-embed-text-v2:0", 1024, "cosine", True)


def test_metadata_enrich_job_is_a_python_shell_job_that_can_only_call_nova_pro(templates):
    lake = "edp-beta-lakehouse"
    _, job = named(templates, lake, "AWS::Glue::Job", "Name", "edp-beta-metadata-enrich")
    props = job["Properties"]
    assert props["Command"] == {
        "Name": "pythonshell", "PythonVersion": "3.9",
        "ScriptLocation": f"s3://{BETA.silver_bucket}/_metadata/code/metadata_enrich.py"}
    assert props["MaxCapacity"] == 0.0625 and "WorkerType" not in props
    assert props["DefaultArguments"]["--additional-python-modules"] == "boto3==1.35.99"
    assert as_dict(props["Tags"])["workload"] == "metadata" and job["DeletionPolicy"] == "Retain"
    _, role = named(templates, lake, "AWS::IAM::Role", "RoleName", "edp-beta-metadata-enrich-role")
    (policy,) = role["Properties"]["Policies"]
    statements = policy["PolicyDocument"]["Statement"]
    by_action = {(st["Action"] if isinstance(st["Action"], str) else tuple(st["Action"])): st
                 for st in statements}
    bedrock = by_action["bedrock:InvokeModel"]
    assert bedrock["Resource"] == (
        "arn:aws:bedrock:us-east-1::foundation-model/amazon.nova-pro-v1:0")  # one model, no *
    assert by_action[("s3:GetObject", "s3:PutObject")]["Resource"] == (
        f"arn:aws:s3:::{BETA.silver_bucket}/_metadata/*")  # read and write only _metadata/
    listing = by_action["s3:ListBucket"]
    assert listing["Condition"] == {"StringLike": {"s3:prefix": ["_metadata/*"]}}
    actions = {a for st in statements for a in ([st["Action"]] if isinstance(st["Action"], str)
                                                 else st["Action"])}
    assert not [a for a in actions
                if a.startswith(("glue:", "bedrock:")) and a != "bedrock:InvokeModel"]
    assert not [a for a in actions if "*" in a]
    for stage in (GAMMA, PROD):
        assert "metadata-enrich" not in json.dumps(templates[f"edp-{stage.name}-lakehouse"])


# ---------- Day 10 Task 3: publish the reviewed text ----------
def _publish_statements(templates):
    _, role = named(templates, "edp-beta-lakehouse", "AWS::IAM::Role", "RoleName",
                    "edp-beta-metadata-publish-role")
    (policy,) = role["Properties"]["Policies"]
    return policy["PolicyDocument"]["Statement"]


def _as_list(value):
    return [value] if isinstance(value, str) else list(value)


def test_metadata_publish_job_is_a_beta_only_python_shell_job(templates):
    lake = "edp-beta-lakehouse"
    _, job = named(templates, lake, "AWS::Glue::Job", "Name", "edp-beta-metadata-publish")
    props = job["Properties"]
    assert props["Command"] == {
        "Name": "pythonshell", "PythonVersion": "3.9",
        "ScriptLocation": f"s3://{BETA.silver_bucket}/_metadata/code/metadata_publish.py"}
    assert props["MaxCapacity"] == 0.0625 and props["ExecutionProperty"] == {"MaxConcurrentRuns": 1}
    args = props["DefaultArguments"]
    assert args["--workgroup"] == "edp-beta-metadata"
    assert "--reviewer" not in args  # given at each start: who merged the sheet
    assert args["--additional-python-modules"] == "boto3==1.35.99"
    assert as_dict(props["Tags"])["workload"] == "metadata" and job["DeletionPolicy"] == "Retain"
    for stage in (GAMMA, PROD):
        text = json.dumps(templates[f"edp-{stage.name}-lakehouse"])
        assert "metadata-publish" not in text and f"edp_{stage.name}_metadata" not in text


def test_metadata_database_and_workgroup_belong_to_the_publish_job(templates):
    lake = "edp-beta-lakehouse"
    names = {r["Properties"]["DatabaseInput"]["Name"]: r
             for r in resources(templates, lake, "AWS::Glue::Database").values()}
    assert names["edp_beta_metadata"]["DeletionPolicy"] == "Retain"
    assert names["edp_beta_metadata"]["Properties"]["DatabaseInput"]["LocationUri"] == (
        f"s3://{BETA.silver_bucket}/_metadata/review_tables/")
    _, wg = named(templates, lake, "AWS::Athena::WorkGroup", "Name", "edp-beta-metadata")
    config = wg["Properties"]["WorkGroupConfiguration"]
    assert config["ResultConfiguration"]["OutputLocation"] == (
        f"s3://{BETA.silver_bucket}/_metadata/athena/")
    assert config["EnforceWorkGroupConfiguration"] is True
    assert config["BytesScannedCutoffPerQuery"] == 1024**3


def test_metadata_publish_role_can_update_silver_definitions_and_nothing_wider(templates):
    statements = _publish_statements(templates)
    actions = {a for st in statements for a in _as_list(st["Action"])}
    assert not [a for a in actions if "*" in a]
    assert not [a for a in actions if a.startswith("bedrock:")]
    assert not [a for a in actions if a in ("glue:DeleteTable", "glue:DeleteDatabase",
                                            "glue:CreateDatabase", "s3:DeleteObject")]
    silver_arn = "arn:aws:glue:us-east-1:496744632397:table/edp_beta_silver/*"
    silver = [st for st in statements if "glue:UpdateTable" in _as_list(st["Action"])
              and silver_arn in _as_list(st["Resource"])]
    assert len(silver) == 1
    assert "glue:CreateTable" not in _as_list(silver[0]["Action"])  # it cannot add a Silver table
    creates = [st for st in statements if "glue:CreateTable" in _as_list(st["Action"])]
    assert len(creates) == 1  # only the review table, in its own database
    assert all("edp_beta_metadata" in r or r.endswith(":catalog")
               for r in _as_list(creates[0]["Resource"]))
    # S3 is limited to _metadata/ and Athena to the one workgroup
    for st in statements:
        if any(a.startswith("s3:") for a in _as_list(st["Action"])) and \
                "s3:GetBucketLocation" not in _as_list(st["Action"]):
            assert "Condition" in st or st["Resource"] == (
                f"arn:aws:s3:::{BETA.silver_bucket}/_metadata/*")
    athena_st = [st for st in statements if _as_list(st["Action"])[0].startswith("athena:")]
    assert [st["Resource"] for st in athena_st] == [
        "arn:aws:athena:us-east-1:496744632397:workgroup/edp-beta-metadata"]


# ---------- Day 10 fix: Python shell jobs log to /aws-glue/python-jobs ----------
def _log_statement(templates, role_name):
    _, role = named(templates, "edp-beta-lakehouse", "AWS::IAM::Role", "RoleName", role_name)
    (policy,) = role["Properties"]["Policies"]
    (found,) = [st for st in policy["PolicyDocument"]["Statement"]
                if any(a.startswith("logs:") for a in _as_list(st["Action"]))]
    return found


def test_python_shell_roles_may_log_to_the_python_jobs_group_and_nothing_wider(templates):
    jobs = "arn:aws:logs:us-east-1:496744632397:log-group:/aws-glue/jobs/*"
    python_jobs = "arn:aws:logs:us-east-1:496744632397:log-group:/aws-glue/python-jobs/*"
    for role in ("edp-beta-metadata-publish-role", "edp-beta-metadata-enrich-role",
                 "edp-beta-metadata-embed-role"):
        statement = _log_statement(templates, role)
        assert sorted(_as_list(statement["Action"])) == [
            "logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"], role
        assert _as_list(statement["Resource"]) == [jobs, python_jobs], role
        assert not [r for r in _as_list(statement["Resource"]) if r.endswith(":*")]
    # the Spark context job writes to /aws-glue/jobs only
    context = _log_statement(templates, "edp-beta-metadata-context-role")
    assert python_jobs not in _as_list(context["Resource"])


def test_dbt_target_switch_is_ignored_by_git():
    ignored = (REPO_ROOT / ".gitignore").read_text().splitlines()
    assert "dbt/target_switch/" in ignored


# ---------- Day 11: the feature job ----------
def test_only_beta_has_the_feature_job_and_its_role_writes_only_the_features_prefix(templates):
    for stage in (GAMMA, PROD):
        assert "feature" not in json.dumps(templates[f"edp-{stage.name}-lakehouse"])
    lake = "edp-beta-lakehouse"
    _, job = named(templates, lake, "AWS::Glue::Job", "Name", "edp-beta-feature-build")
    tags = as_dict(job["Properties"]["Tags"])
    assert (tags["workload"], tags["component"]) == ("features", "features")
    assert job["Properties"]["ExecutionProperty"] == {"MaxConcurrentRuns": 1}
    _, role = named(templates, lake, "AWS::IAM::Role", "RoleName", "edp-beta-features-role")
    assert as_dict(role["Properties"]["Tags"]).get("component") == "features"
    statements = role["Properties"]["Policies"][0]["PolicyDocument"]["Statement"]
    assert not any("glue:DeleteTable" in s["Action"] or "glue:DeleteDatabase" in s["Action"]
                   for s in statements)
    # every S3 write is the features prefix of Gold or this job's own Spark UI log folder
    writes = [json.dumps(s["Resource"]) for s in statements
              if any(a in ("s3:PutObject", "s3:DeleteObject") for a in s["Action"])]
    assert len(writes) == 2
    assert "/features/*" in writes[0] and "gold" in writes[0] and "silver" not in writes[0]
    assert "_spark-logs/edp-beta-feature-build/" in writes[1]
    # Glue writes (create, update) only in the features database
    glue_writes = [json.dumps(s["Resource"]) for s in statements
                   if "glue:CreateTable" in s["Action"] or "glue:UpdateTable" in s["Action"]]
    assert len(glue_writes) == 1 and "edp_beta_features" in glue_writes[0]
    assert "bronze" not in json.dumps(statements)


# ---------- Day 11 Task 3: the Feature Store ----------
def test_there_are_no_feature_groups_and_no_online_store_any_more(templates):
    """Day 11 Task 8: both groups left the stack (and were deleted by the deploy)."""
    for name, template in templates.items():
        types = {r["Type"] for r in template["Resources"].values()}
        assert "AWS::SageMaker::FeatureGroup" not in types, name
        assert "OnlineStoreConfig" not in json.dumps(template), name


def test_only_beta_has_the_feature_store(templates):
    for stage in (GAMMA, PROD):
        text = json.dumps(templates[f"edp-{stage.name}-lakehouse"])
        assert "SageMaker" not in text and "featurestore" not in text


def policy_statements(templates, role_name):
    role = named(templates, "edp-beta-lakehouse", "AWS::IAM::Role", "RoleName", role_name)[1]
    return role["Properties"]["Policies"][0]["PolicyDocument"]["Statement"]


def test_the_offline_role_reaches_only_the_featurestore_prefix_and_its_two_glue_tables(templates):
    statements = policy_statements(templates, "edp-beta-featurestore-offline-role")
    gold = "arn:aws:s3:::edp-beta-gold-496744632397"
    for st in statements:
        actions = as_list(st["Action"])
        resources_ = as_list(st["Resource"])
        if any(a in ("s3:PutObject", "s3:GetObject", "s3:DeleteObject") for a in actions):
            assert resources_ == [f"{gold}/featurestore/*"]
        if any(a.startswith("glue:") for a in actions):
            assert not any(a in ("glue:DeleteTable", "glue:DeleteDatabase") for a in actions)
            assert set(resources_) == {
                "arn:aws:glue:us-east-1:496744632397:catalog",
                "arn:aws:glue:us-east-1:496744632397:database/edp_beta_featurestore",
                "arn:aws:glue:us-east-1:496744632397:table/edp_beta_featurestore/customer_features",
                "arn:aws:glue:us-east-1:496744632397:table/edp_beta_featurestore/product_features"}
    role = named(templates, "edp-beta-lakehouse", "AWS::IAM::Role", "RoleName",
                 "edp-beta-featurestore-offline-role")[1]
    principal = role["Properties"]["AssumeRolePolicyDocument"]["Statement"][0]["Principal"]
    assert principal == {"Service": "sagemaker.amazonaws.com"}
    # nothing points at the daily feature tables' prefix (features/), only at featurestore/
    assert "/features/" not in json.dumps(statements)


def test_the_ingest_role_can_only_put_delete_and_get_records_of_the_two_groups(templates):
    statements = policy_statements(templates, "edp-beta-feature-ingest-role")
    arns = ["arn:aws:sagemaker:us-east-1:496744632397:feature-group/edp-beta-customer-features",
            "arn:aws:sagemaker:us-east-1:496744632397:feature-group/edp-beta-product-features"]
    sage = [st for st in statements
            if any(a.startswith("sagemaker:") for a in as_list(st["Action"]))]
    assert len(sage) == 2  # the records, and the feature descriptions (Day 11 Task 7)
    by_actions = {tuple(sorted(as_list(st["Action"]))): st for st in sage}
    assert set(by_actions) == {
        ("sagemaker:DeleteRecord", "sagemaker:GetRecord", "sagemaker:PutRecord"),
        ("sagemaker:DescribeFeatureGroup", "sagemaker:UpdateFeatureMetadata")}
    for st in sage:  # both only on the two groups
        assert sorted(as_list(st["Resource"])) == arns
    gold = "arn:aws:s3:::edp-beta-gold-496744632397"
    writes = [as_list(st["Resource"]) for st in statements
              if "s3:PutObject" in as_list(st["Action"])]
    assert [f"{gold}/featurestore/_state/ingest.json"] in writes  # the watermark: one object
    for resources_ in writes:  # the other write is its own Spark UI log folder
        assert resources_ == [f"{gold}/featurestore/_state/ingest.json"] or all(
            "/_spark-logs/edp-beta-feature-ingest/" in r for r in resources_)
    glue_resources = {r for st in statements
                      if any(a.startswith("glue:") for a in as_list(st["Action"]))
                      for r in as_list(st["Resource"])}
    assert all("edp_beta_features" in r or r.endswith(":catalog") for r in glue_resources)
    assert not any(a.startswith(("glue:Create", "glue:Update", "glue:Delete"))
                   for st in statements for a in as_list(st["Action"]))


def test_the_training_set_job_reads_the_stores_and_writes_only_the_features_prefix(templates):
    statements = policy_statements(templates, "edp-beta-training-set-role")
    gold = "arn:aws:s3:::edp-beta-gold-496744632397"
    for st in statements:
        actions = as_list(st["Action"])
        if any(a in ("s3:PutObject", "s3:DeleteObject") for a in actions):
            for resource in as_list(st["Resource"]):  # features/ in Gold, or its own Spark UI logs
                assert (resource == f"{gold}/features/*"
                        or "/_spark-logs/edp-beta-training-set/" in resource)
        if any(a.startswith("glue:Create") or a.startswith("glue:Update") for a in actions):
            assert set(as_list(st["Resource"])) == {
                "arn:aws:glue:us-east-1:496744632397:catalog",
                "arn:aws:glue:us-east-1:496744632397:database/edp_beta_features",
                "arn:aws:glue:us-east-1:496744632397:table/edp_beta_features/*"}
        assert not any(a.startswith(("glue:Delete", "sagemaker:")) for a in actions)
    read = {r for st in statements if "glue:GetTable" in as_list(st["Action"])
            for r in as_list(st["Resource"])}
    for db in ("edp_beta_features", "edp_beta_featurestore", "edp_beta_gold",
               "edp_beta_gold_blue", "edp_beta_gold_green"):
        assert f"arn:aws:glue:us-east-1:496744632397:database/{db}" in read
    assert not any("silver" in r and r.endswith("_silver") for r in read)  # no Silver tables
    job = named(templates, "edp-beta-lakehouse", "AWS::Glue::Job", "Name",
                "edp-beta-training-set")[1]
    assert job["Properties"]["ExecutionClass"] == "FLEX"
    assert job["Properties"]["Command"]["ScriptLocation"].endswith("/training_set.py")


# ---------- Day 11 Task 6: the reorder model ----------
def test_the_pipeline_has_one_training_step_with_the_agreed_limits(templates):
    pipes = resources(templates, "edp-beta-lakehouse", "AWS::SageMaker::Pipeline").values()
    (pipe,) = [p["Properties"] for p in pipes]
    assert pipe["PipelineName"] == "edp-beta-reorder-pipeline"
    assert pipe["RoleArn"] == "arn:aws:iam::496744632397:role/edp-beta-train-reorder-role"
    assert as_dict(pipe["Tags"])["workload"] == "features"
    body = json.loads(pipe["PipelineDefinition"]["PipelineDefinitionBody"])
    (step,) = body["Steps"]  # ONE step, a training step
    assert step["Type"] == "Training" and [p["Name"] for p in body["Parameters"]] == [
        "TrainingSetRunId"]
    args = step["Arguments"]
    assert args["AlgorithmSpecification"]["TrainingImage"] == (
        "683313688378.dkr.ecr.us-east-1.amazonaws.com/sagemaker-scikit-learn:1.2-1-cpu-py3")
    assert args["ResourceConfig"]["InstanceType"] == "ml.m5.large"
    assert args["ResourceConfig"]["InstanceCount"] == 1
    assert args["StoppingCondition"] == {"MaxRuntimeInSeconds": 900}
    gold = "s3://edp-beta-gold-496744632397/ml/reorder/"
    assert args["OutputDataConfig"] == {"S3OutputPath": f"{gold}models/"}
    values = args["InputDataConfig"][0]["DataSource"]["S3DataSource"]["S3Uri"]["Std:Join"]["Values"]
    assert values[0] == f"{gold}data/"  # + the run id + "/"
    assert args["HyperParameters"]["sagemaker_submit_directory"] == (
        f'"{gold}code/sourcedir.tar.gz"')
    text = json.dumps(body)
    assert "Endpoint" not in text and "RegisterModel" not in text and "Model" not in set(
        s["Type"] for s in body["Steps"])  # no endpoint, no model registry


def test_the_training_roles_read_data_and_code_and_write_only_models(templates):
    gold = "arn:aws:s3:::edp-beta-gold-496744632397"
    for role_name in ("edp-beta-train-reorder-role", "edp-beta-train-reorder-glue-role"):
        statements_ = policy_statements(templates, role_name)
        for st in statements_:
            actions = as_list(st["Action"])
            if any(a.startswith("s3:Put") for a in actions):
                assert as_list(st["Resource"]) == [f"{gold}/ml/reorder/models/*"], role_name
            if "s3:GetObject" in actions:
                assert sorted(as_list(st["Resource"])) == [
                    f"{gold}/ml/reorder/code/*", f"{gold}/ml/reorder/data/*"], role_name
            assert not any(a.startswith(("glue:", "athena:", "s3:Delete")) for a in actions)
    sage = policy_statements(templates, "edp-beta-train-reorder-role")
    for st in sage:
        actions = as_list(st["Action"])
        if any(a.startswith("sagemaker:") for a in actions):
            assert as_list(st["Resource"]) == [
                "arn:aws:sagemaker:us-east-1:496744632397:training-job/pipelines-*"]
            assert not any("Endpoint" in a or "Model" in a for a in actions)
        if "iam:PassRole" in actions:  # only itself, only to SageMaker
            assert as_list(st["Resource"]) == [
                "arn:aws:iam::496744632397:role/edp-beta-train-reorder-role"]
            assert st["Condition"] == {"StringEquals": {
                "iam:PassedToService": "sagemaker.amazonaws.com"}}
    role = named(templates, "edp-beta-lakehouse", "AWS::IAM::Role", "RoleName",
                 "edp-beta-train-reorder-role")[1]
    assert role["Properties"]["AssumeRolePolicyDocument"]["Statement"][0]["Principal"] == {
        "Service": "sagemaker.amazonaws.com"}


def test_the_fallback_glue_job_is_a_python_shell_with_its_own_role(templates):
    job = named(templates, "edp-beta-lakehouse", "AWS::Glue::Job", "Name",
                "edp-beta-train-reorder")[1]["Properties"]
    assert job["Command"]["Name"] == "pythonshell"
    assert job["Command"]["ScriptLocation"] == (
        "s3://edp-beta-gold-496744632397/ml/reorder/code/train_reorder.py")
    assert as_dict(job["Tags"])["workload"] == "features"
    assert job["Timeout"] == 20 and job["ExecutionProperty"] == {"MaxConcurrentRuns": 1}


def test_only_beta_has_the_reorder_model(templates):
    for stage in (GAMMA, PROD):
        text = json.dumps(templates[f"edp-{stage.name}-lakehouse"])
        assert "reorder" not in text and "SageMaker::Pipeline" not in text


def test_the_code_archive_is_the_same_every_time_and_holds_the_script():
    import tarfile

    from stacks.lakehouse import ml_code_dir

    first, second = ml_code_dir(), ml_code_dir()
    one = (Path(first) / "sourcedir.tar.gz").read_bytes()
    assert one == (Path(second) / "sourcedir.tar.gz").read_bytes()  # no dates: not redeployed
    with tarfile.open(Path(first) / "sourcedir.tar.gz") as tar:
        assert sorted(tar.getnames()) == ["requirements.txt", "train_reorder.py"]
    assert (Path(first) / "train_reorder.py").read_bytes() == (
        REPO_ROOT / "ml" / "train_reorder.py").read_bytes()


def test_the_offline_side_of_the_feature_store_is_kept(templates):
    """Day 11 Task 8: the groups are gone; the offline-store role, the ingest role and job and the
    Glue database stay (the offline tables and files are not touched), all retained."""
    lake = templates["edp-beta-lakehouse"]["Resources"]
    kept = {"edp-beta-featurestore-offline-role", "edp-beta-feature-ingest-role",
            "edp-beta-feature-ingest", "edp_beta_featurestore"}
    found = {}
    for resource in lake.values():
        props = json.dumps(resource.get("Properties", {}))
        for name in kept:
            if resource["Type"] in ("AWS::IAM::Role", "AWS::Glue::Job", "AWS::Glue::Database") \
                    and f'"{name}"' in props:
                found[name] = resource["DeletionPolicy"]
    assert found == {name: "Retain" for name in kept}


# ---------- Day 12 Task 4: the live funnel (beta only) ----------
FUNNEL = "edp-beta-orchestration"


def test_only_beta_has_the_funnel(templates):
    for stage in ("gamma", "prod"):
        text = json.dumps(templates[f"edp-{stage}-orchestration"])
        assert "funnel" not in text.lower()


def test_funnel_table_keys_ttl_and_capacity(templates):
    _, table = named(templates, FUNNEL, "AWS::DynamoDB::Table", "TableName", "edp-beta-funnel-live")
    p = table["Properties"]
    assert p["KeySchema"] == [
        {"AttributeName": "pk", "KeyType": "HASH"},
        {"AttributeName": "sk", "KeyType": "RANGE"},
    ]
    assert {a["AttributeName"]: a["AttributeType"] for a in p["AttributeDefinitions"]} == {
        "pk": "S", "sk": "S"}
    assert p["BillingMode"] == "PAY_PER_REQUEST"  # nothing to pay while idle
    assert p["TimeToLiveSpecification"] == {"AttributeName": "expires_at", "Enabled": True}
    assert table["DeletionPolicy"] == "Delete"
    tags = as_dict(p["Tags"])
    assert tags["workload"] == "funnel" and tags["component"] == "funnel"
    assert tags["project"] == "edp" and tags["stage"] == "beta"


def test_funnel_lambda_is_small_python_312_with_the_table_name(templates):
    _, fn = named(templates, FUNNEL, "AWS::Lambda::Function", "FunctionName",
                  "edp-beta-funnel-writer")
    p = fn["Properties"]
    assert p["Runtime"] == "python3.12" and p["Handler"] == "funnel_writer.handler"
    assert p["MemorySize"] == 128
    assert p["Environment"]["Variables"] == {"FUNNEL_TABLE": "edp-beta-funnel-live"}
    tags = as_dict(p["Tags"])
    assert tags["workload"] == "funnel" and tags["project"] == "edp"


def test_funnel_role_is_least_privilege(templates):
    _, role = named(templates, FUNNEL, "AWS::IAM::Role", "RoleName", "edp-beta-funnel-writer-role")
    assert not role["Properties"].get("ManagedPolicyArns")  # no broad managed policy
    (policy,) = role["Properties"]["Policies"]
    put_item, put_metric, logs = policy["PolicyDocument"]["Statement"]
    assert put_item["Action"] == "dynamodb:PutItem"  # one action, on the table only
    assert put_item["Resource"] == {"Fn::GetAtt": [
        named(templates, FUNNEL, "AWS::DynamoDB::Table", "TableName", "edp-beta-funnel-live")[0],
        "Arn"]}
    assert put_metric == FUNNEL_METRIC_STATEMENT
    assert sorted(logs["Action"]) == ["logs:CreateLogStream", "logs:PutLogEvents"]
    assert "*" not in as_list(logs["Resource"])  # the group and its streams (<arn>:*), no more
    assert len(logs["Resource"]) == 2


def test_funnel_alarm_is_two_of_two_minutes_under_40_percent_and_mails_the_alerts_topic(templates):
    p = alarm_props(templates, BETA, "mobile-checkout-to-order")
    assert (p["Namespace"], p["MetricName"]) == ("EDP/Funnel", "MobileCheckoutToOrder")
    assert "Dimensions" not in p
    assert (p["Statistic"], p["Period"]) == ("Minimum", 60)
    assert (p["Threshold"], p["ComparisonOperator"]) == (0.4, "LessThanThreshold")
    assert (p["EvaluationPeriods"], p["DatapointsToAlarm"]) == (2, 2)
    assert p["TreatMissingData"] == "notBreaching"
    assert "Alerts" in p["AlarmActions"][0]["Ref"]
    assert as_dict(p["Tags"])["workload"] == "funnel"


def test_funnel_log_group_keeps_a_week(templates):
    _, lg = named(templates, FUNNEL, "AWS::Logs::LogGroup", "LogGroupName",
                  "/aws/lambda/edp-beta-funnel-writer")
    assert lg["Properties"]["RetentionInDays"] == 7


# ---------- Day 12 Task 7: the role of the local Flink job (beta only) ----------
def flink_role(templates):
    role = named(templates, FUNNEL, "AWS::IAM::Role", "RoleName", "edp-beta-flink-local")
    return role[1]["Properties"]


def test_flink_local_role_can_be_assumed_by_one_user_only(templates):
    trust = flink_role(templates)["AssumeRolePolicyDocument"]["Statement"]
    assert trust == [{
        "Action": "sts:AssumeRole",
        "Effect": "Allow",
        "Principal": {"AWS": "arn:aws:iam::496744632397:user/akshay-admin"},
    }]
    assert flink_role(templates)["MaxSessionDuration"] == 7200


def test_flink_local_role_policy_is_exactly_the_one_bronze_table(templates):
    props = flink_role(templates)
    assert not props.get("ManagedPolicyArns")
    (policy,) = props["Policies"]
    files, listing, glue = policy["PolicyDocument"]["Statement"]
    bucket = "arn:aws:s3:::edp-beta-bronze-496744632397"
    prefix = "warehouse/edp_beta_bronze.db/funnel_events"
    assert sorted(files["Action"]) == ["s3:DeleteObject", "s3:GetObject", "s3:PutObject"]
    assert files["Resource"] == f"{bucket}/{prefix}/*"
    assert listing["Action"] == "s3:ListBucket" and listing["Resource"] == bucket
    assert listing["Condition"] == {"StringLike": {"s3:prefix": [f"{prefix}/*", prefix]}}
    assert sorted(glue["Action"]) == sorted(
        ["glue:GetDatabase", "glue:GetTable", "glue:GetTables", "glue:GetPartitions",
         "glue:UpdateTable"])
    arn = "arn:aws:glue:us-east-1:496744632397"
    assert glue["Resource"] == [f"{arn}:catalog", f"{arn}:database/edp_beta_bronze",
                                f"{arn}:table/edp_beta_bronze/funnel_events"]
    everything = json.dumps(policy["PolicyDocument"])  # nothing else: no Athena, IAM, other tables
    for forbidden in ('"*"', "athena:", "iam:", "sts:", "kms:", "logs:"):
        assert forbidden not in everything
    assert all(st["Effect"] == "Allow" for st in policy["PolicyDocument"]["Statement"])


def test_flink_local_role_tags_and_stages(templates):
    tags = as_dict(flink_role(templates)["Tags"])
    assert tags["project"] == "edp" and tags["stage"] == "beta"
    assert tags["component"] == "funnel" and tags["workload"] == "funnel"
    for stage in ("gamma", "prod"):
        assert "flink-local" not in json.dumps(templates[f"edp-{stage}-orchestration"])


# ---------- alert delivery (Day 13) ----------
@pytest.mark.parametrize("stage", STAGES)
def test_alarms_may_publish_to_their_stage_topic_and_events_still_can(templates, stage):
    policy = one(templates, f"edp-{stage.name}-orchestration", "AWS::SNS::TopicPolicy")
    statements = policy["Properties"]["PolicyDocument"]["Statement"]
    (cw,) = [s for s in statements if s["Principal"] == {"Service": "cloudwatch.amazonaws.com"}]
    assert cw["Effect"] == "Allow" and cw["Action"] == "sns:Publish"
    assert cw["Condition"]["StringEquals"] == {"aws:SourceAccount": ACCOUNT}
    assert cw["Condition"]["ArnLike"] == {
        "aws:SourceArn": f"arn:aws:cloudwatch:us-east-1:{ACCOUNT}:alarm:edp-{stage.name}-*"
    }
    assert "*" not in json.dumps(cw["Principal"])
    events_ok = [s for s in statements if s["Principal"] == {"Service": "events.amazonaws.com"}]
    assert bool(events_ok) == (stage.name == "beta")  # only beta has EventBridge rules to the topic


def test_the_email_subscription_comes_only_from_the_environment(tmp_path, monkeypatch):
    from aws_cdk.assertions import Template

    from app import build_app

    fake = "someone@example.invalid"
    monkeypatch.setenv("EDP_ALERT_EMAIL", fake)
    app = build_app(outdir=str(tmp_path))
    subs = {}
    for stack in app.node.children:
        if hasattr(stack, "stack_name") and stack.stack_name.endswith("-orchestration"):
            tpl = Template.from_stack(stack).to_json()
            subs[stack.stack_name] = resources({stack.stack_name: tpl}, stack.stack_name,
                                               "AWS::SNS::Subscription")
    for name, found in subs.items():
        assert len(found) == 1, name
        (logical, res), = found.items()
        assert res["Properties"]["Protocol"] == "email" and res["Properties"]["Endpoint"] == fake
        if name == "edp-beta-orchestration":
            assert logical.startswith("AlertsEmail") and "example" not in logical
        else:  # gamma keeps its confirmed subscription: the same construct as before
            assert logical.startswith("Alerts") and not logical.startswith("AlertsEmail")


# ---------- the Text-to-SQL agent's safe area (Day 13) ----------
AGENT_ROLE = "edp-beta-text2sql-agent"
AGENT_ARN_USER = f"arn:aws:iam::{ACCOUNT}:user/akshay-admin"


def agent_role(templates):
    return named(templates, "edp-beta-lakehouse", "AWS::IAM::Role", "RoleName", AGENT_ROLE)[1]


def agent_statements(templates) -> list[dict]:
    (policy,) = agent_role(templates)["Properties"]["Policies"]
    return policy["PolicyDocument"]["Statement"]


@pytest.mark.parametrize("stage", (GAMMA, PROD), ids=lambda s: s.name)
def test_the_agent_area_exists_in_beta_only(templates, stage):
    lake = f"edp-{stage.name}-lakehouse"
    assert not [r for r in resources(templates, lake, "AWS::Glue::Database").values()
                if r["Properties"]["DatabaseInput"]["Name"].endswith("_agent_views")]
    assert not [r for r in resources(templates, lake, "AWS::IAM::Role").values()
                if "agent" in r["Properties"].get("RoleName", "")]
    assert not [r for r in resources(templates, lake, "AWS::Athena::WorkGroup").values()
                if r["Properties"]["Name"].endswith("-agent")]


def test_the_ci_role_trusts_only_this_repos_pull_request_runs(templates):
    props = ci_eval(templates)[1]["Properties"]
    assert props["MaxSessionDuration"] == 3600 and "ManagedPolicyArns" not in props
    assert props["AssumeRolePolicyDocument"]["Statement"] == [{
        "Action": "sts:AssumeRoleWithWebIdentity",
        "Effect": "Allow",
        "Principal": {"Federated": f"arn:aws:iam::{ACCOUNT}:oidc-provider/{OIDC_HOST}"},
        "Condition": {"StringEquals": {
            f"{OIDC_HOST}:aud": "sts.amazonaws.com",
            f"{OIDC_HOST}:sub":
                "repo:a-a1231@211587116/ecommerce-ai-data-platform@1482820522:pull_request",
        }},
    }]


def test_the_ci_role_can_assume_the_agent_role_and_use_eval_runs_and_nothing_else(templates):
    (policy,) = ci_eval(templates)[1]["Properties"]["Policies"]
    gold = f"arn:aws:s3:::edp-beta-gold-{ACCOUNT}"
    assert policy["PolicyDocument"]["Statement"] == [
        {"Action": "sts:AssumeRole", "Effect": "Allow",
         "Resource": f"arn:aws:iam::{ACCOUNT}:role/{AGENT_ROLE}"},
        {"Action": ["s3:GetObject", "s3:PutObject"], "Effect": "Allow",
         "Resource": f"{gold}/eval_runs/*"},
        {"Action": "s3:ListBucket", "Effect": "Allow", "Resource": gold,
         "Condition": {"StringLike": {"s3:prefix": ["eval_runs/*"]}}},
    ]


def test_the_agent_database_and_workgroup_in_beta(templates):
    lake = "edp-beta-lakehouse"
    db = glue_db(templates, lake, "edp_beta_agent_views")
    assert db["DatabaseInput"]["LocationUri"] == f"s3://edp-beta-gold-{ACCOUNT}/agent_views/"
    _, wg = named(templates, lake, "AWS::Athena::WorkGroup", "Name", "edp-beta-agent")
    config = wg["Properties"]["WorkGroupConfiguration"]
    assert config["EnforceWorkGroupConfiguration"] is True
    assert config["BytesScannedCutoffPerQuery"] == 100 * 1024**2
    assert config["ResultConfiguration"] == {
        "OutputLocation": f"s3://edp-beta-gold-{ACCOUNT}/agent_results/",
        "EncryptionConfiguration": {"EncryptionOption": "SSE_S3"},
    }
    assert config["ManagedQueryResultsConfiguration"] == {"Enabled": False}
    assert as_dict(wg["Properties"]["Tags"])["component"] == "agent"
    assert wg["DeletionPolicy"] == "Retain"


def ci_eval(templates):
    return named(templates, "edp-beta-lakehouse", "AWS::IAM::Role", "RoleName", "edp-beta-ci-eval")


def test_only_the_admin_user_and_the_ci_role_can_assume_the_agent_role_for_two_hours(templates):
    props = agent_role(templates)["Properties"]
    assert props["MaxSessionDuration"] == 2 * 3600
    logical, _ = ci_eval(templates)
    assert props["AssumeRolePolicyDocument"]["Statement"] == [
        {"Action": "sts:AssumeRole", "Effect": "Allow", "Principal": {"AWS": AGENT_ARN_USER}},
        {"Action": "sts:AssumeRole", "Effect": "Allow",
         "Principal": {"AWS": {"Fn::GetAtt": [logical, "Arn"]}}},
    ]
    assert "ManagedPolicyArns" not in props  # inline permissions only


def test_the_agent_role_can_only_use_its_workgroup_its_database_its_prefixes_and_two_models(
        templates):
    got = {}
    for st in agent_statements(templates):
        assert st["Effect"] == "Allow"
        for action in as_list(st["Action"]):
            assert "*" not in action, action
        for resource in as_list(st["Resource"]):
            assert resource != "*"
        got[tuple(sorted(as_list(st["Action"])))] = st
    glue_arn = f"arn:aws:glue:us-east-1:{ACCOUNT}"
    gold = f"arn:aws:s3:::edp-beta-gold-{ACCOUNT}"

    athena = got[("athena:GetQueryExecution", "athena:GetQueryResults",
                  "athena:StartQueryExecution", "athena:StopQueryExecution")]
    assert athena["Resource"] == f"arn:aws:athena:us-east-1:{ACCOUNT}:workgroup/edp-beta-agent"
    glue_st = got[("glue:GetDatabase", "glue:GetPartitions", "glue:GetTable", "glue:GetTables")]
    assert sorted(glue_st["Resource"]) == [
        f"{glue_arn}:catalog", f"{glue_arn}:database/edp_beta_agent_views",
        f"{glue_arn}:table/edp_beta_agent_views/*"]
    assert got[("s3:GetObject",)]["Resource"] == f"{gold}/agent_views/*"
    results = got[("s3:AbortMultipartUpload", "s3:GetObject", "s3:ListMultipartUploadParts",
                   "s3:PutObject")]
    assert results["Resource"] == f"{gold}/agent_results/*"
    listing = got[("s3:ListBucket",)]
    assert listing["Resource"] == gold
    assert listing["Condition"] == {"StringLike": {"s3:prefix": ["agent_views/*",
                                                                 "agent_results/*"]}}
    bedrock = got[("bedrock:InvokeModel",)]
    assert sorted(bedrock["Resource"]) == [
        "arn:aws:bedrock:us-east-1::foundation-model/amazon.nova-lite-v1:0",
        "arn:aws:bedrock:us-east-1::foundation-model/amazon.nova-pro-v1:0"]
    put_logs = got[("s3:PutObject",)]  # the log lines: write only, on that prefix only
    assert put_logs["Resource"] == f"{gold}/agent_logs/*"
    assert len(got) == 8


def test_the_agent_role_reaches_no_bronze_silver_or_gold_table_and_no_other_workgroup(templates):
    text = json.dumps(agent_statements(templates))
    for forbidden in ("edp_beta_bronze", "edp_beta_silver", "edp_beta_gold", "edp-beta-bronze",
                      "edp-beta-silver", "workgroup/edp-beta-dbt", "workgroup/primary",
                      "_athena/", "dim_customer", "edp_beta_audit"):
        assert forbidden not in text, forbidden
    gold_resources = [r for st in agent_statements(templates) for r in as_list(st["Resource"])
                      if "edp-beta-gold" in r]
    assert all("/agent_views/" in r or "/agent_results/" in r or "/agent_logs/" in r
               or r.endswith("-gold-" + ACCOUNT) for r in gold_resources)


# ---------- the agent's log: write-only for the role, 30-day expiry, its own database ----------
def test_the_agent_log_database_and_table_with_date_projection(templates):
    lake = "edp-beta-lakehouse"
    db = glue_db(templates, lake, "edp_beta_agent_logs")
    assert db["DatabaseInput"]["LocationUri"] == f"s3://edp-beta-gold-{ACCOUNT}/agent_logs/"
    (table,) = [r for r in resources(templates, lake, "AWS::Glue::Table").values()
                if r["Properties"]["DatabaseName"] == "edp_beta_agent_logs"]
    ti = table["Properties"]["TableInput"]
    assert ti["Name"] == "text2sql_log" and ti["TableType"] == "EXTERNAL_TABLE"
    assert table["DeletionPolicy"] == "Retain"
    params = ti["Parameters"]
    assert params["projection.enabled"] == "true" and params["projection.date.type"] == "date"
    assert params["projection.date.format"] == "yyyy-MM-dd"
    assert params["storage.location.template"] == (
        f"s3://edp-beta-gold-{ACCOUNT}/agent_logs/date=${{date}}/")
    assert [c["Name"] for c in ti["PartitionKeys"]] == ["date"]
    sd = ti["StorageDescriptor"]
    assert sd["SerdeInfo"]["SerializationLibrary"] == "org.apache.hive.hcatalog.data.JsonSerDe"
    import sys

    sys.path.insert(0, str(REPO_ROOT))
    from agent import log

    assert [c["Name"] for c in sd["Columns"]] == list(log.FIELDS)  # the writer and the table agree


@pytest.mark.parametrize("stage", (GAMMA, PROD), ids=lambda s: s.name)
def test_no_agent_log_outside_beta(templates, stage):
    lake = f"edp-{stage.name}-lakehouse"
    assert not [r for r in resources(templates, lake, "AWS::Glue::Table").values()
                if "agent" in r["Properties"]["DatabaseName"]]
    for bucket in resources(templates, lake, "AWS::S3::Bucket").values():
        assert "LifecycleConfiguration" not in bucket["Properties"] or not any(
            "agent" in rule.get("Id", "")
            for rule in bucket["Properties"]["LifecycleConfiguration"]["Rules"])


def test_agent_logs_expire_after_30_days_on_that_prefix_only(templates):
    _, gold = named(templates, "edp-beta-lakehouse", "AWS::S3::Bucket", "BucketName",
                    f"edp-beta-gold-{ACCOUNT}")
    (rule,) = gold["Properties"]["LifecycleConfiguration"]["Rules"]
    assert rule["Id"] == "expire-agent-logs" and rule["Status"] == "Enabled"
    assert rule["Prefix"] == "agent_logs/" and rule["ExpirationInDays"] == 30


def test_the_agent_role_can_write_its_log_but_not_read_or_query_it(templates):
    allowed = [st for st in agent_statements(templates)
               if any("agent_logs" in r for r in as_list(st["Resource"]))]
    assert len(allowed) == 1 and as_list(allowed[0]["Action"]) == ["s3:PutObject"]
    text = json.dumps([st for st in agent_statements(templates) if st not in allowed])
    assert "agent_logs" not in text and "text2sql_log" not in text
    glue_st = [st for st in agent_statements(templates)
               if any(a.startswith("glue:") for a in as_list(st["Action"]))]
    assert all("agent_logs" not in r for st in glue_st for r in as_list(st["Resource"]))
    listing = [st for st in agent_statements(templates) if "s3:ListBucket" in as_list(st["Action"])]
    assert "agent_logs/*" not in json.dumps(listing)
