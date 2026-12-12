"""Tests for the CDK app in infra/. They only synthesize templates: no AWS access.

The "beta matches" tests hold the values read from the live beta resources (2026-12-08), because
the next step imports those resources into these stacks. If a value here changes, the real
resource has to change with it, or the import will not match.
"""

from __future__ import annotations

import json
import re
import shutil

import pytest

import dq_alerts
from stages import ACCOUNT, BETA, GAMMA, PROD, REPO_ROOT, STAGES

pytest.importorskip("aws_cdk")
pytestmark = pytest.mark.skipif(not shutil.which("node"), reason="CDK needs node (jsii)")

LANDING_LIFECYCLE = json.loads((REPO_ROOT / "config/s3/landing-lifecycle.json").read_text())
COMPONENTS = ("ingestion", "lakehouse", "orchestration")

# Every IAM statement we write or generate is checked for "*". These are the only wildcard
# resources allowed, each with its reason. Empty on purpose: nothing needs one (the two statements
# below are allowed by their exact content instead).
ALLOWED_WILDCARD_RESOURCES: dict[str, str] = {}

TAGGABLE = {
    "AWS::S3::Bucket",
    "AWS::IAM::Role",
    "AWS::Lambda::Function",
    "AWS::Lambda::EventSourceMapping",
    "AWS::Glue::Job",  # AWS::Glue::Database has no Tags property in CloudFormation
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
GET_DATA_ACCESS_STATEMENT = {  # the reader roles; this action has no resource-level permissions
    "Sid": "LakeFormationDataAccess",
    "Action": "lakeformation:GetDataAccess",
    "Effect": "Allow",
    "Resource": "*",
}
# Resources CDK adds for BucketDeployment: its helper function and role, no choice of ours.
HELPER_PREFIX = "CustomCDKBucketDeployment"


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
    return {k: v for k, v in templates[stack]["Resources"].items() if v["Type"] == type_}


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
def test_nine_stage_stacks_plus_the_account_stack(templates):
    expected = {f"edp-{s.name}-{c}" for s in STAGES for c in COMPONENTS} | {"edp-account"}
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
    assert dbs == {f"edp_{n}_bronze", f"edp_{n}_silver", f"edp_{n}_gold"}
    jobs = {r["Properties"]["Name"] for r in resources(templates, lake, "AWS::Glue::Job").values()}
    assert jobs == {f"edp-{n}-bronze-load", f"edp-{n}-silver-load"}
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
        f"edp-{n}-engineer",
        f"edp-{n}-analyst",
        f"edp-{n}-bi",
    }
    assert one(templates, orch, "AWS::SNS::Topic")["Properties"]["TopicName"] == f"edp-{n}-alerts"
    rule = one(templates, orch, "AWS::Events::Rule")["Properties"]["Name"]
    assert rule == f"edp-{n}-load-failed"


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
        if statement in (DQ_METRIC_STATEMENT, GET_DATA_ACCESS_STATEMENT):  # explained above
            continue
        for resource in as_list(statement.get("Resource", [])):
            if resource == "*":
                assert where in ALLOWED_WILDCARD_RESOURCES, f"{stack}/{where}: Resource * (why?)"


def test_wildcard_allow_list_has_no_stale_entries():
    assert ALLOWED_WILDCARD_RESOURCES == {}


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
    assert len(ours) == 5  # the Bronze role, the Silver role and the 3 reader roles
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
    assert props["ExecutionProperty"] == {"MaxConcurrentRuns": 1}
    assert props["DefaultArguments"] == {
        "--datalake-formats": "iceberg",
        "--landing_bucket": "edp-beta-landing-496744632397",
        "--bronze_bucket": "edp-beta-bronze-496744632397",
        "--source": "orders",
        "--stage": "beta",  # new: the live job gets it at the first deploy
        "--dq_metrics": "true",
        "--enable-continuous-cloudwatch-log": "true",
        "--extra-py-files": (
            "s3://edp-beta-bronze-496744632397/_jobs/glue/bronze_dq.py,"
            "s3://edp-beta-bronze-496744632397/_jobs/glue/dq_alerts.py"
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
    assert args["--extra-py-files"] == f"{prefix}bronze_dq.py,{prefix}dq_alerts.py"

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
    _, role = named(templates, lake, "AWS::IAM::Role", "RoleName", f"edp-{stage.name}-glue-role")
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
    assert props["DefaultArguments"] == {
        "--datalake-formats": "iceberg",
        "--silver_bucket": f"edp-{n}-silver-{ACCOUNT}",
        "--stage": n,
        "--dq_metrics": "true" if n == "beta" else "false",
        "--enable-continuous-cloudwatch-log": "true",
        "--extra-py-files": (
            f"s3://edp-{n}-silver-{ACCOUNT}/_jobs/glue/silver_dq.py,"
            f"s3://edp-{n}-silver-{ACCOUNT}/_jobs/glue/dq_alerts.py"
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
    _, wg = named(templates, lake, "AWS::Athena::WorkGroup", "Name", f"edp-{stage.name}-dbt")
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
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject",
        "s3:ListBucket",
    }
    assert silver_s3["Resource"] == [
        f"arn:aws:s3:::edp-{n}-silver-{ACCOUNT}",
        f"arn:aws:s3:::edp-{n}-silver-{ACCOUNT}/*",
    ]
    assert set(bronze_glue["Action"]) == {
        "glue:GetDatabase",
        "glue:GetTable",
        "glue:GetTables",
        "glue:GetPartitions",
    }
    assert bronze_glue["Resource"] == [
        f"{g}:catalog",
        f"{g}:database/edp_{n}_bronze",
        f"{g}:table/edp_{n}_bronze/*",
    ]
    assert set(silver_glue["Action"]) == {
        "glue:GetDatabase",
        "glue:GetTable",
        "glue:GetTables",
        "glue:GetPartitions",
        "glue:CreateTable",
        "glue:UpdateTable",
    }
    assert silver_glue["Resource"] == [
        f"{g}:catalog",
        f"{g}:database/edp_{n}_silver",
        f"{g}:table/edp_{n}_silver/*",
    ]
    assert set(logs["Action"]) == {
        "logs:CreateLogGroup",
        "logs:CreateLogStream",
        "logs:PutLogEvents",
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
    assert prefixes == [
        "_jobs/config/dq/",
        "_jobs/config/silver/",  # for the Silver job
        "_jobs/config/silver/",  # the Bronze job's copy, for its column check
        "_jobs/config/sources/",
        "_jobs/glue/",  # the Bronze script and bronze_dq.py
        "_jobs/glue/",  # the Silver script and silver_dq.py
        "_jobs/jars/",  # Deequ for the Silver job
        "_jobs/python/",  # the pydeequ wheel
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
    assert to_silver == ["_jobs/config/silver/", "_jobs/glue/", "_jobs/jars/", "_jobs/python/"]
    assert to_bronze == [
        "_jobs/config/dq/",
        "_jobs/config/silver/",
        "_jobs/config/sources/",
        "_jobs/glue/",
    ]


@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_failure_rule_watches_the_stage_job_and_publishes_to_the_topic(templates, stage):
    stack = f"edp-{stage.name}-orchestration"
    rule = one(templates, stack, "AWS::Events::Rule")["Properties"]
    assert rule["EventPattern"] == {
        "source": ["aws.glue"],
        "detail-type": ["Glue Job State Change"],
        "detail": {
            "jobName": [f"edp-{stage.name}-bronze-load", f"edp-{stage.name}-silver-load"],
            "state": ["FAILED", "TIMEOUT"],
        },
    }
    (target,) = rule["Targets"]
    assert "Alerts" in target["Arn"]["Ref"]
    (policy,) = [s for _, s in statements(templates[stack])]
    assert policy["Action"] == "sns:Publish"
    assert policy["Principal"] == {"Service": "events.amazonaws.com"}


@pytest.mark.parametrize("level", ["critical", "warning"])
def test_beta_has_one_alarm_per_dq_level(templates, level):
    _, alarm = named(
        templates,
        "edp-beta-orchestration",
        "AWS::CloudWatch::Alarm",
        "AlarmName",
        f"edp-beta-dq-{level}",
    )
    props = alarm["Properties"]
    assert props["Threshold"] == 0
    assert props["ComparisonOperator"] == "GreaterThanThreshold"
    assert props["EvaluationPeriods"] == 1
    assert props["TreatMissingData"] == "notBreaching"
    assert "AlarmActions" not in props  # email is Phase 7
    (math,) = [m for m in props["Metrics"] if "Expression" in m]
    assert math["Expression"] == "SUM([bronze, silver, gold])"
    stats = [m["MetricStat"] for m in props["Metrics"] if "MetricStat" in m]
    assert {(m["Stat"], m["Period"]) for m in stats} == {("Sum", 300)}
    metrics = [m["Metric"] for m in stats]
    assert {m["Namespace"] for m in metrics} == {dq_alerts.NAMESPACE}
    assert {m["MetricName"] for m in metrics} == {dq_alerts.METRIC}
    got = sorted(tuple((d["Name"], d["Value"]) for d in m["Dimensions"]) for m in metrics)
    assert got == [(("Layer", layer), ("Level", level)) for layer in ("bronze", "gold", "silver")]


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
    assert len(status["alarms"]) == 2
    assert "edp_beta_gold.dq_history" in text["markdown"]
    assert "edp_beta_gold.dq_daily" in text["markdown"]


@pytest.mark.parametrize("stage", [GAMMA, PROD], ids=lambda s: s.name)
def test_gamma_and_prod_have_no_dq_alarm_or_dashboard(templates, stage):
    """The metric has no stage dimension, so a second set would only repeat beta's."""
    stack = f"edp-{stage.name}-orchestration"
    assert not resources(templates, stack, "AWS::CloudWatch::Alarm")
    assert not resources(templates, stack, "AWS::CloudWatch::Dashboard")


def test_alarm_metrics_stay_under_the_free_ten(templates):
    used = [
        sum("MetricStat" in m for m in res["Properties"].get("Metrics", [])) or 1
        for template in templates.values()
        for res in template["Resources"].values()
        if res["Type"] == "AWS::CloudWatch::Alarm"
    ]
    assert len(used) == 2
    assert sum(used) == 6  # free tier: 10
    dashboards = sum(
        res["Type"] == "AWS::CloudWatch::Dashboard"
        for template in templates.values()
        for res in template["Resources"].values()
    )
    assert dashboards == 1  # free tier: 3


# ---------- account stack (edp-account): GitHub OIDC role and the deny policy ----------
ACCOUNT_STACK = "edp-account"
OIDC_HOST = "token.actions.githubusercontent.com"
# The sub GitHub really sends for this repo (immutable form: owner and repo ids). Seen in CloudTrail
# on the first CD run: repo:a-a1231@211587116/ecommerce-ai-data-platform@1482820522:environment:beta
REPO = "a-a1231@211587116/ecommerce-ai-data-platform@1482820522"


def deploy_role(templates) -> dict:
    return named(templates, ACCOUNT_STACK, "AWS::IAM::Role", "RoleName", "edp-github-deploy")[1][
        "Properties"
    ]


def test_account_stack_holds_only_the_oidc_provider_the_role_and_the_deny_policy(templates):
    types = sorted(r["Type"] for r in templates[ACCOUNT_STACK]["Resources"].values())
    assert types == [
        "AWS::IAM::ManagedPolicy",
        "AWS::IAM::OIDCProvider",
        "AWS::IAM::Role",  # the deploy role
        "AWS::IAM::Role",  # the Lake Formation opt-in role
        "AWS::LakeFormation::DataLakeSettings",
    ]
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
            [
                f"arn:aws:glue:{p}:catalog",
                f"arn:aws:glue:{p}:database/edp_gamma_silver",
                f"arn:aws:glue:{p}:table/edp_gamma_silver/*",
            ],
        ),
        "ReadGammaSilver": (
            ["s3:GetBucketLocation", "s3:GetObject", "s3:ListBucket"],
            [
                f"arn:aws:s3:::edp-gamma-silver-{ACCOUNT}",
                f"arn:aws:s3:::edp-gamma-silver-{ACCOUNT}/*",
            ],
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


# ---------- reader access (Lake Formation hybrid mode) ----------
READER_LAYERS = {
    "engineer": ("bronze", "silver", "gold"),
    "analyst": ("silver", "gold"),
    "bi": ("gold",),
}


def reader_roles(templates, stage) -> dict[str, tuple[str, dict]]:
    lake = f"edp-{stage.name}-lakehouse"
    return {
        suffix: named(templates, lake, "AWS::IAM::Role", "RoleName", f"edp-{stage.name}-{suffix}")
        for suffix in READER_LAYERS
    }


@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_reader_roles_are_assumable_only_by_akshay_admin(templates, stage):
    for _, role in reader_roles(templates, stage).values():
        trust = role["Properties"]["AssumeRolePolicyDocument"]["Statement"]
        assert len(trust) == 1
        assert trust[0]["Action"] == "sts:AssumeRole" and trust[0]["Effect"] == "Allow"
        assert trust[0]["Principal"] == {"AWS": f"arn:aws:iam::{ACCOUNT}:user/akshay-admin"}
        assert "Condition" not in trust[0]


@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_reader_roles_have_athena_and_catalog_read_but_no_s3_and_no_writes(templates, stage):
    for suffix, (_, role) in reader_roles(templates, stage).items():
        (policy,) = role["Properties"]["Policies"]
        actions = {a for st in policy["PolicyDocument"]["Statement"] for a in as_list(st["Action"])}
        assert not [a for a in actions if a.startswith(("s3:", "kms:", "iam:"))], suffix
        assert "athena:StartQueryExecution" in actions and "glue:GetTable" in actions
        assert "lakeformation:GetDataAccess" in actions
        assert not [a for a in actions if a.startswith("glue:") and not a.startswith("glue:Get")]
        for st in policy["PolicyDocument"]["Statement"]:
            if st["Action"] != "lakeformation:GetDataAccess":
                assert "*" not in as_list(st["Resource"])
        assert role["Properties"]["Tags"], suffix
        assert as_dict(role["Properties"]["Tags"])["component"] == suffix


@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_the_three_locations_are_registered_in_hybrid_mode(templates, stage):
    lake = f"edp-{stage.name}-lakehouse"
    locations = resources(templates, lake, "AWS::LakeFormation::Resource").values()
    arns = {r["Properties"]["ResourceArn"] for r in locations}
    assert arns == {
        f"arn:aws:s3:::edp-{stage.name}-{layer}-{ACCOUNT}" for layer in READER_LAYERS["engineer"]
    }
    for r in locations:
        assert r["Properties"]["HybridAccessEnabled"] is True
        assert r["Properties"]["UseServiceLinkedRole"] is True
        assert r["DeletionPolicy"] == "Delete"  # holds no data; see the DESTROY test


@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_grants_follow_decision_a(templates, stage):
    """engineer: all 3 databases; analyst: silver + gold; bi: gold. SELECT/DESCRIBE only, no grant
    option, and a database DESCRIBE next to every table grant."""
    lake = f"edp-{stage.name}-lakehouse"
    roles = {name: suffix for suffix, (name, _) in reader_roles(templates, stage).items()}
    seen: dict[str, dict[str, dict[str, set]]] = {s: {} for s in READER_LAYERS}
    for res in resources(templates, lake, "AWS::LakeFormation::PrincipalPermissions").values():
        props = res["Properties"]
        suffix = roles[props["Principal"]["DataLakePrincipalIdentifier"]["Fn::GetAtt"][0]]
        assert props["PermissionsWithGrantOption"] == []
        resource = props["Resource"]
        kind = "Table" if "Table" in resource else "Database"
        database = (
            resource["Table"]["DatabaseName"] if kind == "Table" else resource["Database"]["Name"]
        )
        if kind == "Table":
            assert resource["Table"]["TableWildcard"] == {}
        seen[suffix].setdefault(database, {})[kind] = set(props["Permissions"])
    for suffix, layers in READER_LAYERS.items():
        assert set(seen[suffix]) == {f"edp_{stage.name}_{layer}" for layer in layers}, suffix
        for grants in seen[suffix].values():
            assert grants == {"Database": {"DESCRIBE"}, "Table": {"SELECT", "DESCRIBE"}}


@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_every_grant_has_a_matching_opt_in_run_by_the_account_role(templates, stage):
    lake = f"edp-{stage.name}-lakehouse"
    grants = resources(templates, lake, "AWS::LakeFormation::PrincipalPermissions")
    optins = resources(templates, lake, "Custom::AWS")
    assert len(optins) == len(grants) == 12  # (3 + 2 + 1 layers) x (database, tables)
    for res in optins.values():
        create = json.dumps(res["Properties"]["Create"])
        assert (
            "createLakeFormationOptIn" in create
            and "TableWildcard" in create
            or "Database" in create
        )
        assert "deleteLakeFormationOptIn" in json.dumps(res["Properties"]["Delete"])
    # the helper Lambda runs as the account-level role, which is a data lake administrator
    roles = [
        f["Properties"]["Role"]
        for f in resources(templates, lake, "AWS::Lambda::Function").values()
    ]
    assert f"arn:aws:iam::{ACCOUNT}:role/edp-lf-optin" in roles


def test_account_stack_keeps_the_admins_and_the_iam_defaults(templates):
    settings = one(templates, ACCOUNT_STACK, "AWS::LakeFormation::DataLakeSettings")["Properties"]
    admins = [a["DataLakePrincipalIdentifier"] for a in settings["Admins"]]
    assert f"arn:aws:iam::{ACCOUNT}:user/akshay-admin" in admins
    assert f"arn:aws:iam::{ACCOUNT}:role/cdk-hnb659fds-cfn-exec-role-{ACCOUNT}-us-east-1" in admins
    assert len(admins) == 3  # + the opt-in role
    for key in ("CreateDatabaseDefaultPermissions", "CreateTableDefaultPermissions"):
        (default,) = settings[key]
        assert default["Principal"]["DataLakePrincipalIdentifier"] == "IAM_ALLOWED_PRINCIPALS"
        assert default["Permissions"] == ["ALL"]  # hybrid mode: the existing IAM paths stay open


def test_opt_in_role_can_read_the_glue_catalog_of_the_edp_databases_only(templates):
    """The opt-in call reads the database and tables first (a deploy failed without this)."""
    _, role = named(templates, ACCOUNT_STACK, "AWS::IAM::Role", "RoleName", "edp-lf-optin")
    (policy,) = role["Properties"]["Policies"]
    statements = policy["PolicyDocument"]["Statement"]
    glue = next(st for st in statements if st["Sid"] == "ReadGlueCatalog")
    assert sorted(as_list(glue["Action"])) == [
        "glue:GetDatabase",
        "glue:GetTable",
        "glue:GetTables",
    ]
    assert sorted(as_list(glue["Resource"])) == [
        f"arn:aws:glue:us-east-1:{ACCOUNT}:catalog",
        f"arn:aws:glue:us-east-1:{ACCOUNT}:database/edp_*",
        f"arn:aws:glue:us-east-1:{ACCOUNT}:table/edp_*/*",
    ]
    actions = {a for st in policy["PolicyDocument"]["Statement"] for a in as_list(st["Action"])}
    assert not [a for a in actions if a.startswith(("s3:", "iam:"))]


ACCESS_TYPES = (
    "AWS::LakeFormation::Resource",
    "AWS::LakeFormation::PrincipalPermissions",
    "Custom::AWS",  # the opt-ins
)


@pytest.mark.parametrize("stage", STAGES, ids=lambda s: s.name)
def test_no_access_resource_is_retained_because_none_holds_data(templates, stage):
    lake = f"edp-{stage.name}-lakehouse"
    checked = 0
    for type_ in ACCESS_TYPES:
        for name, res in resources(templates, lake, type_).items():
            assert res.get("DeletionPolicy", "Delete") == "Delete", f"{lake}/{name}"
            assert res.get("UpdateReplacePolicy", "Delete") == "Delete", f"{lake}/{name}"
            checked += 1
    assert checked == 3 + 12 + 12  # locations + grants + opt-ins
    for suffix in READER_LAYERS:
        _, role = named(templates, lake, "AWS::IAM::Role", "RoleName", f"edp-{stage.name}-{suffix}")
        assert role.get("DeletionPolicy", "Delete") == "Delete", suffix
        assert role.get("UpdateReplacePolicy", "Delete") == "Delete", suffix
