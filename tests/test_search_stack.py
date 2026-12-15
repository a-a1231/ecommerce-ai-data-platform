"""The search stack (infra/stacks/search.py) and the workflow that deletes it
(.github/workflows/destroy-search.yml). They only synthesize and read files: no AWS access."""
from __future__ import annotations

import json
import re
import shutil

import pytest

from stages import BETA, GAMMA, PROD, REPO_ROOT, STAGES

pytest.importorskip("aws_cdk")
pytestmark = pytest.mark.skipif(not shutil.which("node"), reason="CDK needs node (jsii)")

STACK = "edp-beta-search"
WORKFLOWS = REPO_ROOT / ".github" / "workflows"


@pytest.fixture(scope="module")
def templates(tmp_path_factory) -> dict[str, dict]:
    from aws_cdk.assertions import Template

    from app import build_app

    app = build_app(outdir=str(tmp_path_factory.mktemp("cdk-out")))
    return {s.stack_name: Template.from_stack(s).to_json()
            for s in app.node.children if hasattr(s, "stack_name")}


@pytest.fixture(scope="module")
def domain(templates) -> dict:
    (resource,) = templates[STACK]["Resources"].values()  # one resource, so one to look at
    return resource


def as_dict(tags) -> dict:
    return {t["Key"]: t["Value"] for t in tags}


# ---------- the stack ----------
def test_only_beta_has_a_search_stack_and_it_has_one_resource(templates):
    assert [name for name in templates if name.endswith("-search")] == [STACK]
    assert [s.name for s in STAGES if s.search] == ["beta"]
    assert not GAMMA.search and not PROD.search and BETA.search_domain == "edp-beta-search"
    assert [r["Type"] for r in templates[STACK]["Resources"].values()] == [
        "AWS::OpenSearchService::Domain"]  # deleting the stack deletes this and nothing else
    assert "Outputs" not in templates[STACK]  # the endpoint is looked up at run time


def test_the_domain_is_one_small_node_in_one_az_without_masters(domain):
    props = domain["Properties"]
    assert props["DomainName"] == "edp-beta-search"
    assert props["EngineVersion"] == "OpenSearch_2.19"  # the latest 2.x on the account
    assert props["ClusterConfig"] == {
        "InstanceType": "t3.small.search", "InstanceCount": 1,
        "DedicatedMasterEnabled": False, "ZoneAwarenessEnabled": False}
    assert props["EBSOptions"] == {"EBSEnabled": True, "VolumeType": "gp3", "VolumeSize": 10}


def test_the_domain_is_encrypted_everywhere_and_only_speaks_https(domain):
    props = domain["Properties"]
    assert props["EncryptionAtRestOptions"] == {"Enabled": True}
    assert props["NodeToNodeEncryptionOptions"] == {"Enabled": True}
    endpoint = props["DomainEndpointOptions"]
    assert endpoint["EnforceHTTPS"] is True
    assert re.fullmatch(r"Policy-Min-TLS-1-[23]-.*", endpoint["TLSSecurityPolicy"])
    assert "AdvancedSecurityOptions" not in props  # access is the IAM policy below
    assert "VPCOptions" not in props and "SnapshotOptions" not in props


def test_the_access_policy_names_two_iam_principals_and_is_never_open(domain):
    policy = domain["Properties"]["AccessPolicies"]
    (statement,) = policy["Statement"]
    assert statement["Effect"] == "Allow"
    assert statement["Principal"] == {"AWS": [
        "arn:aws:iam::496744632397:user/akshay-admin",
        "arn:aws:iam::496744632397:role/edp-beta-metadata-embed-role"]}
    assert statement["Action"] == "es:ESHttp*"  # the data plane, not es:*
    assert statement["Resource"] == "arn:aws:es:us-east-1:496744632397:domain/edp-beta-search/*"
    text = json.dumps(policy)
    assert '"*"' not in text.replace(statement["Resource"], "")  # no "*" principal or action
    assert "Condition" not in text and "NotPrincipal" not in text


def test_the_embed_role_in_the_policy_is_the_one_the_lakehouse_stack_creates(templates):
    roles = [r["Properties"]["RoleName"]
             for r in templates["edp-beta-lakehouse"]["Resources"].values()
             if r["Type"] == "AWS::IAM::Role" and "RoleName" in r["Properties"]]
    assert BETA.resource("metadata-embed-role") in roles


def test_deleting_the_stack_deletes_the_domain(domain):
    assert domain["DeletionPolicy"] == "Delete" and domain["UpdateReplacePolicy"] == "Delete"


def test_the_domain_is_tagged_with_project_stage_component_owner_and_workload(domain):
    assert as_dict(domain["Properties"]["Tags"]) == {
        "project": "edp", "stage": "beta", "component": "search", "owner": "data-eng",
        "workload": "search"}


# ---------- CD never makes it ----------
def deploy_commands(workflow: dict) -> list[str]:
    return [" ".join(step["run"].split()) for job in workflow["jobs"].values()
            for step in job["steps"] if "cdk deploy" in step.get("run", "")]


def test_cd_names_its_stacks_and_search_is_not_one_of_them():
    import yaml

    cd = yaml.safe_load((WORKFLOWS / "cd.yml").read_text())
    commands = deploy_commands(cd)
    assert len(commands) == 3
    for stage, command in zip(("beta", "gamma", "prod"), commands, strict=True):
        assert command.startswith(
            f"cdk deploy edp-{stage}-ingestion edp-{stage}-lakehouse edp-{stage}-orchestration ")
        assert "search" not in command and "--all" not in command and "*" not in command


# ---------- the destroy workflow ----------
@pytest.fixture(scope="module")
def destroy() -> dict:
    import yaml

    return yaml.safe_load((WORKFLOWS / "destroy-search.yml").read_text())


def triggers(workflow: dict) -> dict:
    return workflow.get("on") or workflow[True]  # YAML 1.1 reads a bare `on` as True


def test_destroy_runs_only_by_hand_and_asks_for_the_stack_name(destroy):
    assert list(triggers(destroy)) == ["workflow_dispatch"]
    (confirm,) = triggers(destroy)["workflow_dispatch"]["inputs"].values()
    assert confirm["required"] is True and "edp-beta-search" in confirm["description"]
    check = next(s for s in destroy["jobs"]["destroy"]["steps"] if s.get("name") ==
                 "Check the confirmation")
    assert '"$CONFIRM" != "edp-beta-search"' in check["run"] and "exit 1" in check["run"]
    assert check["env"] == {"CONFIRM": "${{ inputs.confirm }}"}  # input via env, not in the script


def test_destroy_runs_cdk_destroy_for_that_one_stack_and_nothing_else(destroy):
    commands = [" ".join(s["run"].split()) for s in destroy["jobs"]["destroy"]["steps"]
                if "cdk " in s.get("run", "") and "destroy" in s.get("run", "")]
    assert commands == ["cdk destroy edp-beta-search --force --no-notices"]
    text = (WORKFLOWS / "destroy-search.yml").read_text()
    assert "--all" not in text and "edp-gamma" not in text and "edp-prod" not in text
    assert "cdk deploy" not in text and "cdk bootstrap" not in text
    assert text.count("edp-beta-") == text.count("edp-beta-search")  # no other beta stack named


def test_destroy_goes_through_the_oidc_role_on_main_in_the_beta_environment(destroy):
    job = destroy["jobs"]["destroy"]
    assert job["if"] == "github.ref == 'refs/heads/main'"
    assert job["environment"] == "beta"
    assert job["permissions"] == {"id-token": "write", "contents": "read"}
    assert destroy["permissions"] == {"contents": "read"}
    assert destroy["env"]["DEPLOY_ROLE"] == "arn:aws:iam::496744632397:role/edp-github-deploy"
    uses = [s["uses"] for s in job["steps"] if "uses" in s]
    assert any(u.startswith("aws-actions/configure-aws-credentials@") for u in uses)
    text = (WORKFLOWS / "destroy-search.yml").read_text()
    assert not re.search(r"AWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY)|aws-access-key", text)  # no keys


def test_destroy_never_runs_two_at_once_and_never_cancels_one_half_way(destroy):
    assert destroy["concurrency"] == {"group": "search-stack", "cancel-in-progress": False}
    assert destroy["jobs"]["destroy"]["timeout-minutes"] <= 60


# ---------- the deploy workflow ----------
@pytest.fixture(scope="module")
def deploy() -> dict:
    import yaml

    return yaml.safe_load((WORKFLOWS / "deploy-search.yml").read_text())


def test_deploy_runs_only_by_hand_and_asks_for_the_stack_name(deploy):
    assert list(triggers(deploy)) == ["workflow_dispatch"]
    (confirm,) = triggers(deploy)["workflow_dispatch"]["inputs"].values()
    assert confirm["required"] is True and "edp-beta-search" in confirm["description"]
    check = next(s for s in deploy["jobs"]["deploy"]["steps"] if s.get("name") ==
                 "Check the confirmation")
    assert '"$CONFIRM" != "edp-beta-search"' in check["run"] and "exit 1" in check["run"]
    assert check["env"] == {"CONFIRM": "${{ inputs.confirm }}"}


def test_deploy_runs_cdk_deploy_for_that_one_stack_and_nothing_else(deploy):
    commands = [" ".join(s["run"].split()) for s in deploy["jobs"]["deploy"]["steps"]
                if "cdk " in s.get("run", "") and "deploy" in s.get("run", "")]
    assert commands == ["cdk deploy edp-beta-search --require-approval never --no-notices"]
    text = (WORKFLOWS / "deploy-search.yml").read_text()
    assert "--all" not in text and "edp-gamma" not in text and "edp-prod" not in text
    assert "cdk destroy" not in text and "cdk bootstrap" not in text
    assert text.count("edp-beta-") == text.count("edp-beta-search")  # no other beta stack named


def test_deploy_goes_through_the_oidc_role_on_main_in_the_beta_environment(deploy):
    job = deploy["jobs"]["deploy"]
    assert job["if"] == "github.ref == 'refs/heads/main'"
    assert job["environment"] == "beta"
    assert job["permissions"] == {"id-token": "write", "contents": "read"}
    assert deploy["permissions"] == {"contents": "read"}
    assert deploy["env"]["DEPLOY_ROLE"] == "arn:aws:iam::496744632397:role/edp-github-deploy"
    uses = [s["uses"] for s in job["steps"] if "uses" in s]
    assert any(u.startswith("aws-actions/configure-aws-credentials@") for u in uses)
    text = (WORKFLOWS / "deploy-search.yml").read_text()
    assert not re.search(r"AWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY)|aws-access-key", text)  # no keys


def test_deploy_and_destroy_share_one_lock_so_they_never_overlap(deploy, destroy):
    assert deploy["concurrency"] == destroy["concurrency"] == {
        "group": "search-stack", "cancel-in-progress": False}
    assert deploy["jobs"]["deploy"]["timeout-minutes"] <= 60
