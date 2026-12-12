"""Reader access per stage: three roles and their Lake Formation permissions (decision A).

    edp-<stage>-engineer   Bronze + Silver + Gold
    edp-<stage>-analyst    Silver + Gold
    edp-<stage>-bi         Gold only

Lake Formation runs in HYBRID mode: the three data locations are registered with hybrid access, so
the Glue jobs, dbt, CD and the stage check keep using IAM exactly as before. Only these three roles
are opted in; for them Lake Formation decides, and the roles carry no S3 data permissions at all
(Lake Formation hands Athena temporary credentials for what was granted). Account-level settings
(who administers Lake Formation) are in AccountStack, which CD does not deploy.

Nothing here holds data, so every resource is DESTROY (not RETAIN): a deploy that rolls back must
not leave orphan roles, grants or registrations behind (they block the next create: AlreadyExists).
"""

from __future__ import annotations

from aws_cdk import RemovalPolicy, Stack
from aws_cdk import aws_glue as glue
from aws_cdk import aws_iam as iam
from aws_cdk import aws_lakeformation as lf
from aws_cdk import custom_resources as cr

from stacks.common import tag_component
from stages import ACCOUNT, REGION, Stage

ADMIN_USER = f"arn:aws:iam::{ACCOUNT}:user/akshay-admin"
OPT_IN_ROLE = "edp-lf-optin"  # AccountStack; a data lake administrator, runs the opt-in calls
READERS = {  # role suffix -> layers it may read
    "engineer": ("bronze", "silver", "gold"),
    "analyst": ("silver", "gold"),
    "bi": ("gold",),
}
BUCKETS = {"bronze": "bronze_bucket", "silver": "silver_bucket", "gold": "gold_bucket"}


def _reader_policy(stage: Stage) -> iam.PolicyDocument:
    """Athena + Glue catalog read. No S3 here on purpose: Lake Formation vends the data access.
    Athena query results are managed by the primary workgroup, so there is no results bucket."""
    catalog = f"arn:aws:glue:{REGION}:{ACCOUNT}"
    return iam.PolicyDocument(
        statements=[
            iam.PolicyStatement(
                sid="RunAthenaQueries",
                actions=[
                    "athena:StartQueryExecution",
                    "athena:StopQueryExecution",
                    "athena:GetQueryExecution",
                    "athena:GetQueryResults",
                    "athena:GetWorkGroup",
                ],
                resources=[f"arn:aws:athena:{REGION}:{ACCOUNT}:workgroup/primary"],
            ),
            iam.PolicyStatement(
                sid="ReadGlueCatalog",
                actions=[
                    "glue:GetDatabase",
                    "glue:GetDatabases",
                    "glue:GetTable",
                    "glue:GetTables",
                    "glue:GetPartition",
                    "glue:GetPartitions",
                ],
                resources=[
                    f"{catalog}:catalog",
                    f"{catalog}:database/edp_{stage.name}_*",
                    f"{catalog}:table/edp_{stage.name}_*/*",
                ],
            ),
            iam.PolicyStatement(
                sid="LakeFormationDataAccess",
                actions=["lakeformation:GetDataAccess"],
                resources=["*"],  # this action has no resource-level permissions
            ),
        ]
    )


def add_access(stack: Stack, stage: Stage, databases: dict[str, glue.CfnDatabase]) -> None:
    # Register the three data locations in hybrid mode (the service-linked role is created by
    # Lake Formation on the first registration).
    locations = []
    for layer, attribute in BUCKETS.items():
        location = lf.CfnResource(
            stack,
            f"Register{layer.title()}",
            resource_arn=f"arn:aws:s3:::{getattr(stage, attribute)}",
            use_service_linked_role=True,
            hybrid_access_enabled=True,
        )
        locations.append(location)
    for location in locations:
        location.apply_removal_policy(RemovalPolicy.DESTROY)

    optin_role = iam.Role.from_role_arn(
        stack, "OptInRole", f"arn:aws:iam::{ACCOUNT}:role/{OPT_IN_ROLE}", mutable=False
    )
    for suffix, layers in READERS.items():
        role = iam.Role(
            stack,
            f"{suffix.title()}Role",
            role_name=stage.resource(suffix),
            description=f"edp {stage.name} reader ({', '.join(layers)}); Lake Formation decides",
            assumed_by=iam.ArnPrincipal(ADMIN_USER),
            inline_policies={stage.resource(f"{suffix}-read"): _reader_policy(stage)},
        )
        tag_component(role, suffix)
        role.apply_removal_policy(RemovalPolicy.DESTROY)
        principal = lf.CfnPrincipalPermissions.DataLakePrincipalProperty(
            data_lake_principal_identifier=role.role_arn
        )
        for layer in layers:
            database = databases[layer]
            name = getattr(stage, f"{layer}_database")  # edp_<stage>_<layer>
            grants = [
                (  # the database itself
                    lf.CfnPrincipalPermissions.ResourceProperty(
                        database=lf.CfnPrincipalPermissions.DatabaseResourceProperty(
                            catalog_id=ACCOUNT, name=name
                        )
                    ),
                    ["DESCRIBE"],
                ),
                (  # every table in it, including the ones dbt creates later
                    lf.CfnPrincipalPermissions.ResourceProperty(
                        table=lf.CfnPrincipalPermissions.TableResourceProperty(
                            catalog_id=ACCOUNT,
                            database_name=name,
                            table_wildcard={},
                        )
                    ),
                    ["SELECT", "DESCRIBE"],
                ),
            ]
            for kind, (resource, permissions) in zip(("Db", "Tables"), grants, strict=True):
                grant = lf.CfnPrincipalPermissions(
                    stack,
                    f"Grant{suffix.title()}{layer.title()}{kind}",
                    principal=principal,
                    resource=resource,
                    permissions=permissions,
                    permissions_with_grant_option=[],
                )
                grant.node.add_dependency(database)
                grant.node.add_dependency(role)
                grant.apply_removal_policy(RemovalPolicy.DESTROY)
                # Opt the role in for the same resource: only then does Lake Formation (and not
                # IAM) decide what it can read. CloudFormation has no resource for this.
                optin = cr.AwsCustomResource(
                    stack,
                    f"OptIn{suffix.title()}{layer.title()}{kind}",
                    role=optin_role,
                    install_latest_aws_sdk=False,
                    removal_policy=RemovalPolicy.DESTROY,
                    on_create=_opt_in_call("createLakeFormationOptIn", role, name, kind),
                    on_delete=_opt_in_call("deleteLakeFormationOptIn", role, name, kind),
                )
                optin.node.add_dependency(database)
                optin.node.add_dependency(role)
                optin.node.add_dependency(*locations)


def _opt_in_call(action: str, role: iam.Role, database: str, kind: str) -> cr.AwsSdkCall:
    """kind is Db (the database) or Tables (all tables in it)."""
    if kind == "Db":
        resource = {"Database": {"Name": database}}
    else:
        resource = {"Table": {"DatabaseName": database, "TableWildcard": {}}}
    return cr.AwsSdkCall(
        service="LakeFormation",
        action=action,
        parameters={
            "Principal": {"DataLakePrincipalIdentifier": role.role_arn},
            "Resource": resource,
        },
        physical_resource_id=cr.PhysicalResourceId.of(f"optin-{role.role_name}-{database}-{kind}"),
        region=REGION,
    )
