"""AccountStack (edp-account): deployed once for the whole account, not per stage.

- GitHub OIDC: the identity provider, and the role the pipeline assumes (edp-github-deploy).
- The deny policy as code, attached to the admins group and to the deploy role.
- Lake Formation settings: who the data lake administrators are (the stage stacks grant and opt in
  roles, so CloudFormation and the opt-in role must be administrators), and the opt-in role.

Everything here is RETAIN: deleting this stack must never remove a guardrail.
"""

from __future__ import annotations

from aws_cdk import Duration, Stack
from aws_cdk import aws_iam as iam
from aws_cdk import aws_lakeformation as lf
from constructs import Construct

from stacks.common import retain, tag_component
from stages import ACCOUNT, GITHUB_SUBJECT_PREFIX, REGION, STAGES

OIDC_HOST = "token.actions.githubusercontent.com"
BOOTSTRAP_QUALIFIER = "hnb659fds"  # the default CDK bootstrap qualifier
ECR_REPOSITORY = "edp-spark"
DENY_POLICY_NAME = "deny-third-party-models-and-marketplace"
ADMIN_USER = f"arn:aws:iam::{ACCOUNT}:user/akshay-admin"
CFN_EXECUTION_ROLE = (
    f"arn:aws:iam::{ACCOUNT}:role/cdk-{BOOTSTRAP_QUALIFIER}-cfn-exec-role-{ACCOUNT}-{REGION}"
)
OPT_IN_ROLE = "edp-lf-optin"  # used by the stage stacks' opt-in custom resources
ADMINS_GROUP = "admins"  # exists already, outside CDK; we only attach the policy to it


def github_subjects() -> list[str]:
    """The only workflow identities that may assume the role: main, and the 3 environments.
    Pull-request runs are not in this list, so they can never assume it."""
    prefix = GITHUB_SUBJECT_PREFIX
    return [f"{prefix}:ref:refs/heads/main"] + [
        f"{prefix}:environment:{stage.name}" for stage in STAGES
    ]


class AccountStack(Stack):
    def __init__(self, scope: Construct, id: str, **kwargs) -> None:
        super().__init__(scope, id, **kwargs)
        tag_component(self, "account")

        # L1, so no helper Lambda: IAM checks GitHub's certificate itself (no thumbprint).
        provider = iam.CfnOIDCProvider(
            self,
            "GitHubOidc",
            url=f"https://{OIDC_HOST}",
            client_id_list=["sts.amazonaws.com"],
        )

        bootstrap_roles = (
            f"arn:aws:iam::{ACCOUNT}:role/cdk-{BOOTSTRAP_QUALIFIER}-*-role-{ACCOUNT}-{REGION}"
        )
        repository = f"arn:aws:ecr:{REGION}:{ACCOUNT}:repository/{ECR_REPOSITORY}"
        role = iam.Role(
            self,
            "GitHubDeployRole",
            role_name="edp-github-deploy",
            max_session_duration=Duration.hours(1),
            assumed_by=iam.FederatedPrincipal(
                provider.attr_arn,
                {
                    "StringEquals": {
                        f"{OIDC_HOST}:aud": "sts.amazonaws.com",
                        f"{OIDC_HOST}:sub": github_subjects(),
                    }
                },
                "sts:AssumeRoleWithWebIdentity",
            ),
            # Inside the Role (no separate policy resource). Nothing else is attached.
            inline_policies={
                "edp-github-deploy-permissions": iam.PolicyDocument(
                    statements=[
                        iam.PolicyStatement(
                            sid="AssumeCdkBootstrapRoles",
                            actions=["sts:AssumeRole"],
                            resources=[bootstrap_roles],
                        ),
                        iam.PolicyStatement(
                            sid="PushPullEdpSparkImages",
                            actions=[
                                "ecr:BatchCheckLayerAvailability",
                                "ecr:CompleteLayerUpload",
                                "ecr:InitiateLayerUpload",
                                "ecr:PutImage",
                                "ecr:UploadLayerPart",
                                "ecr:BatchGetImage",
                                "ecr:GetDownloadUrlForLayer",
                            ],
                            resources=[repository],
                        ),
                        # --- stage_check.py (scripts/stage_check.py) and the gamma landing copy ---
                        iam.PolicyStatement(
                            sid="RunBronzeLoadJobs",
                            actions=["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns"],
                            resources=[f"arn:aws:glue:{REGION}:{ACCOUNT}:job/edp-*-bronze-load"],
                        ),
                        iam.PolicyStatement(
                            sid="AthenaPrimaryWorkgroup",
                            actions=[
                                "athena:StartQueryExecution",
                                "athena:GetQueryExecution",
                                "athena:GetQueryResults",
                            ],
                            resources=[f"arn:aws:athena:{REGION}:{ACCOUNT}:workgroup/primary"],
                        ),
                        iam.PolicyStatement(
                            sid="ReadBronzeCatalog",
                            actions=["glue:GetDatabase", "glue:GetTable", "glue:GetPartitions"],
                            resources=[
                                f"arn:aws:glue:{REGION}:{ACCOUNT}:catalog",
                                f"arn:aws:glue:{REGION}:{ACCOUNT}:database/edp_*_bronze",
                                f"arn:aws:glue:{REGION}:{ACCOUNT}:table/edp_*_bronze/*",
                            ],
                        ),
                        iam.PolicyStatement(
                            sid="ReadBronzeAndBetaLanding",
                            actions=["s3:GetObject", "s3:ListBucket", "s3:GetBucketLocation"],
                            resources=[
                                "arn:aws:s3:::edp-*-bronze-*",
                                "arn:aws:s3:::edp-*-bronze-*/*",
                                "arn:aws:s3:::edp-beta-landing-*",
                                "arn:aws:s3:::edp-beta-landing-*/*",
                            ],
                        ),
                        iam.PolicyStatement(
                            # ListBucket: `aws s3 sync` lists the destination before copying.
                            sid="WriteGammaLanding",
                            actions=["s3:PutObject", "s3:ListBucket"],
                            resources=[
                                "arn:aws:s3:::edp-gamma-landing-*",
                                "arn:aws:s3:::edp-gamma-landing-*/*",
                            ],
                        ),
                        # --- the gamma Silver stage check (Bronze is covered above) ---
                        iam.PolicyStatement(
                            sid="RunGammaSilverJob",
                            actions=["glue:StartJobRun", "glue:GetJobRun"],
                            resources=[
                                f"arn:aws:glue:{REGION}:{ACCOUNT}:job/edp-gamma-silver-load"
                            ],
                        ),
                        iam.PolicyStatement(
                            sid="ReadGammaSilverCatalog",
                            actions=["glue:GetDatabase", "glue:GetTable", "glue:GetPartitions"],
                            resources=[
                                f"arn:aws:glue:{REGION}:{ACCOUNT}:catalog",
                                f"arn:aws:glue:{REGION}:{ACCOUNT}:database/edp_gamma_silver",
                                f"arn:aws:glue:{REGION}:{ACCOUNT}:table/edp_gamma_silver/*",
                            ],
                        ),
                        iam.PolicyStatement(
                            # Athena reads the tables as this role. Query results are managed by
                            # the primary workgroup, so no results bucket is needed.
                            sid="ReadGammaSilver",
                            actions=["s3:GetObject", "s3:ListBucket", "s3:GetBucketLocation"],
                            resources=[
                                f"arn:aws:s3:::edp-gamma-silver-{ACCOUNT}",
                                f"arn:aws:s3:::edp-gamma-silver-{ACCOUNT}/*",
                            ],
                        ),
                        iam.PolicyStatement(
                            # ecr:GetAuthorizationToken cannot be limited to a repository.
                            sid="EcrLogin",
                            actions=["ecr:GetAuthorizationToken"],
                            resources=["*"],
                        ),
                    ]
                )
            },
        )
        tag_component(role, "github-oidc")

        # Same two rules as the inline policy already on the admins group (which stays as it is),
        # but as a customer-managed policy in code, also attached to the pipeline role.
        deny = iam.ManagedPolicy(
            self,
            "DenyThirdPartyModelsAndMarketplace",
            managed_policy_name=DENY_POLICY_NAME,
            description="Amazon Bedrock models only; no AWS Marketplace subscriptions",
            statements=[
                iam.PolicyStatement(
                    sid="DenyNewMarketplaceSubscriptions",
                    effect=iam.Effect.DENY,
                    actions=["aws-marketplace:Subscribe"],
                    resources=["*"],  # Marketplace actions have no resource-level permissions
                ),
                iam.PolicyStatement(
                    sid="DenyNonAmazonBedrockModels",
                    effect=iam.Effect.DENY,
                    actions=["bedrock:InvokeModel*", "bedrock:Converse*"],
                    not_resources=[
                        "arn:aws:bedrock:*::foundation-model/amazon.*",
                        "arn:aws:bedrock:*:*:inference-profile/*amazon.*",
                    ],
                ),
            ],
            groups=[iam.Group.from_group_name(self, "Admins", ADMINS_GROUP)],
            roles=[role],
        )

        # --- Lake Formation: administrators (never remove one; add here) and the opt-in role ---
        optin_role = iam.Role(
            self,
            "LakeFormationOptInRole",
            role_name=OPT_IN_ROLE,
            description="Runs the Lake Formation opt-in calls of the stage stacks",
            assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
            inline_policies={
                "edp-lf-optin": iam.PolicyDocument(
                    statements=[
                        iam.PolicyStatement(
                            sid="OptInReaderRoles",
                            actions=[
                                "lakeformation:CreateLakeFormationOptIn",
                                "lakeformation:DeleteLakeFormationOptIn",
                                "lakeformation:ListLakeFormationOptIns",
                            ],
                            resources=["*"],  # no resource-level permissions for these actions
                        ),
                        iam.PolicyStatement(
                            # The opt-in call reads the database and its tables first.
                            sid="ReadGlueCatalog",
                            actions=["glue:GetDatabase", "glue:GetTable", "glue:GetTables"],
                            resources=[
                                f"arn:aws:glue:{REGION}:{ACCOUNT}:catalog",
                                f"arn:aws:glue:{REGION}:{ACCOUNT}:database/edp_*",
                                f"arn:aws:glue:{REGION}:{ACCOUNT}:table/edp_*/*",
                            ],
                        ),
                        iam.PolicyStatement(
                            sid="Logs",
                            actions=[
                                "logs:CreateLogGroup",
                                "logs:CreateLogStream",
                                "logs:PutLogEvents",
                            ],
                            resources=[f"arn:aws:logs:{REGION}:{ACCOUNT}:*"],
                        ),
                    ]
                )
            },
        )
        tag_component(optin_role, "access")
        settings = lf.CfnDataLakeSettings(
            self,
            "LakeFormationSettings",
            admins=[
                lf.CfnDataLakeSettings.DataLakePrincipalProperty(data_lake_principal_identifier=arn)
                for arn in (ADMIN_USER, CFN_EXECUTION_ROLE, optin_role.role_arn)
            ],
            # Unchanged from today: new databases and tables stay open to IAM (hybrid mode relies
            # on it, so Glue jobs, dbt and CD behave exactly as before).
            create_database_default_permissions=[
                lf.CfnDataLakeSettings.PrincipalPermissionsProperty(
                    principal=lf.CfnDataLakeSettings.DataLakePrincipalProperty(
                        data_lake_principal_identifier="IAM_ALLOWED_PRINCIPALS"
                    ),
                    permissions=["ALL"],
                )
            ],
            create_table_default_permissions=[
                lf.CfnDataLakeSettings.PrincipalPermissionsProperty(
                    principal=lf.CfnDataLakeSettings.DataLakePrincipalProperty(
                        data_lake_principal_identifier="IAM_ALLOWED_PRINCIPALS"
                    ),
                    permissions=["ALL"],
                )
            ],
            parameters={"CROSS_ACCOUNT_VERSION": 4, "SET_CONTEXT": "TRUE"},
        )

        retain(provider, role, deny, optin_role, settings)
