"""LakehouseStack: Bronze bucket, Glue database, the Bronze load job and its role."""

from __future__ import annotations

from aws_cdk import Stack
from aws_cdk import aws_glue as glue
from aws_cdk import aws_iam as iam
from aws_cdk import aws_s3_deployment as s3deploy
from constructs import Construct

from stacks.common import aws_managed, plain_bucket, retain, tag_component
from stages import REPO_ROOT, Stage

SCRIPT_PREFIX = "_jobs/glue/"
CONFIG_PREFIX = "_jobs/config/sources/"


class LakehouseStack(Stack):
    def __init__(self, scope: Construct, id: str, *, stage: Stage, **kwargs) -> None:
        super().__init__(scope, id, **kwargs)
        tag_component(self, "lakehouse")

        bronze = plain_bucket(self, "Bronze", name=stage.bronze_bucket, component="bronze")

        database = glue.CfnDatabase(
            self,
            "BronzeDatabase",
            catalog_id=self.account,
            database_input=glue.CfnDatabase.DatabaseInputProperty(
                name=stage.bronze_database,
                description="Bronze layer: raw changes from the 8 sources",
                create_table_default_permissions=[
                    glue.CfnDatabase.PrincipalPrivilegesProperty(
                        principal=glue.CfnDatabase.DataLakePrincipalProperty(
                            data_lake_principal_identifier="IAM_ALLOWED_PRINCIPALS"
                        ),
                        permissions=["ALL"],
                    )
                ],
            ),
        )
        # AWS::Glue::Database has no Tags property in CloudFormation, so it cannot be tagged here.
        # The beta database keeps the tags it already has; gamma and prod get none.

        # Inline permissions inside the Role (importable); never call grant_* on this role.
        role = iam.Role(
            self,
            "GlueRole",
            role_name=stage.resource("glue-role"),
            assumed_by=iam.ServicePrincipal("glue.amazonaws.com"),
            managed_policies=[aws_managed("service-role/AWSGlueServiceRole")],
            inline_policies={
                stage.resource("glue-s3"): iam.PolicyDocument(
                    statements=[
                        iam.PolicyStatement(
                            actions=["s3:GetObject", "s3:ListBucket"],
                            resources=[
                                f"arn:aws:s3:::{stage.landing_bucket}",
                                f"arn:aws:s3:::{stage.landing_bucket}/*",
                            ],
                        ),
                        iam.PolicyStatement(
                            actions=[
                                "s3:GetObject",
                                "s3:PutObject",
                                "s3:DeleteObject",
                                "s3:ListBucket",
                            ],
                            resources=[
                                f"arn:aws:s3:::{stage.bronze_bucket}",
                                f"arn:aws:s3:::{stage.bronze_bucket}/*",
                            ],
                        ),
                    ]
                )
            },
        )
        tag_component(role, "bronze")

        job = glue.CfnJob(
            self,
            "BronzeLoad",
            name=stage.glue_job,
            role=role.role_arn,
            glue_version="5.0",
            command=glue.CfnJob.JobCommandProperty(
                name="glueetl",
                python_version="3",
                script_location=f"s3://{stage.bronze_bucket}/{SCRIPT_PREFIX}bronze_load.py",
            ),
            worker_type="G.1X",
            number_of_workers=2,
            timeout=30,
            max_retries=0,
            execution_property=glue.CfnJob.ExecutionPropertyProperty(max_concurrent_runs=1),
            default_arguments={
                "--datalake-formats": "iceberg",
                "--landing_bucket": stage.landing_bucket,
                "--bronze_bucket": stage.bronze_bucket,
                "--source": "orders",
                "--stage": stage.name,
                "--enable-continuous-cloudwatch-log": "true",
            },
        )
        tag_component(job, "bronze")

        retain(database, role, job)

        # Source configs and the job script, uploaded next to the data so every stage has what
        # its job points to. prune=False: never delete anything else under these prefixes.
        s3deploy.BucketDeployment(
            self,
            "SourceConfigs",
            sources=[s3deploy.Source.asset(str(REPO_ROOT / "config" / "sources"))],
            destination_bucket=bronze,
            destination_key_prefix=CONFIG_PREFIX,
            prune=False,
            retain_on_delete=True,  # uploaded files stay if the stack is deleted
        )
        s3deploy.BucketDeployment(
            self,
            "GlueScript",
            sources=[
                s3deploy.Source.asset(str(REPO_ROOT / "glue"), exclude=["*", "!bronze_load.py"])
            ],
            destination_bucket=bronze,
            destination_key_prefix=SCRIPT_PREFIX,
            prune=False,
            retain_on_delete=True,  # uploaded files stay if the stack is deleted
        )
