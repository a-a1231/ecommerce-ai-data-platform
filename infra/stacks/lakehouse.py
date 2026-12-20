"""LakehouseStack: the Bronze, Silver and Gold buckets and databases, plus the two load jobs."""

from __future__ import annotations

import gzip
import io
import json
import shutil
import tarfile
import tempfile
from pathlib import Path

from aws_cdk import Duration, Stack
from aws_cdk import aws_athena as athena
from aws_cdk import aws_glue as glue
from aws_cdk import aws_iam as iam
from aws_cdk import aws_s3 as s3
from aws_cdk import aws_s3_deployment as s3deploy
from aws_cdk import aws_sagemaker as sagemaker
from constructs import Construct

from stacks.common import (
    EXEC_FLEX,
    EXEC_STANDARD,
    SILVER_CONCURRENT_RUNS,
    WORKER_COUNT,
    WORKER_TYPE,
    aws_managed,
    keep_logs_14_days,
    plain_bucket,
    put_dq_metric_statement,
    retain,
    tag_component,
    tag_workload,
)
from stages import GITHUB_SUBJECT_PREFIX, REPO_ROOT, Stage

SCRIPT_PREFIX = "_jobs/glue/"
SPARK_LOGS_PREFIX = "_spark-logs/"  # Spark UI event logs, one folder per job
CONFIG_PREFIX = "_jobs/config/sources/"
SILVER_CONFIG_PREFIX = "_jobs/config/silver/"
MAINTENANCE_CONFIG_PREFIX = "_jobs/config/maintenance/"
BRONZE_FUNNEL_TABLE = "funnel_events"  # written by Flink (sql/flink/funnel.sql), compacted here
DQ_CONFIG_PREFIX = "_jobs/config/dq/"
# Deequ for the Silver job: vendored files with their sha256 in vendor/SHA256SUMS.
JAR_PREFIX = "_jobs/jars/"
PYTHON_PREFIX = "_jobs/python/"
DEEQU_JARS = ("deequ-2.0.21-spark-3.5.jar", "dqdl-1.0.0.jar")
PYDEEQU_WHEEL = "pydeequ-1.7.0-py3-none-any.whl"
FEATURES_PREFIX = "features/"  # in the Gold bucket: the Iceberg files of the feature tables
FEATURESTORE_PREFIX = "featurestore/"  # Gold bucket: the offline store (NOT features/)
FEATURE_DOCS_KEY = "_jobs/config/features/features.json"  # in Silver: the text (--extra-files)
INGEST_STATE_KEY = f"{FEATURESTORE_PREFIX}_state/ingest.json"  # the ingest watermark
# (entity, record identifier, its type, the feature columns) of the two feature groups. The types
# follow docs/features.md; every group also has event_time (ISO-8601 String) and feature_date.
FEATURE_GROUPS = {
    "customer": ("customer_id", "String", (
        ("order_count_30d", "Integral"), ("avg_order_value_90d", "Fractional"),
        ("return_rate_90d", "Fractional"), ("days_since_last_order", "Integral"))),
    "product": ("product_id", "Integral", (("product_return_rate_90d", "Fractional"),)),
}
ML_PREFIX = "ml/reorder/"  # in the Gold bucket: data/<training set run id>/, code/, models/
# AWS's prebuilt scikit-learn training image (script mode), us-east-1 (AWS's own account).
SKLEARN_IMAGE_ACCOUNT = "683313688378"
SKLEARN_IMAGE_REPO = "sagemaker-scikit-learn"
SKLEARN_IMAGE_TAG = "1.2-1-cpu-py3"
TRAIN_MAX_SECONDS = 900
TRAIN_GLUE_MODULES = "scikit-learn==1.6.1,pandas,pyarrow"  # Python shell: Python 3.9 on Glue 3.0
METADATA_PREFIX = "_metadata/"  # context JSON per table, and the published dbt manifest
ENRICH_CODE_PREFIX = f"{METADATA_PREFIX}code/"  # the enrich script, inside its role's one prefix
PUBLISH_CODE_PREFIX = ENRICH_CODE_PREFIX  # the publish script lives next to it
REVIEW_PREFIX = f"{METADATA_PREFIX}review/"  # the merged review sheet (review/metadata_review.csv)
REVIEW_TABLES_PREFIX = f"{METADATA_PREFIX}review_tables/"  # the Iceberg review table's files
ATHENA_RESULTS_PREFIX = f"{METADATA_PREFIX}athena/"  # query results of the metadata workgroup
AGENT_VIEWS_PREFIX = "agent_views/"  # in the Gold bucket: the Iceberg files of the agent tables
AGENT_RESULTS_PREFIX = "agent_results/"  # in the Gold bucket: the agent workgroup's query results
AGENT_CUTOFF_BYTES = 100 * 1024**2  # 100 MB scanned per query (Athena has no per-query timeout)
AGENT_LOGS_PREFIX = "agent_logs/"  # in the Gold bucket: one JSON line per question (agent/log.py)
AGENT_LOG_DAYS = 30  # S3 lifecycle: the log lines expire after this many days
AGENT_LOG_TABLE = "text2sql_log"
AGENT_LOG_START = "2026-12-01"  # first day of the table's date partition projection
AGENT_ADMIN_USER = "akshay-admin"  # assumes the agent role; so does the CI eval role (below)
GITHUB_OIDC_HOST = "token.actions.githubusercontent.com"  # the provider is in stacks/account.py
CI_EVAL_PREFIX = "eval_runs/"  # in the Gold bucket: one folder per scoring run (eval/score.py)
AGENT_SESSION_HOURS = 2
NOVA_LITE_FILE = REPO_ROOT / "config" / "metadata" / "nova_lite_price.json"
NOVA_PRICE_FILE = REPO_ROOT / "config" / "metadata" / "nova_pro_price.json"  # the model id, once
EMBED_PREFIX = f"{METADATA_PREFIX}embeddings/"  # profiles.jsonl: the embed role's only write
EMBED_CODE_PREFIX = ENRICH_CODE_PREFIX  # the embed script lives next to the others
EMBEDDING_FILE = REPO_ROOT / "config" / "metadata" / "embedding.json"  # the Titan model id, once
DBT_MANIFEST_KEY = f"{METADATA_PREFIX}dbt/manifest.json"  # scripts/publish_dbt_manifest.sh


def ml_code_dir() -> str:
    """A folder with the training code for the deployment: train_reorder.py (the Glue Python shell
    job runs it as is) and sourcedir.tar.gz (what a SageMaker training job downloads: the script and
    its requirements.txt). The archive is built the same every time (no dates, no owner), so an
    unchanged script is not redeployed."""
    out = Path(tempfile.mkdtemp(prefix="edp-ml-code-"))
    shutil.copy(REPO_ROOT / "ml" / "train_reorder.py", out / "train_reorder.py")
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w") as tar:
        for name in ("train_reorder.py", "requirements.txt"):
            data = (REPO_ROOT / "ml" / name).read_bytes()
            info = tarfile.TarInfo(name)
            info.size, info.mtime, info.mode = len(data), 0, 0o644
            info.uid = info.gid = 0
            info.uname = info.gname = ""
            tar.addfile(info, io.BytesIO(data))
    with open(out / "sourcedir.tar.gz", "wb") as handle:
        handle.write(gzip.compress(raw.getvalue(), mtime=0))
    return str(out)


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
                        iam.PolicyStatement(  # copies of files that failed a critical check
                            actions=["s3:PutObject"],
                            resources=[f"arn:aws:s3:::{stage.landing_bucket}/_quarantine/*"],
                        ),
                        put_dq_metric_statement(),
                    ]
                )
            },
        )
        tag_component(role, "bronze")
        # Glue Data Quality needs no statement here: AWSGlueServiceRole above already allows
        # glue:* on "*". If that managed policy is ever replaced, add the DQ actions then.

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
            worker_type=WORKER_TYPE,
            number_of_workers=WORKER_COUNT,
            execution_class=EXEC_FLEX,
            timeout=30,
            max_retries=0,
            execution_property=glue.CfnJob.ExecutionPropertyProperty(max_concurrent_runs=1),
            default_arguments={
                "--datalake-formats": "iceberg",
                "--landing_bucket": stage.landing_bucket,
                "--bronze_bucket": stage.bronze_bucket,
                "--source": "orders",
                "--stage": stage.name,
                "--dq_metrics": stage.dq_metrics,
                "--enable-continuous-cloudwatch-log": "true",
                "--enable-spark-ui": "true",
                "--spark-event-logs-path": (
                    f"s3://{stage.bronze_bucket}/{SPARK_LOGS_PREFIX}{stage.glue_job}/"
                ),
                "--extra-py-files": ",".join(
                    f"s3://{stage.bronze_bucket}/{SCRIPT_PREFIX}{module}"
                    for module in ("bronze_dq.py", "dq_alerts.py", "iceberg_maintenance.py")
                ),
            },
        )
        tag_component(job, "bronze")
        tag_workload(job, "bronze")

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
            "DqConfig",
            sources=[s3deploy.Source.asset(str(REPO_ROOT / "config" / "dq"))],
            destination_bucket=bronze,
            destination_key_prefix=DQ_CONFIG_PREFIX,
            prune=False,
            retain_on_delete=True,
        )
        # The Bronze job checks its columns against the Silver configs, and its role cannot
        # read the Silver bucket, so it gets its own copy.
        s3deploy.BucketDeployment(
            self,
            "SilverConfigsForBronze",
            sources=[s3deploy.Source.asset(str(REPO_ROOT / "config" / "silver"))],
            destination_bucket=bronze,
            destination_key_prefix=SILVER_CONFIG_PREFIX,
            prune=False,
            retain_on_delete=True,
        )
        s3deploy.BucketDeployment(
            self,
            "GlueScript",
            sources=[
                s3deploy.Source.asset(
                    str(REPO_ROOT / "glue"),
                    exclude=[
                        "*",
                        "!bronze_load.py",
                        "!bronze_dq.py",
                        "!dq_alerts.py",
                        "!iceberg_maintenance.py",
                    ],
                )
            ],
            destination_bucket=bronze,
            destination_key_prefix=SCRIPT_PREFIX,
            prune=False,
            retain_on_delete=True,  # uploaded files stay if the stack is deleted
        )

        self._silver(stage)
        self._gold(stage)

        self._upload_logs()

    def _upload_logs(self) -> None:
        """The file uploads (BucketDeployment) share one Lambda, with a generated name."""
        for child in self.node.children:
            if child.node.id.startswith("Custom::CDKBucketDeployment"):
                function = child.node.default_child
                keep_logs_14_days(self, "UploadLogs", f"/aws/lambda/{function.ref}")

    def _gold(self, stage: Stage) -> None:
        """Gold: bucket, database and the Athena workgroup dbt uses. dbt runs from the laptop with
        the user's own login for now, so there is no job and no role here."""
        plain_bucket(
            self, "Gold", name=stage.gold_bucket, component="gold", enforce_ssl=True,
            lifecycle_rules=[s3.LifecycleRule(  # the agent's log lines (agent/log.py) expire
                id="expire-agent-logs", prefix=AGENT_LOGS_PREFIX,
                expiration=Duration.days(AGENT_LOG_DAYS))] if stage.agent else None,
        )
        database = glue.CfnDatabase(
            self,
            "GoldDatabase",
            catalog_id=self.account,
            database_input=glue.CfnDatabase.DatabaseInputProperty(
                name=stage.gold_database,
                description="Gold layer: business facts, dimensions and aggregates (dbt)",
            ),
        )
        retain(database)

        # Blue-green: dbt builds every Gold model into the colour that is not live and repoints
        # the views in the database above only when all its tests pass (docs/standards.md).
        for colour in ("blue", "green"):
            coloured = glue.CfnDatabase(
                self,
                f"Gold{colour.capitalize()}Database",
                catalog_id=self.account,
                database_input=glue.CfnDatabase.DatabaseInputProperty(
                    name=stage.gold_colour_database(colour),
                    description=f"Gold layer, {colour} copy: the real tables behind the views",
                ),
            )
            retain(coloured)

        # The primary workgroup uses managed query results, which cannot be combined with the
        # result location dbt-athena sends. This workgroup owns its result location instead.
        workgroup = athena.CfnWorkGroup(
            self,
            "DbtWorkGroup",
            name=stage.dbt_workgroup,
            description="dbt builds of the Gold layer; results in the Gold bucket",
            work_group_configuration=athena.CfnWorkGroup.WorkGroupConfigurationProperty(
                result_configuration=athena.CfnWorkGroup.ResultConfigurationProperty(
                    output_location=f"s3://{stage.gold_bucket}/_athena/"
                ),
                enforce_work_group_configuration=True,
                bytes_scanned_cutoff_per_query=1024**3,  # 1 GB
                managed_query_results_configuration=(
                    athena.CfnWorkGroup.ManagedQueryResultsConfigurationProperty(enabled=False)
                ),
            ),
        )
        tag_component(workgroup, "gold")
        retain(workgroup)

    def _silver(self, stage: Stage) -> None:
        """Silver: bucket, database, a role that can do only what the job does, the job, uploads."""
        silver = plain_bucket(
            self, "Silver", name=stage.silver_bucket, component="silver", enforce_ssl=True
        )
        database = glue.CfnDatabase(
            self,
            "SilverDatabase",
            catalog_id=self.account,
            database_input=glue.CfnDatabase.DatabaseInputProperty(
                name=stage.silver_database,
                description="Silver layer: current, cleaned rows per key",
            ),
        )

        glue_arn = f"arn:aws:glue:{stage.region}:{stage.account}"
        bronze_db, silver_db = stage.bronze_database, stage.silver_database
        role = iam.Role(
            self,
            "SilverRole",
            role_name=stage.resource("silver-role"),
            assumed_by=iam.ServicePrincipal("glue.amazonaws.com"),
            inline_policies={
                stage.resource("silver-glue"): iam.PolicyDocument(
                    statements=[
                        iam.PolicyStatement(  # read Bronze files
                            actions=["s3:GetObject", "s3:ListBucket"],
                            resources=[
                                f"arn:aws:s3:::{stage.bronze_bucket}",
                                f"arn:aws:s3:::{stage.bronze_bucket}/*",
                            ],
                        ),
                        iam.PolicyStatement(  # Silver files, the job script and its configs
                            actions=[
                                "s3:GetObject",
                                "s3:PutObject",
                                "s3:DeleteObject",
                                "s3:ListBucket",
                            ],
                            resources=[
                                f"arn:aws:s3:::{stage.silver_bucket}",
                                f"arn:aws:s3:::{stage.silver_bucket}/*",
                            ],
                        ),
                        iam.PolicyStatement(  # read Bronze tables
                            actions=[
                                "glue:GetDatabase",
                                "glue:GetTable",
                                "glue:GetTables",
                                "glue:GetPartitions",
                            ],
                            resources=[
                                f"{glue_arn}:catalog",
                                f"{glue_arn}:database/{bronze_db}",
                                f"{glue_arn}:table/{bronze_db}/*",
                            ],
                        ),
                        iam.PolicyStatement(  # create, update and read Silver tables
                            actions=[
                                "glue:GetDatabase",
                                "glue:GetTable",
                                "glue:GetTables",
                                "glue:GetPartitions",
                                "glue:CreateTable",
                                "glue:UpdateTable",
                            ],
                            resources=[
                                f"{glue_arn}:catalog",
                                f"{glue_arn}:database/{silver_db}",
                                f"{glue_arn}:table/{silver_db}/*",
                            ],
                        ),
                        iam.PolicyStatement(  # Glue job logs
                            actions=[
                                "logs:CreateLogGroup",
                                "logs:CreateLogStream",
                                "logs:PutLogEvents",
                            ],
                            resources=[
                                f"arn:aws:logs:{stage.region}:{stage.account}"
                                ":log-group:/aws-glue/jobs/*"
                            ],
                        ),
                        put_dq_metric_statement(),
                    ]
                )
            },
        )
        tag_component(role, "silver")

        job = glue.CfnJob(
            self,
            "SilverLoad",
            name=stage.silver_job,
            role=role.role_arn,
            glue_version="5.0",
            command=glue.CfnJob.JobCommandProperty(
                name="glueetl",
                python_version="3",
                script_location=f"s3://{stage.silver_bucket}/{SCRIPT_PREFIX}silver_load.py",
            ),
            worker_type=WORKER_TYPE,
            number_of_workers=WORKER_COUNT,
            execution_class=EXEC_FLEX,
            timeout=30,
            max_retries=0,
            execution_property=glue.CfnJob.ExecutionPropertyProperty(
                max_concurrent_runs=SILVER_CONCURRENT_RUNS
            ),
            default_arguments={
                "--datalake-formats": "iceberg",
                "--silver_bucket": stage.silver_bucket,
                "--stage": stage.name,
                "--dq_metrics": stage.dq_metrics,
                "--enable-continuous-cloudwatch-log": "true",
                "--enable-spark-ui": "true",
                "--spark-event-logs-path": (
                    f"s3://{stage.silver_bucket}/{SPARK_LOGS_PREFIX}{stage.silver_job}/"
                ),
                "--extra-py-files": ",".join(
                    f"s3://{stage.silver_bucket}/{SCRIPT_PREFIX}{module}"
                    for module in ("silver_dq.py", "dq_alerts.py", "iceberg_maintenance.py")
                ),
                "--extra-jars": ",".join(
                    f"s3://{stage.silver_bucket}/{JAR_PREFIX}{jar}" for jar in DEEQU_JARS
                ),
                # From our bucket, not PyPI, so a job start depends on no outside service.
                "--additional-python-modules": (
                    f"s3://{stage.silver_bucket}/{PYTHON_PREFIX}{PYDEEQU_WHEEL}"
                ),
            },
        )
        tag_component(job, "silver")
        tag_workload(job, "silver")

        retain(database, role, job)
        if stage.perf:
            self._perf(stage, silver)
        if stage.maintenance:
            self._maintenance(stage, silver)
        if stage.features:
            self._features(stage)
            self._feature_store(stage, silver)
            self._training_set(stage)
            self._train_reorder(stage)
        if stage.agent:
            self._agent(stage)
        if stage.metadata:
            self._metadata(stage, silver)
            self._enrich(stage, silver)
            self._publish(stage, silver)
            self._embed(stage, silver)

        s3deploy.BucketDeployment(
            self,
            "SilverConfigs",
            sources=[s3deploy.Source.asset(str(REPO_ROOT / "config" / "silver"))],
            destination_bucket=silver,
            destination_key_prefix=SILVER_CONFIG_PREFIX,
            prune=False,
            retain_on_delete=True,
        )
        s3deploy.BucketDeployment(
            self,
            "SilverGlueScript",
            sources=[
                s3deploy.Source.asset(
                    str(REPO_ROOT / "glue"),
                    exclude=[
                        "*",
                        "!silver_load.py",
                        "!silver_dq.py",
                        "!dq_alerts.py",
                        "!iceberg_maintenance.py",
                        "!metadata_context.py",
                        "!feature_build.py",
                        "!feature_ingest.py",
                        "!feature_docs.py",
                        "!training_set.py",
                    ],
                )
            ],
            destination_bucket=silver,
            destination_key_prefix=SCRIPT_PREFIX,
            prune=False,
            retain_on_delete=True,
        )
        if stage.features:  # the text of the feature tables and groups
            s3deploy.BucketDeployment(
                self,
                "FeatureDocs",
                sources=[s3deploy.Source.asset(
                    str(REPO_ROOT / "config" / "metadata"), exclude=["*", "!features.json"])],
                destination_bucket=silver,
                destination_key_prefix=FEATURE_DOCS_KEY.rsplit("/", 1)[0] + "/",
                prune=False,
                retain_on_delete=True,
            )
        for id_, folder, prefix in (
            ("SilverDeequJars", "jars", JAR_PREFIX),
            ("SilverPythonWheels", "python", PYTHON_PREFIX),
        ):
            s3deploy.BucketDeployment(
                self,
                id_,
                sources=[s3deploy.Source.asset(str(REPO_ROOT / "vendor" / folder))],
                destination_bucket=silver,
                destination_key_prefix=prefix,
                prune=False,
                retain_on_delete=True,
            )

    def _agent(self, stage: Stage) -> None:
        """The Text-to-SQL agent's safe area (beta only): the Glue database for the masked copies
        (scripts/build_agent_views.py fills it), an Athena workgroup with enforced settings, and
        the one role the agent assumes. The role sees the agent tables and nothing else: no Bronze,
        Silver or Gold (not even their Glue definitions), no other workgroup. Athena has no
        per-workgroup query timeout, so the agent itself stops slow queries (StopQueryExecution)."""
        glue_arn = f"arn:aws:glue:{stage.region}:{stage.account}"
        gold_arn = f"arn:aws:s3:::{stage.gold_bucket}"
        database = glue.CfnDatabase(
            self,
            "AgentViewsDatabase",
            catalog_id=self.account,
            database_input=glue.CfnDatabase.DatabaseInputProperty(
                name=stage.agent_database,
                description="Masked copies of 12 Gold tables for the Text-to-SQL agent (Iceberg)",
                location_uri=f"s3://{stage.gold_bucket}/{AGENT_VIEWS_PREFIX}",
            ),
        )
        tag_component(database, "agent")
        retain(database)

        workgroup = athena.CfnWorkGroup(
            self,
            "AgentWorkGroup",
            name=stage.agent_workgroup,
            description="The Text-to-SQL agent: 100 MB per query, results in its own prefix",
            work_group_configuration=athena.CfnWorkGroup.WorkGroupConfigurationProperty(
                result_configuration=athena.CfnWorkGroup.ResultConfigurationProperty(
                    output_location=f"s3://{stage.gold_bucket}/{AGENT_RESULTS_PREFIX}",
                    encryption_configuration=(
                        athena.CfnWorkGroup.EncryptionConfigurationProperty(
                            encryption_option="SSE_S3")
                    ),
                ),
                enforce_work_group_configuration=True,
                bytes_scanned_cutoff_per_query=AGENT_CUTOFF_BYTES,
                managed_query_results_configuration=(
                    athena.CfnWorkGroup.ManagedQueryResultsConfigurationProperty(enabled=False)
                ),
            ),
        )
        tag_component(workgroup, "agent")
        retain(workgroup)

        self._agent_log(stage)

        model_ids = [
            json.loads(f.read_text())["model_id"] for f in (NOVA_PRICE_FILE, NOVA_LITE_FILE)
        ]
        ci_role = self._ci_eval(stage)

        role = iam.Role(
            self,
            "Text2SqlAgentRole",
            role_name=stage.agent_role,
            assumed_by=iam.CompositePrincipal(
                iam.ArnPrincipal(f"arn:aws:iam::{stage.account}:user/{AGENT_ADMIN_USER}"),
                iam.ArnPrincipal(ci_role.role_arn),
            ),
            max_session_duration=Duration.hours(AGENT_SESSION_HOURS),
            inline_policies={
                stage.agent_role: iam.PolicyDocument(
                    statements=[
                        iam.PolicyStatement(  # Athena, in the agent workgroup only
                            actions=["athena:StartQueryExecution", "athena:GetQueryExecution",
                                     "athena:GetQueryResults", "athena:StopQueryExecution"],
                            resources=[
                                f"arn:aws:athena:{stage.region}:{stage.account}"
                                f":workgroup/{stage.agent_workgroup}"
                            ],
                        ),
                        iam.PolicyStatement(  # Glue read: catalog, agent database, tables
                            actions=["glue:GetDatabase", "glue:GetTable", "glue:GetTables",
                                     "glue:GetPartitions"],
                            resources=[
                                f"{glue_arn}:catalog",
                                f"{glue_arn}:database/{stage.agent_database}",
                                f"{glue_arn}:table/{stage.agent_database}/*",
                            ],
                        ),
                        iam.PolicyStatement(  # read the agent tables' files
                            actions=["s3:GetObject"],
                            resources=[f"{gold_arn}/{AGENT_VIEWS_PREFIX}*"],
                        ),
                        iam.PolicyStatement(  # read and write its own query results
                            actions=["s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload",
                                     "s3:ListMultipartUploadParts"],
                            resources=[f"{gold_arn}/{AGENT_RESULTS_PREFIX}*"],
                        ),
                        iam.PolicyStatement(  # write its log lines, never read them
                            actions=["s3:PutObject"],
                            resources=[f"{gold_arn}/{AGENT_LOGS_PREFIX}*"],
                        ),
                        iam.PolicyStatement(  # list only those two prefixes
                            actions=["s3:ListBucket"],
                            resources=[gold_arn],
                            conditions={"StringLike": {"s3:prefix": [
                                f"{AGENT_VIEWS_PREFIX}*", f"{AGENT_RESULTS_PREFIX}*"]}},
                        ),
                        iam.PolicyStatement(  # Athena asks for the bucket's region
                            actions=["s3:GetBucketLocation"],
                            resources=[gold_arn],
                        ),
                        iam.PolicyStatement(  # Nova Pro and Nova Lite only (as Day 10)
                            actions=["bedrock:InvokeModel"],
                            resources=[
                                f"arn:aws:bedrock:{stage.region}::foundation-model/{m}"
                                for m in model_ids
                            ],
                        ),
                    ]
                )
            },
        )
        tag_component(role, "agent")
        retain(role)

    def _ci_eval(self, stage: Stage) -> iam.Role:
        """The role a pull request's CI run assumes to score the agent (ci.yml, job eval-gate):
        GitHub OIDC, this repo's pull_request runs only (GitHub gives fork PRs no token). It may
        assume the agent role and keep the run's records under eval_runs/: nothing else."""
        gold_arn = f"arn:aws:s3:::{stage.gold_bucket}"
        role = iam.Role(
            self,
            "CiEvalRole",
            role_name=stage.resource("ci-eval"),
            max_session_duration=Duration.hours(1),
            assumed_by=iam.FederatedPrincipal(
                f"arn:aws:iam::{stage.account}:oidc-provider/{GITHUB_OIDC_HOST}",
                {"StringEquals": {
                    f"{GITHUB_OIDC_HOST}:aud": "sts.amazonaws.com",
                    f"{GITHUB_OIDC_HOST}:sub": f"{GITHUB_SUBJECT_PREFIX}:pull_request",
                }},
                "sts:AssumeRoleWithWebIdentity",
            ),
            inline_policies={
                stage.resource("ci-eval"): iam.PolicyDocument(
                    statements=[
                        iam.PolicyStatement(  # by name: the agent role is defined after this one
                            actions=["sts:AssumeRole"],
                            resources=[f"arn:aws:iam::{stage.account}:role/{stage.agent_role}"],
                        ),
                        iam.PolicyStatement(
                            actions=["s3:GetObject", "s3:PutObject"],
                            resources=[f"{gold_arn}/{CI_EVAL_PREFIX}*"],
                        ),
                        iam.PolicyStatement(
                            actions=["s3:ListBucket"],
                            resources=[gold_arn],
                            conditions={"StringLike": {"s3:prefix": [f"{CI_EVAL_PREFIX}*"]}},
                        ),
                    ]
                )
            },
        )
        tag_component(role, "ci-eval")
        retain(role)
        return role

    def _agent_log(self, stage: Stage) -> None:
        """The agent's audit log: JSON lines in s3://<gold>/agent_logs/date=YYYY-MM-DD/ (written by
        agent/log.py with the agent role's PutObject), read through a Glue table with partition
        projection on date, in a database of its own. The agent role has no Glue permission on
        this database and no S3 read on the prefix, so it cannot query or read its own log."""
        database = glue.CfnDatabase(
            self,
            "AgentLogsDatabase",
            catalog_id=self.account,
            database_input=glue.CfnDatabase.DatabaseInputProperty(
                name=stage.agent_logs_database,
                description="The Text-to-SQL agent's audit log: one JSON line per question",
                location_uri=f"s3://{stage.gold_bucket}/{AGENT_LOGS_PREFIX}",
            ),
        )
        tag_component(database, "agent")
        retain(database)

        def column(name, type_):
            return glue.CfnTable.ColumnProperty(name=name, type=type_)

        location = f"s3://{stage.gold_bucket}/{AGENT_LOGS_PREFIX}"
        table = glue.CfnTable(
            self,
            "AgentLogTable",
            catalog_id=self.account,
            database_name=stage.agent_logs_database,
            table_input=glue.CfnTable.TableInputProperty(
                name=AGENT_LOG_TABLE,
                description="One row per question asked of the Text-to-SQL agent (no results)",
                table_type="EXTERNAL_TABLE",
                parameters={
                    "classification": "json",
                    "EXTERNAL": "TRUE",
                    "projection.enabled": "true",
                    "projection.date.type": "date",
                    "projection.date.format": "yyyy-MM-dd",
                    "projection.date.range": f"{AGENT_LOG_START},NOW",
                    "projection.date.interval": "1",
                    "projection.date.interval.unit": "DAYS",
                    "storage.location.template": location + "date=${date}/",
                },
                partition_keys=[column("date", "string")],
                storage_descriptor=glue.CfnTable.StorageDescriptorProperty(
                    location=location,
                    input_format="org.apache.hadoop.mapred.TextInputFormat",
                    output_format="org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                    serde_info=glue.CfnTable.SerdeInfoProperty(
                        serialization_library="org.apache.hive.hcatalog.data.JsonSerDe"),
                    columns=[
                        column("ts", "string"), column("question", "string"),
                        column("retrieved_tables", "array<string>"),
                        column("sql_generated", "string"), column("sql_final", "string"),
                        column("guard_ok", "boolean"), column("guard_reason", "string"),
                        column("status", "string"), column("rows_returned", "bigint"),
                        column("truncated", "boolean"), column("bytes_scanned", "bigint"),
                        column("latency_llm_ms", "bigint"), column("latency_athena_ms", "bigint"),
                        column("model_id", "string"), column("prompt_version", "string"),
                        column("error", "string"), column("attempt", "bigint"),
                        column("answer_model_id", "string"), column("input_tokens", "bigint"),
                        column("output_tokens", "bigint"), column("out_of_scope", "boolean"),
                        column("source", "string"),
                    ],
                ),
            ),
        )
        table.add_dependency(database)
        retain(table)

    def _features(self, stage: Stage) -> None:
        """Daily features (beta only): the database edp_<stage>_features, the Glue job that fills
        it (glue/feature_build.py, run by Airflow after dbt_build) and its role. The role reads
        Silver and Gold (tables and data), and writes only the features prefix of the Gold bucket
        and the tables of the features database. It cannot delete a table or touch another
        database."""
        glue_arn = f"arn:aws:glue:{stage.region}:{stage.account}"
        silver_arn = f"arn:aws:s3:::{stage.silver_bucket}"
        gold_arn = f"arn:aws:s3:::{stage.gold_bucket}"
        feat_db, gold_db = stage.features_database, stage.gold_database
        database = glue.CfnDatabase(
            self,
            "FeaturesDatabase",
            catalog_id=self.account,
            database_input=glue.CfnDatabase.DatabaseInputProperty(
                name=feat_db,
                description="Daily ML features, frozen per day (Iceberg; docs/features.md)",
                location_uri=f"s3://{stage.gold_bucket}/{FEATURES_PREFIX}",
            ),
        )
        tag_component(database, "features")

        read_dbs = [stage.silver_database, gold_db,
                    stage.gold_colour_database("blue"), stage.gold_colour_database("green")]
        role = iam.Role(
            self,
            "FeaturesRole",
            role_name=stage.resource("features-role"),
            assumed_by=iam.ServicePrincipal("glue.amazonaws.com"),
            inline_policies={
                stage.resource("features-glue"): iam.PolicyDocument(
                    statements=[
                        iam.PolicyStatement(  # read Silver and Gold data, the script, the jars
                            actions=["s3:GetObject"],
                            resources=[f"{silver_arn}/*", f"{gold_arn}/*"],
                        ),
                        iam.PolicyStatement(
                            actions=["s3:ListBucket", "s3:GetBucketLocation"],
                            resources=[silver_arn, gold_arn],
                        ),
                        iam.PolicyStatement(  # the only writes: the feature tables' files
                            actions=["s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"],
                            resources=[f"{gold_arn}/{FEATURES_PREFIX}*"],
                        ),
                        iam.PolicyStatement(  # and this job's Spark UI logs
                            actions=["s3:PutObject", "s3:AbortMultipartUpload"],
                            resources=[f"{silver_arn}/{SPARK_LOGS_PREFIX}{stage.features_job}/*"],
                        ),
                        iam.PolicyStatement(  # read Silver and Gold tables (Gold views too)
                            actions=["glue:GetDatabase", "glue:GetTable", "glue:GetTables",
                                     "glue:GetPartitions"],
                            resources=[f"{glue_arn}:catalog"] + [
                                arn for db in read_dbs
                                for arn in (f"{glue_arn}:database/{db}", f"{glue_arn}:table/{db}/*")
                            ],
                        ),
                        iam.PolicyStatement(  # the feature tables: make them, commit to them
                            actions=["glue:GetDatabase", "glue:GetTable", "glue:GetTables",
                                     "glue:GetPartitions", "glue:CreateTable", "glue:UpdateTable"],
                            resources=[
                                f"{glue_arn}:catalog",
                                f"{glue_arn}:database/{feat_db}",
                                f"{glue_arn}:table/{feat_db}/*",
                            ],
                        ),
                        iam.PolicyStatement(  # Glue job logs
                            actions=["logs:CreateLogGroup", "logs:CreateLogStream",
                                     "logs:PutLogEvents"],
                            resources=[
                                f"arn:aws:logs:{stage.region}:{stage.account}"
                                ":log-group:/aws-glue/jobs/*"
                            ],
                        ),
                    ]
                )
            },
        )
        tag_component(role, "features")

        scripts = f"s3://{stage.silver_bucket}/{SCRIPT_PREFIX}"
        job = glue.CfnJob(
            self,
            "FeatureBuild",
            name=stage.features_job,
            role=role.role_arn,
            glue_version="5.0",
            command=glue.CfnJob.JobCommandProperty(
                name="glueetl", python_version="3", script_location=f"{scripts}feature_build.py"
            ),
            worker_type=WORKER_TYPE,
            number_of_workers=WORKER_COUNT,
            execution_class=EXEC_FLEX,  # like the other nightly jobs
            timeout=60,
            max_retries=0,
            execution_property=glue.CfnJob.ExecutionPropertyProperty(max_concurrent_runs=1),
            default_arguments={
                "--datalake-formats": "iceberg",
                "--stage": stage.name,
                "--gold_bucket": stage.gold_bucket,
                "--enable-continuous-cloudwatch-log": "true",
                "--enable-spark-ui": "true",
                "--spark-event-logs-path": (
                    f"s3://{stage.silver_bucket}/{SPARK_LOGS_PREFIX}{stage.features_job}/"
                ),
                "--extra-jars": ",".join(
                    f"s3://{stage.silver_bucket}/{JAR_PREFIX}{jar}" for jar in DEEQU_JARS
                ),
                "--additional-python-modules": (
                    f"s3://{stage.silver_bucket}/{PYTHON_PREFIX}{PYDEEQU_WHEEL}"
                ),
                # the text of the tables, put back after every write (feature_docs.py)
                "--extra-py-files": f"{scripts}feature_docs.py",
                "--extra-files": f"s3://{stage.silver_bucket}/{FEATURE_DOCS_KEY}",
            },
        )
        tag_component(job, "features")
        tag_workload(job, "features")
        retain(database, role, job)

    def _feature_store(self, stage: Stage, silver) -> None:
        """SageMaker Feature Store (beta only): two feature groups with the online store (Standard,
        never InMemory) and the offline store (Iceberg, in the Gold bucket under featurestore/),
        the role SageMaker writes the offline store with, and the Glue job that sends the daily
        feature rows (glue/feature_ingest.py) with its own role."""
        glue_arn = f"arn:aws:glue:{stage.region}:{stage.account}"
        gold_arn = f"arn:aws:s3:::{stage.gold_bucket}"
        silver_arn = f"arn:aws:s3:::{stage.silver_bucket}"
        store_db, features_db = stage.featurestore_database, stage.features_database
        database = glue.CfnDatabase(
            self,
            "FeatureStoreDatabase",
            catalog_id=self.account,
            database_input=glue.CfnDatabase.DatabaseInputProperty(
                name=store_db,
                description="Feature Store offline store tables (Iceberg), one per feature group",
                location_uri=f"s3://{stage.gold_bucket}/{FEATURESTORE_PREFIX}",
            ),
        )
        tag_component(database, "features")

        groups = {entity: stage.feature_group(entity) for entity in FEATURE_GROUPS}
        tables = {entity: f"{entity}_features" for entity in FEATURE_GROUPS}
        offline_role = iam.Role(
            self,
            "FeatureStoreOfflineRole",
            role_name=stage.resource("featurestore-offline-role"),
            assumed_by=iam.ServicePrincipal("sagemaker.amazonaws.com"),
            inline_policies={
                stage.resource("featurestore-offline"): iam.PolicyDocument(
                    statements=[
                        iam.PolicyStatement(  # the offline store's files: this prefix only
                            actions=["s3:PutObject", "s3:GetObject", "s3:DeleteObject",
                                     "s3:AbortMultipartUpload"],
                            resources=[f"{gold_arn}/{FEATURESTORE_PREFIX}*"],
                        ),
                        iam.PolicyStatement(  # what SageMaker asks of the bucket (as the probe)
                            actions=["s3:ListBucket", "s3:GetBucketLocation", "s3:GetBucketAcl"],
                            resources=[gold_arn],
                        ),
                        iam.PolicyStatement(  # its Glue tables, and nothing else in the catalog
                            actions=["glue:GetDatabase", "glue:GetTable", "glue:CreateTable",
                                     "glue:UpdateTable"],
                            resources=[
                                f"{glue_arn}:catalog",
                                f"{glue_arn}:database/{store_db}",
                                *(f"{glue_arn}:table/{store_db}/{t}" for t in tables.values()),
                            ],
                        ),
                    ]
                )
            },
        )
        tag_component(offline_role, "features")

        # Day 11 Task 8: the two feature groups (and so the online store) are gone. SageMaker does
        # not delete the offline store's Glue tables or files when a group is deleted: they stay,
        # and the training set reads them. FEATURE_GROUPS above is the schema they were created
        # with; the ingest job, its role and the group ARNs below stay for a later re-creation.
        group_arns = [f"arn:aws:sagemaker:{stage.region}:{stage.account}:feature-group/{name}"
                      for name in groups.values()]
        ingest_role = iam.Role(
            self,
            "FeatureIngestRole",
            role_name=stage.resource("feature-ingest-role"),
            assumed_by=iam.ServicePrincipal("glue.amazonaws.com"),
            inline_policies={
                stage.resource("feature-ingest-glue"): iam.PolicyDocument(
                    statements=[
                        iam.PolicyStatement(  # read the feature tables' files
                            actions=["s3:GetObject"],
                            resources=[f"{gold_arn}/{FEATURES_PREFIX}*"],
                        ),
                        iam.PolicyStatement(
                            actions=["s3:ListBucket", "s3:GetBucketLocation"],
                            resources=[gold_arn],
                        ),
                        iam.PolicyStatement(  # the watermark: this one object
                            actions=["s3:GetObject", "s3:PutObject"],
                            resources=[f"{gold_arn}/{INGEST_STATE_KEY}"],
                        ),
                        iam.PolicyStatement(  # its script, and its Spark UI logs
                            actions=["s3:GetObject"],
                            resources=[
                                *(f"{silver_arn}/{SCRIPT_PREFIX}{name}" for name in (
                                    "feature_ingest.py", "feature_build.py", "feature_docs.py")),
                                f"{silver_arn}/{FEATURE_DOCS_KEY}",  # the text of the descriptions
                            ],
                        ),
                        iam.PolicyStatement(
                            actions=["s3:PutObject", "s3:AbortMultipartUpload"],
                            resources=[f"{silver_arn}/{SPARK_LOGS_PREFIX}{stage.ingest_job}/*"],
                        ),
                        iam.PolicyStatement(  # read edp_<stage>_features (the Iceberg tables)
                            actions=["glue:GetDatabase", "glue:GetTable", "glue:GetTables",
                                     "glue:GetPartitions"],
                            resources=[
                                f"{glue_arn}:catalog",
                                f"{glue_arn}:database/{features_db}",
                                f"{glue_arn}:table/{features_db}/*",
                            ],
                        ),
                        iam.PolicyStatement(  # the online store: these two groups, these calls
                            actions=["sagemaker:PutRecord", "sagemaker:DeleteRecord",
                                     "sagemaker:GetRecord"],
                            resources=group_arns,
                        ),
                        iam.PolicyStatement(  # a description on every feature of these two groups
                            actions=["sagemaker:UpdateFeatureMetadata",
                                     "sagemaker:DescribeFeatureGroup"],
                            resources=group_arns,
                        ),
                        iam.PolicyStatement(  # Glue job logs
                            actions=["logs:CreateLogGroup", "logs:CreateLogStream",
                                     "logs:PutLogEvents"],
                            resources=[
                                f"arn:aws:logs:{stage.region}:{stage.account}"
                                ":log-group:/aws-glue/jobs/*"
                            ],
                        ),
                    ]
                )
            },
        )
        tag_component(ingest_role, "features")

        scripts = f"s3://{stage.silver_bucket}/{SCRIPT_PREFIX}"
        job = glue.CfnJob(
            self,
            "FeatureIngest",
            name=stage.ingest_job,
            role=ingest_role.role_arn,
            glue_version="5.0",
            command=glue.CfnJob.JobCommandProperty(
                name="glueetl", python_version="3", script_location=f"{scripts}feature_ingest.py"
            ),
            worker_type=WORKER_TYPE,
            number_of_workers=WORKER_COUNT,
            execution_class=EXEC_FLEX,
            timeout=60,
            max_retries=0,
            execution_property=glue.CfnJob.ExecutionPropertyProperty(max_concurrent_runs=1),
            default_arguments={
                "--datalake-formats": "iceberg",
                "--stage": stage.name,
                "--gold_bucket": stage.gold_bucket,
                "--enable-continuous-cloudwatch-log": "true",
                "--enable-spark-ui": "true",
                "--spark-event-logs-path": (
                    f"s3://{stage.silver_bucket}/{SPARK_LOGS_PREFIX}{stage.ingest_job}/"
                ),
                # its Spark session and helpers, and the text of the feature descriptions
                "--extra-py-files": f"{scripts}feature_build.py,{scripts}feature_docs.py",
                "--extra-files": f"s3://{stage.silver_bucket}/{FEATURE_DOCS_KEY}",
            },
        )
        tag_component(job, "features")
        tag_workload(job, "features")
        retain(database, offline_role, ingest_role, job)

    def _training_set(self, stage: Stage) -> None:
        """The training set (beta only): glue/training_set.py, run BY HAND (not in Airflow). It
        reads the feature tables, the Feature Store's offline tables and the Gold tables (data
        too), and writes only the features prefix of the Gold bucket (its tables' files and the
        run records in _runs/) and the tables of the features database."""
        glue_arn = f"arn:aws:glue:{stage.region}:{stage.account}"
        silver_arn = f"arn:aws:s3:::{stage.silver_bucket}"
        gold_arn = f"arn:aws:s3:::{stage.gold_bucket}"
        feat_db = stage.features_database
        read_dbs = [stage.featurestore_database, stage.gold_database,
                    stage.gold_colour_database("blue"), stage.gold_colour_database("green")]
        role = iam.Role(
            self,
            "TrainingSetRole",
            role_name=stage.resource("training-set-role"),
            assumed_by=iam.ServicePrincipal("glue.amazonaws.com"),
            inline_policies={
                stage.resource("training-set-glue"): iam.PolicyDocument(
                    statements=[
                        iam.PolicyStatement(  # read Gold data (tables, features/, featurestore/)
                            actions=["s3:GetObject"],
                            resources=[f"{gold_arn}/*"],
                        ),
                        iam.PolicyStatement(
                            actions=["s3:ListBucket", "s3:GetBucketLocation"],
                            resources=[gold_arn],
                        ),
                        iam.PolicyStatement(  # the only writes: features/ (tables, _runs/)
                            actions=["s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"],
                            resources=[f"{gold_arn}/{FEATURES_PREFIX}*"],
                        ),
                        iam.PolicyStatement(  # its script and feature_build.py; its Spark UI logs
                            actions=["s3:GetObject"],
                            resources=[
                                *(f"{silver_arn}/{SCRIPT_PREFIX}{name}" for name in (
                                    "training_set.py", "feature_build.py", "feature_docs.py")),
                                f"{silver_arn}/{FEATURE_DOCS_KEY}",  # the text of the descriptions
                            ],
                        ),
                        iam.PolicyStatement(
                            actions=["s3:PutObject", "s3:AbortMultipartUpload"],
                            resources=[f"{silver_arn}/{SPARK_LOGS_PREFIX}{stage.training_job}/*"],
                        ),
                        iam.PolicyStatement(  # read the Feature Store and Gold tables (and views)
                            actions=["glue:GetDatabase", "glue:GetTable", "glue:GetTables",
                                     "glue:GetPartitions"],
                            resources=[f"{glue_arn}:catalog"] + [
                                arn for db in read_dbs
                                for arn in (f"{glue_arn}:database/{db}", f"{glue_arn}:table/{db}/*")
                            ],
                        ),
                        iam.PolicyStatement(  # the features tables: read, make, commit to them
                            actions=["glue:GetDatabase", "glue:GetTable", "glue:GetTables",
                                     "glue:GetPartitions", "glue:CreateTable", "glue:UpdateTable"],
                            resources=[
                                f"{glue_arn}:catalog",
                                f"{glue_arn}:database/{feat_db}",
                                f"{glue_arn}:table/{feat_db}/*",
                            ],
                        ),
                        iam.PolicyStatement(  # Glue job logs
                            actions=["logs:CreateLogGroup", "logs:CreateLogStream",
                                     "logs:PutLogEvents"],
                            resources=[
                                f"arn:aws:logs:{stage.region}:{stage.account}"
                                ":log-group:/aws-glue/jobs/*"
                            ],
                        ),
                    ]
                )
            },
        )
        tag_component(role, "features")

        scripts = f"s3://{stage.silver_bucket}/{SCRIPT_PREFIX}"
        job = glue.CfnJob(
            self,
            "TrainingSet",
            name=stage.training_job,
            role=role.role_arn,
            glue_version="5.0",
            command=glue.CfnJob.JobCommandProperty(
                name="glueetl", python_version="3", script_location=f"{scripts}training_set.py"
            ),
            worker_type=WORKER_TYPE,
            number_of_workers=WORKER_COUNT,
            execution_class=EXEC_FLEX,
            timeout=60,
            max_retries=0,
            execution_property=glue.CfnJob.ExecutionPropertyProperty(max_concurrent_runs=1),
            default_arguments={
                "--datalake-formats": "iceberg",
                "--stage": stage.name,
                "--gold_bucket": stage.gold_bucket,
                "--enable-continuous-cloudwatch-log": "true",
                "--enable-spark-ui": "true",
                "--spark-event-logs-path": (
                    f"s3://{stage.silver_bucket}/{SPARK_LOGS_PREFIX}{stage.training_job}/"
                ),
                # its Spark session and helpers, and the text of the table descriptions
                "--extra-py-files": f"{scripts}feature_build.py,{scripts}feature_docs.py",
                "--extra-files": f"s3://{stage.silver_bucket}/{FEATURE_DOCS_KEY}",
            },
        )
        tag_component(job, "features")
        tag_workload(job, "features")
        retain(role, job)

    def _train_reorder(self, stage: Stage) -> None:
        """A first model on the training set (beta only, run by hand, not in Airflow): a SageMaker
        Pipeline with ONE training step (AWS's prebuilt scikit-learn image, ml.m5.large, one
        instance, at most 900 s; no endpoint, no model registry), and, in case the Free plan refuses
        SageMaker training, the same script in a Glue Python shell job. Each has its own role: read
        ml/reorder/data/ and code/, write ml/reorder/models/, its logs."""
        gold_arn = f"arn:aws:s3:::{stage.gold_bucket}"
        gold_uri = f"s3://{stage.gold_bucket}/{ML_PREFIX}"
        train_role_name = stage.resource("train-reorder-role")
        train_role_arn = f"arn:aws:iam::{stage.account}:role/{train_role_name}"
        image = (f"{SKLEARN_IMAGE_ACCOUNT}.dkr.ecr.{stage.region}.amazonaws.com/"
                 f"{SKLEARN_IMAGE_REPO}:{SKLEARN_IMAGE_TAG}")

        def s3_read_write():
            return [
                iam.PolicyStatement(  # the exported training data and the code
                    actions=["s3:GetObject"],
                    resources=[f"{gold_arn}/{ML_PREFIX}data/*", f"{gold_arn}/{ML_PREFIX}code/*"],
                ),
                iam.PolicyStatement(
                    actions=["s3:ListBucket", "s3:GetBucketLocation"],
                    resources=[gold_arn],
                ),
                iam.PolicyStatement(  # the only writes: the model files
                    actions=["s3:PutObject", "s3:AbortMultipartUpload"],
                    resources=[f"{gold_arn}/{ML_PREFIX}models/*"],
                ),
            ]

        role = iam.Role(
            self,
            "TrainReorderRole",
            role_name=train_role_name,
            assumed_by=iam.ServicePrincipal("sagemaker.amazonaws.com"),
            inline_policies={
                stage.resource("train-reorder"): iam.PolicyDocument(
                    statements=[
                        *s3_read_write(),
                        iam.PolicyStatement(  # the pipeline starts, watches and stops its one job
                            actions=["sagemaker:CreateTrainingJob", "sagemaker:DescribeTrainingJob",
                                     "sagemaker:StopTrainingJob", "sagemaker:AddTags",
                                     "sagemaker:ListTags"],
                            resources=[f"arn:aws:sagemaker:{stage.region}:{stage.account}"
                                       ":training-job/pipelines-*"],
                        ),
                        iam.PolicyStatement(  # the job runs as this role (named, not referenced)
                            actions=["iam:PassRole"],
                            resources=[train_role_arn],
                            conditions={"StringEquals": {
                                "iam:PassedToService": "sagemaker.amazonaws.com"}},
                        ),
                        iam.PolicyStatement(  # pull AWS's scikit-learn image
                            actions=["ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer",
                                     "ecr:BatchCheckLayerAvailability"],
                            resources=[f"arn:aws:ecr:{stage.region}:{SKLEARN_IMAGE_ACCOUNT}"
                                       f":repository/{SKLEARN_IMAGE_REPO}"],
                        ),
                        iam.PolicyStatement(  # cannot be limited to a repository
                            actions=["ecr:GetAuthorizationToken"],
                            resources=["*"],
                        ),
                        iam.PolicyStatement(  # the training job's logs
                            actions=["logs:CreateLogGroup", "logs:CreateLogStream",
                                     "logs:PutLogEvents", "logs:DescribeLogStreams"],
                            resources=[f"arn:aws:logs:{stage.region}:{stage.account}"
                                       ":log-group:/aws/sagemaker/TrainingJobs:*"],
                        ),
                    ]
                )
            },
        )
        tag_component(role, "features")

        def join(*parts):
            return {"Std:Join": {"On": "", "Values": list(parts)}}

        run_id = {"Get": "Parameters.TrainingSetRunId"}
        definition = {
            "Version": "2020-12-01",
            "Metadata": {},
            "Parameters": [{"Name": "TrainingSetRunId", "Type": "String"}],
            "Steps": [{
                "Name": "TrainReorder",
                "Type": "Training",
                "Arguments": {
                    "AlgorithmSpecification": {"TrainingInputMode": "File",
                                               "TrainingImage": image},
                    "RoleArn": train_role_arn,
                    "InputDataConfig": [{
                        "ChannelName": "train",
                        "DataSource": {"S3DataSource": {
                            "S3DataType": "S3Prefix",
                            "S3Uri": join(f"{gold_uri}data/", run_id, "/"),
                            "S3DataDistributionType": "FullyReplicated"}},
                    }],
                    "OutputDataConfig": {"S3OutputPath": f"{gold_uri}models/"},
                    "ResourceConfig": {"InstanceCount": 1, "InstanceType": "ml.m5.large",
                                       "VolumeSizeInGB": 5},
                    "StoppingCondition": {"MaxRuntimeInSeconds": TRAIN_MAX_SECONDS},
                    # script mode: the container downloads the archive and runs the script
                    # (hyperparameter values are JSON, so a string is quoted)
                    "HyperParameters": {
                        "sagemaker_program": '"train_reorder.py"',
                        "sagemaker_submit_directory": f'"{gold_uri}code/sourcedir.tar.gz"',
                        "sagemaker_region": f'"{stage.region}"',
                        "sagemaker_container_log_level": "20",
                        "training_set_run_id": join('"', run_id, '"'),
                    },
                    "Tags": [{"Key": "project", "Value": "edp"},
                             {"Key": "stage", "Value": stage.name},
                             {"Key": "component", "Value": "features"},
                             {"Key": "workload", "Value": "features"}],
                },
            }],
        }
        pipeline = sagemaker.CfnPipeline(
            self,
            "ReorderPipeline",
            pipeline_name=stage.train_pipeline,
            pipeline_definition={"PipelineDefinitionBody": json.dumps(definition)},
            pipeline_description="One training step: the reorder model (ml/train_reorder.py)",
            role_arn=train_role_arn,
        )
        pipeline.node.add_dependency(role)
        tag_component(pipeline, "features")
        tag_workload(pipeline, "features")

        glue_role = iam.Role(
            self,
            "TrainReorderGlueRole",
            role_name=stage.resource("train-reorder-glue-role"),
            assumed_by=iam.ServicePrincipal("glue.amazonaws.com"),
            inline_policies={
                stage.resource("train-reorder-glue"): iam.PolicyDocument(
                    statements=[
                        *s3_read_write(),
                        iam.PolicyStatement(  # Glue job logs
                            actions=["logs:CreateLogGroup", "logs:CreateLogStream",
                                     "logs:PutLogEvents"],
                            resources=[f"arn:aws:logs:{stage.region}:{stage.account}"
                                       ":log-group:/aws-glue/python-jobs/*"],
                        ),
                    ]
                )
            },
        )
        tag_component(glue_role, "features")
        job = glue.CfnJob(
            self,
            "TrainReorder",
            name=stage.train_job,
            role=glue_role.role_arn,
            glue_version="3.0",  # Python shell jobs run Python 3.9 on Glue 3.0
            command=glue.CfnJob.JobCommandProperty(
                name="pythonshell", python_version="3.9",
                script_location=f"{gold_uri}code/train_reorder.py"),
            max_capacity=1.0,  # one DPU (16 GB): scikit-learn and pandas do not fit in 1/16
            timeout=20,
            max_retries=0,
            execution_property=glue.CfnJob.ExecutionPropertyProperty(max_concurrent_runs=1),
            default_arguments={
                "--additional-python-modules": TRAIN_GLUE_MODULES,
                "--enable-continuous-cloudwatch-log": "true",
            },
        )
        tag_component(job, "features")
        tag_workload(job, "features")

        s3deploy.BucketDeployment(
            self,
            "ReorderCode",
            sources=[s3deploy.Source.asset(ml_code_dir())],
            destination_bucket=s3.Bucket.from_bucket_name(self, "GoldForCode", stage.gold_bucket),
            destination_key_prefix=f"{ML_PREFIX}code/",
            prune=False,
            retain_on_delete=True,
        )
        retain(role, glue_role, job, pipeline)

    def _perf(self, stage: Stage, silver) -> None:
        """Perf copy (beta only): two one-off jobs, run by hand, and the role they share. The
        tables live in the Silver bucket under _perf/; the job creates the database."""
        glue_arn = f"arn:aws:glue:{stage.region}:{stage.account}"
        silver_db, perf_db = stage.silver_database, stage.perf_database
        bucket = f"arn:aws:s3:::{stage.silver_bucket}"
        role = iam.Role(
            self,
            "PerfRole",
            role_name=stage.resource("perf-role"),
            assumed_by=iam.ServicePrincipal("glue.amazonaws.com"),
            inline_policies={
                stage.resource("perf-glue"): iam.PolicyDocument(
                    statements=[
                        iam.PolicyStatement(  # Silver tables (read), the scripts, the perf files
                            actions=["s3:GetObject", "s3:PutObject", "s3:DeleteObject",
                                     "s3:ListBucket"],
                            resources=[bucket, f"{bucket}/*"],
                        ),
                        iam.PolicyStatement(  # read Silver tables
                            actions=["glue:GetDatabase", "glue:GetTable", "glue:GetTables",
                                     "glue:GetPartitions"],
                            resources=[
                                f"{glue_arn}:catalog",
                                f"{glue_arn}:database/{silver_db}",
                                f"{glue_arn}:table/{silver_db}/*",
                            ],
                        ),
                        iam.PolicyStatement(  # make and replace the perf tables
                            actions=["glue:GetDatabase", "glue:CreateDatabase", "glue:GetTable",
                                     "glue:GetTables", "glue:GetPartitions", "glue:CreateTable",
                                     "glue:UpdateTable", "glue:DeleteTable"],
                            resources=[
                                f"{glue_arn}:catalog",
                                f"{glue_arn}:database/{perf_db}",
                                f"{glue_arn}:table/{perf_db}/*",
                            ],
                        ),
                        iam.PolicyStatement(  # Glue job logs
                            actions=["logs:CreateLogGroup", "logs:CreateLogStream",
                                     "logs:PutLogEvents"],
                            resources=[
                                f"arn:aws:logs:{stage.region}:{stage.account}"
                                ":log-group:/aws-glue/jobs/*"
                            ],
                        ),
                    ]
                )
            },
        )
        tag_component(role, "perf")

        scripts = f"s3://{stage.silver_bucket}/{SCRIPT_PREFIX}"
        jobs = []
        for id_, name, script in (
            ("PerfBuild", stage.resource("perf-build"), "perf_build.py"),
            ("PerfJoin", stage.resource("perf-join"), "perf_join.py"),
        ):
            job = glue.CfnJob(
                self,
                id_,
                name=name,
                role=role.role_arn,
                glue_version="5.0",
                command=glue.CfnJob.JobCommandProperty(
                    name="glueetl", python_version="3", script_location=f"{scripts}{script}"
                ),
                worker_type=WORKER_TYPE,
                number_of_workers=WORKER_COUNT,  # as the other jobs: baselines use these
                execution_class=EXEC_STANDARD,  # timed jobs never wait for capacity
                timeout=240,
                max_retries=0,
                execution_property=glue.CfnJob.ExecutionPropertyProperty(max_concurrent_runs=1),
                default_arguments={
                    "--datalake-formats": "iceberg",
                    "--stage": stage.name,
                    "--silver_bucket": stage.silver_bucket,
                    "--enable-spark-ui": "true",
                    "--spark-event-logs-path": (
                        f"s3://{stage.silver_bucket}/{SPARK_LOGS_PREFIX}{name}/"
                    ),
                    "--extra-py-files": f"{scripts}perf_build.py",
                },
            )
            tag_component(job, "perf")
            tag_workload(job, "perf")
            jobs.append(job)
        retain(role, *jobs)

        s3deploy.BucketDeployment(
            self,
            "PerfGlueScripts",
            sources=[
                s3deploy.Source.asset(
                    str(REPO_ROOT / "glue"),
                    exclude=["*", "!perf_build.py", "!perf_join.py"],
                )
            ],
            destination_bucket=silver,
            destination_key_prefix=SCRIPT_PREFIX,
            prune=False,
            retain_on_delete=True,
        )

    def _metadata(self, stage: Stage, silver) -> None:
        """Table context (beta only): one Glue job that profiles every Silver and Gold table with
        Deequ and writes one JSON per table under _metadata/context/ in the Silver bucket. It reads
        the tables and the dbt manifest and writes only that prefix (and its Spark logs); it cannot
        change a table."""
        glue_arn = f"arn:aws:glue:{stage.region}:{stage.account}"
        silver_arn = f"arn:aws:s3:::{stage.silver_bucket}"
        gold_arn = f"arn:aws:s3:::{stage.gold_bucket}"
        bronze_arn = f"arn:aws:s3:::{stage.bronze_bucket}"
        dbs = (stage.silver_database, stage.gold_database,
               stage.gold_colour_database("blue"), stage.gold_colour_database("green"))
        script = f"s3://{stage.silver_bucket}/{SCRIPT_PREFIX}"
        role = iam.Role(
            self,
            "MetadataContextRole",
            role_name=stage.resource("metadata-context-role"),
            assumed_by=iam.ServicePrincipal("glue.amazonaws.com"),
            inline_policies={
                stage.resource("metadata-context-glue"): iam.PolicyDocument(
                    statements=[
                        iam.PolicyStatement(  # read Silver: tables, scripts, jars, configs
                            actions=["s3:GetObject", "s3:ListBucket"],
                            resources=[silver_arn, f"{silver_arn}/*"],
                        ),
                        iam.PolicyStatement(  # the only places it writes
                            actions=["s3:PutObject"],
                            resources=[f"{silver_arn}/{METADATA_PREFIX}*",
                                       f"{silver_arn}/{SPARK_LOGS_PREFIX}*"],
                        ),
                        iam.PolicyStatement(  # read the Gold tables
                            actions=["s3:GetObject", "s3:ListBucket"],
                            resources=[gold_arn, f"{gold_arn}/*"],
                        ),
                        iam.PolicyStatement(  # the Bronze source configs (lineage)
                            actions=["s3:GetObject"],
                            resources=[f"{bronze_arn}/{CONFIG_PREFIX}*"],
                        ),
                        iam.PolicyStatement(  # read the tables; no create, update or delete
                            actions=["glue:GetDatabase", "glue:GetTable", "glue:GetTables",
                                     "glue:GetPartitions"],
                            resources=[
                                f"{glue_arn}:catalog",
                                *[f"{glue_arn}:database/{db}" for db in dbs],
                                *[f"{glue_arn}:table/{db}/*" for db in dbs],
                            ],
                        ),
                        iam.PolicyStatement(  # Glue job logs
                            actions=["logs:CreateLogGroup", "logs:CreateLogStream",
                                     "logs:PutLogEvents"],
                            resources=[
                                f"arn:aws:logs:{stage.region}:{stage.account}"
                                ":log-group:/aws-glue/jobs/*"
                            ],
                        ),
                    ]
                )
            },
        )
        tag_component(role, "metadata")

        job = glue.CfnJob(
            self,
            "MetadataContext",
            name=stage.metadata_job,
            role=role.role_arn,
            glue_version="5.0",
            command=glue.CfnJob.JobCommandProperty(
                name="glueetl",
                python_version="3",
                script_location=f"{script}metadata_context.py",
            ),
            worker_type=WORKER_TYPE,
            number_of_workers=WORKER_COUNT,
            execution_class=EXEC_FLEX,
            timeout=60,
            max_retries=0,
            execution_property=glue.CfnJob.ExecutionPropertyProperty(max_concurrent_runs=1),
            default_arguments={
                "--datalake-formats": "iceberg",
                "--stage": stage.name,
                "--silver_bucket": stage.silver_bucket,
                "--bronze_bucket": stage.bronze_bucket,
                "--dbt_manifest": f"s3://{stage.silver_bucket}/{DBT_MANIFEST_KEY}",
                "--enable-continuous-cloudwatch-log": "true",
                "--enable-spark-ui": "true",
                "--spark-event-logs-path": (
                    f"s3://{stage.silver_bucket}/{SPARK_LOGS_PREFIX}{stage.metadata_job}/"
                ),
                "--extra-py-files": f"{script}iceberg_maintenance.py",
                "--extra-jars": ",".join(
                    f"s3://{stage.silver_bucket}/{JAR_PREFIX}{jar}" for jar in DEEQU_JARS
                ),
                "--additional-python-modules": (
                    f"s3://{stage.silver_bucket}/{PYTHON_PREFIX}{PYDEEQU_WHEEL}"
                ),
            },
        )
        tag_component(job, "metadata")
        tag_workload(job, "metadata")
        retain(role, job)

    def _enrich(self, stage: Stage, silver) -> None:
        """LLM drafts (beta only): a small Python shell job that asks Amazon Nova Pro for a
        description and tags per table. Its role may invoke that one model and read and write only
        _metadata/ in the Silver bucket (the script, prompt and config are deployed there too). It
        never touches the Glue Catalog. Python shell jobs have no Flex class."""
        silver_arn = f"arn:aws:s3:::{stage.silver_bucket}"
        model_id = json.loads(NOVA_PRICE_FILE.read_text())["model_id"]
        role = iam.Role(
            self,
            "MetadataEnrichRole",
            role_name=stage.resource("metadata-enrich-role"),
            assumed_by=iam.ServicePrincipal("glue.amazonaws.com"),
            inline_policies={
                stage.resource("metadata-enrich"): iam.PolicyDocument(
                    statements=[
                        iam.PolicyStatement(  # read and write _metadata/ and nothing else
                            actions=["s3:GetObject", "s3:PutObject"],
                            resources=[f"{silver_arn}/{METADATA_PREFIX}*"],
                        ),
                        iam.PolicyStatement(  # list only that prefix
                            actions=["s3:ListBucket"],
                            resources=[silver_arn],
                            conditions={"StringLike": {"s3:prefix": [f"{METADATA_PREFIX}*"]}},
                        ),
                        iam.PolicyStatement(  # Amazon Nova Pro only
                            actions=["bedrock:InvokeModel"],
                            resources=[
                                f"arn:aws:bedrock:{stage.region}::foundation-model/{model_id}"
                            ],
                        ),
                        iam.PolicyStatement(  # Glue job logs (Python shell: python-jobs)
                            actions=["logs:CreateLogGroup", "logs:CreateLogStream",
                                     "logs:PutLogEvents"],
                            resources=[
                                f"arn:aws:logs:{stage.region}:{stage.account}"
                                ":log-group:/aws-glue/jobs/*",
                                f"arn:aws:logs:{stage.region}:{stage.account}"
                                ":log-group:/aws-glue/python-jobs/*",
                            ],
                        ),
                    ]
                )
            },
        )
        tag_component(role, "metadata")

        job = glue.CfnJob(
            self,
            "MetadataEnrich",
            name=stage.enrich_job,
            role=role.role_arn,
            glue_version="3.0",  # Python shell jobs run Python 3.9 on Glue 3.0
            command=glue.CfnJob.JobCommandProperty(
                name="pythonshell",
                python_version="3.9",
                script_location=(
                    f"s3://{stage.silver_bucket}/{ENRICH_CODE_PREFIX}metadata_enrich.py"
                ),
            ),
            max_capacity=0.0625,  # the smallest Python shell size
            timeout=60,
            max_retries=0,
            execution_property=glue.CfnJob.ExecutionPropertyProperty(max_concurrent_runs=1),
            default_arguments={
                "--stage": stage.name,
                "--silver_bucket": stage.silver_bucket,
                # the Python 3.9 environment's own boto3 predates the Converse API
                "--additional-python-modules": "boto3==1.35.99",
                "--enable-continuous-cloudwatch-log": "true",
            },
        )
        tag_component(job, "metadata")
        tag_workload(job, "metadata")
        retain(role, job)

        for id_, source, prefix in (
            ("MetadataEnrichCode", s3deploy.Source.asset(
                str(REPO_ROOT / "glue"), exclude=["*", "!metadata_enrich.py"]), ENRICH_CODE_PREFIX),
            ("MetadataPrompts", s3deploy.Source.asset(str(REPO_ROOT / "prompts")),
             f"{METADATA_PREFIX}prompts/"),
            ("MetadataConfig", s3deploy.Source.asset(str(REPO_ROOT / "config" / "metadata")),
             f"{METADATA_PREFIX}config/"),
        ):
            s3deploy.BucketDeployment(
                self,
                id_,
                sources=[source],
                destination_bucket=silver,
                destination_key_prefix=prefix,
                prune=False,
                retain_on_delete=True,
            )

    def _embed(self, stage: Stage, silver) -> None:
        """Table profile vectors (beta only): a small Python shell job that reads the approved text
        of the 21 documented tables from the Glue Catalog and embeds one profile per table with
        Amazon Titan Text Embeddings V2. Its role may read the catalog (the Silver, Gold and colour
        databases; it changes nothing there), read _metadata/ in the Silver bucket, write only
        _metadata/embeddings/, and invoke that one model."""
        glue_arn = f"arn:aws:glue:{stage.region}:{stage.account}"
        silver_arn = f"arn:aws:s3:::{stage.silver_bucket}"
        model_id = json.loads(EMBEDDING_FILE.read_text())["model_id"]
        databases = [stage.silver_database, stage.gold_database,
                     stage.gold_colour_database("blue"), stage.gold_colour_database("green")]
        role = iam.Role(
            self,
            "MetadataEmbedRole",
            role_name=stage.resource("metadata-embed-role"),
            assumed_by=iam.ServicePrincipal("glue.amazonaws.com"),
            inline_policies={
                stage.resource("metadata-embed"): iam.PolicyDocument(
                    statements=[
                        iam.PolicyStatement(  # read _metadata/ (context list, config, the script)
                            actions=["s3:GetObject"],
                            resources=[f"{silver_arn}/{METADATA_PREFIX}*"],
                        ),
                        iam.PolicyStatement(  # write profiles.jsonl and nothing else
                            actions=["s3:PutObject"],
                            resources=[f"{silver_arn}/{EMBED_PREFIX}*"],
                        ),
                        iam.PolicyStatement(  # list only that prefix
                            actions=["s3:ListBucket"],
                            resources=[silver_arn],
                            conditions={"StringLike": {"s3:prefix": [f"{METADATA_PREFIX}*"]}},
                        ),
                        iam.PolicyStatement(  # read the catalog; no create, update or delete
                            actions=["glue:GetDatabase", "glue:GetTable"],
                            resources=[
                                f"{glue_arn}:catalog",
                                *[f"{glue_arn}:database/{d}" for d in databases],
                                *[f"{glue_arn}:table/{d}/*" for d in databases],
                            ],
                        ),
                        iam.PolicyStatement(  # Amazon Titan Text Embeddings V2 only
                            actions=["bedrock:InvokeModel"],
                            resources=[
                                f"arn:aws:bedrock:{stage.region}::foundation-model/{model_id}"
                            ],
                        ),
                        iam.PolicyStatement(  # Glue job logs (Python shell: python-jobs)
                            actions=["logs:CreateLogGroup", "logs:CreateLogStream",
                                     "logs:PutLogEvents"],
                            resources=[
                                f"arn:aws:logs:{stage.region}:{stage.account}"
                                ":log-group:/aws-glue/jobs/*",
                                f"arn:aws:logs:{stage.region}:{stage.account}"
                                ":log-group:/aws-glue/python-jobs/*",
                            ],
                        ),
                    ]
                )
            },
        )
        tag_component(role, "metadata")

        job = glue.CfnJob(
            self,
            "MetadataEmbed",
            name=stage.embed_job,
            role=role.role_arn,
            glue_version="3.0",  # Python shell jobs run Python 3.9 on Glue 3.0
            command=glue.CfnJob.JobCommandProperty(
                name="pythonshell",
                python_version="3.9",
                script_location=(
                    f"s3://{stage.silver_bucket}/{EMBED_CODE_PREFIX}metadata_embed.py"
                ),
            ),
            max_capacity=0.0625,  # the smallest Python shell size
            timeout=30,
            max_retries=0,
            execution_property=glue.CfnJob.ExecutionPropertyProperty(max_concurrent_runs=1),
            default_arguments={
                "--stage": stage.name,
                "--silver_bucket": stage.silver_bucket,
                # the Python 3.9 environment's own boto3 predates the Titan V2 request fields
                "--additional-python-modules": "boto3==1.35.99",
                "--enable-continuous-cloudwatch-log": "true",
            },
        )
        tag_component(job, "metadata")
        tag_workload(job, "metadata")
        retain(role, job)

        # embedding.json (the model, dims, space) goes out with the other config files, in the
        # MetadataConfig deployment of the enrich job: config/metadata/ -> _metadata/config/
        s3deploy.BucketDeployment(
            self,
            "MetadataEmbedCode",
            sources=[s3deploy.Source.asset(
                str(REPO_ROOT / "glue"), exclude=["*", "!metadata_embed.py"])],
            destination_bucket=silver,
            destination_key_prefix=EMBED_CODE_PREFIX,
            prune=False,
            retain_on_delete=True,
        )

    def _publish(self, stage: Stage, silver) -> None:
        """Publish reviewed text (beta only): a small Python shell job that reads the merged review
        sheet and (1) writes descriptions, comments, business_area and pii tags to the Silver
        tables in the Glue Catalog, (2) records every decision in an Iceberg table in its own
        database through its own Athena workgroup. The role reads and updates the Silver table
        definitions (not their data: no S3 access outside _metadata/), cannot create or delete a
        Silver table, and can create and change tables only in the metadata database."""
        glue_arn = f"arn:aws:glue:{stage.region}:{stage.account}"
        silver_arn = f"arn:aws:s3:::{stage.silver_bucket}"
        meta_db = stage.metadata_database
        database = glue.CfnDatabase(
            self,
            "MetadataDatabase",
            catalog_id=self.account,
            database_input=glue.CfnDatabase.DatabaseInputProperty(
                name=meta_db,
                description="Review decisions for the table descriptions (Iceberg)",
                location_uri=f"s3://{stage.silver_bucket}/{REVIEW_TABLES_PREFIX}",
            ),
        )
        tag_component(database, "metadata")

        workgroup = athena.CfnWorkGroup(
            self,
            "MetadataWorkGroup",
            name=stage.metadata_workgroup,
            description="Writes the review decisions table; results in the Silver bucket",
            work_group_configuration=athena.CfnWorkGroup.WorkGroupConfigurationProperty(
                result_configuration=athena.CfnWorkGroup.ResultConfigurationProperty(
                    output_location=f"s3://{stage.silver_bucket}/{ATHENA_RESULTS_PREFIX}"
                ),
                enforce_work_group_configuration=True,
                bytes_scanned_cutoff_per_query=1024**3,  # 1 GB
                managed_query_results_configuration=(
                    athena.CfnWorkGroup.ManagedQueryResultsConfigurationProperty(enabled=False)
                ),
            ),
        )
        tag_component(workgroup, "metadata")

        role = iam.Role(
            self,
            "MetadataPublishRole",
            role_name=stage.resource("metadata-publish-role"),
            assumed_by=iam.ServicePrincipal("glue.amazonaws.com"),
            inline_policies={
                stage.resource("metadata-publish"): iam.PolicyDocument(
                    statements=[
                        iam.PolicyStatement(  # the sheet, the config, the review table, results
                            actions=["s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload"],
                            resources=[f"{silver_arn}/{METADATA_PREFIX}*"],
                        ),
                        iam.PolicyStatement(  # list only that prefix
                            actions=["s3:ListBucket"],
                            resources=[silver_arn],
                            conditions={"StringLike": {"s3:prefix": [f"{METADATA_PREFIX}*"]}},
                        ),
                        iam.PolicyStatement(  # Athena asks for the bucket's region
                            actions=["s3:GetBucketLocation"],
                            resources=[silver_arn],
                        ),
                        iam.PolicyStatement(  # read the Silver table definitions, update them
                            actions=["glue:GetDatabase", "glue:GetTable", "glue:UpdateTable"],
                            resources=[
                                f"{glue_arn}:catalog",
                                f"{glue_arn}:database/{stage.silver_database}",
                                f"{glue_arn}:table/{stage.silver_database}/*",
                            ],
                        ),
                        iam.PolicyStatement(  # the review table, in its own database only
                            actions=["glue:GetDatabase", "glue:GetTable", "glue:GetTables",
                                     "glue:CreateTable", "glue:UpdateTable"],
                            resources=[
                                f"{glue_arn}:catalog",
                                f"{glue_arn}:database/{meta_db}",
                                f"{glue_arn}:table/{meta_db}/*",
                            ],
                        ),
                        iam.PolicyStatement(  # Athena, in the metadata workgroup only
                            actions=["athena:StartQueryExecution", "athena:GetQueryExecution",
                                     "athena:GetQueryResults", "athena:StopQueryExecution"],
                            resources=[
                                f"arn:aws:athena:{stage.region}:{stage.account}"
                                f":workgroup/{stage.metadata_workgroup}"
                            ],
                        ),
                        iam.PolicyStatement(  # Glue job logs (Python shell: python-jobs)
                            actions=["logs:CreateLogGroup", "logs:CreateLogStream",
                                     "logs:PutLogEvents"],
                            resources=[
                                f"arn:aws:logs:{stage.region}:{stage.account}"
                                ":log-group:/aws-glue/jobs/*",
                                f"arn:aws:logs:{stage.region}:{stage.account}"
                                ":log-group:/aws-glue/python-jobs/*",
                            ],
                        ),
                    ]
                )
            },
        )
        tag_component(role, "metadata")

        job = glue.CfnJob(
            self,
            "MetadataPublish",
            name=stage.publish_job,
            role=role.role_arn,
            glue_version="3.0",  # Python shell jobs run Python 3.9 on Glue 3.0
            command=glue.CfnJob.JobCommandProperty(
                name="pythonshell",
                python_version="3.9",
                script_location=(
                    f"s3://{stage.silver_bucket}/{PUBLISH_CODE_PREFIX}metadata_publish.py"
                ),
            ),
            max_capacity=0.0625,  # the smallest Python shell size
            timeout=30,
            max_retries=0,
            execution_property=glue.CfnJob.ExecutionPropertyProperty(max_concurrent_runs=1),
            default_arguments={
                "--stage": stage.name,
                "--silver_bucket": stage.silver_bucket,
                "--workgroup": stage.metadata_workgroup,
                # --reviewer is given at each start (who merged the sheet)
                # the Python 3.9 environment's own boto3 predates update_table's VersionId
                "--additional-python-modules": "boto3==1.35.99",
                "--enable-continuous-cloudwatch-log": "true",
            },
        )
        tag_component(job, "metadata")
        tag_workload(job, "metadata")
        retain(database, workgroup, role, job)

        for id_, source, prefix in (
            ("MetadataPublishCode", s3deploy.Source.asset(
                str(REPO_ROOT / "glue"), exclude=["*", "!metadata_publish.py"]),
             PUBLISH_CODE_PREFIX),
            ("MetadataReviewSheet", s3deploy.Source.asset(
                str(REPO_ROOT / "review"), exclude=["*", "!metadata_review.csv"]), REVIEW_PREFIX),
        ):
            s3deploy.BucketDeployment(
                self,
                id_,
                sources=[source],
                destination_bucket=silver,
                destination_key_prefix=prefix,
                prune=False,
                retain_on_delete=True,
            )

    def _maintenance(self, stage: Stage, silver) -> None:
        """Compaction (beta only): one Glue job, started daily by Airflow through the retry state
        machine. It can change the Silver and perf tables and nothing else; the script is the one
        the Silver job already ships (iceberg_maintenance.py), the table list is a config file."""
        glue_arn = f"arn:aws:glue:{stage.region}:{stage.account}"
        bucket = f"arn:aws:s3:::{stage.silver_bucket}"
        dbs = (stage.silver_database, stage.perf_database)
        # Beta also compacts Bronze funnel_events (Flink appends a small file every 30 s). Only that
        # one table: its files and its Glue entry, nothing else in the Bronze bucket or database.
        funnel = []
        if stage.funnel:
            bronze = f"arn:aws:s3:::{stage.bronze_bucket}"
            prefix = f"warehouse/{stage.bronze_database}.db/{BRONZE_FUNNEL_TABLE}"
            funnel = [
                iam.PolicyStatement(
                    actions=["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
                    resources=[f"{bronze}/{prefix}/*"],
                ),
                iam.PolicyStatement(
                    actions=["s3:ListBucket"],
                    resources=[bronze],
                    conditions={"StringLike": {"s3:prefix": [f"{prefix}/*", prefix]}},
                ),
                iam.PolicyStatement(
                    actions=["glue:GetDatabase", "glue:GetTable", "glue:GetTables",
                             "glue:GetPartitions", "glue:UpdateTable"],
                    resources=[
                        f"{glue_arn}:catalog",
                        f"{glue_arn}:database/{stage.bronze_database}",
                        f"{glue_arn}:table/{stage.bronze_database}/{BRONZE_FUNNEL_TABLE}",
                    ],
                ),
            ]
        role = iam.Role(
            self,
            "MaintenanceRole",
            role_name=stage.resource("maintenance-role"),
            assumed_by=iam.ServicePrincipal("glue.amazonaws.com"),
            inline_policies={
                stage.resource("maintenance-glue"): iam.PolicyDocument(
                    statements=[
                        iam.PolicyStatement(  # table files, the script and the config
                            actions=["s3:GetObject", "s3:PutObject", "s3:DeleteObject",
                                     "s3:ListBucket"],
                            resources=[bucket, f"{bucket}/*"],
                        ),
                        iam.PolicyStatement(  # read and commit the tables
                            actions=["glue:GetDatabase", "glue:GetTable", "glue:GetTables",
                                     "glue:GetPartitions", "glue:UpdateTable"],
                            resources=[
                                f"{glue_arn}:catalog",
                                *[f"{glue_arn}:database/{db}" for db in dbs],
                                *[f"{glue_arn}:table/{db}/*" for db in dbs],
                            ],
                        ),
                        iam.PolicyStatement(  # Glue job logs
                            actions=["logs:CreateLogGroup", "logs:CreateLogStream",
                                     "logs:PutLogEvents"],
                            resources=[
                                f"arn:aws:logs:{stage.region}:{stage.account}"
                                ":log-group:/aws-glue/jobs/*"
                            ],
                        ),
                        *funnel,
                    ]
                )
            },
        )
        tag_component(role, "maintenance")

        job = glue.CfnJob(
            self,
            "Maintenance",
            name=stage.maintenance_job,
            role=role.role_arn,
            glue_version="5.0",
            command=glue.CfnJob.JobCommandProperty(
                name="glueetl",
                python_version="3",
                script_location=f"s3://{stage.silver_bucket}/{SCRIPT_PREFIX}iceberg_maintenance.py",
            ),
            worker_type=WORKER_TYPE,
            number_of_workers=WORKER_COUNT,
            execution_class=EXEC_FLEX,
            timeout=120,
            max_retries=0,
            execution_property=glue.CfnJob.ExecutionPropertyProperty(max_concurrent_runs=1),
            default_arguments={
                "--datalake-formats": "iceberg",
                "--stage": stage.name,
                "--silver_bucket": stage.silver_bucket,
                "--config": f"s3://{stage.silver_bucket}/{MAINTENANCE_CONFIG_PREFIX}tables.json",
                "--enable-continuous-cloudwatch-log": "true",
                "--enable-spark-ui": "true",
                "--spark-event-logs-path": (
                    f"s3://{stage.silver_bucket}/{SPARK_LOGS_PREFIX}{stage.maintenance_job}/"
                ),
            },
        )
        tag_component(job, "maintenance")
        tag_workload(job, "maintenance")
        retain(role, job)

        s3deploy.BucketDeployment(
            self,
            "MaintenanceConfig",
            sources=[s3deploy.Source.asset(str(REPO_ROOT / "config" / "maintenance"))],
            destination_bucket=silver,
            destination_key_prefix=MAINTENANCE_CONFIG_PREFIX,
            prune=False,
            retain_on_delete=True,
        )
