"""The stages (beta, gamma, prod) and everything that differs between them.

One account (ADR 0001), one region. The stage name is the only separation, so every name built
here starts with ``edp-<stage>`` and the stack names carry it too (the deploy hook looks for it).
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
ACCOUNT = "496744632397"
REGION = "us-east-1"
# This repo uses GitHub's immutable subject (Settings > Actions > OIDC; see
# `gh api repos/<repo>/actions/oidc/customization/sub`): owner and repo carry their numeric ids,
# so a renamed or re-created repo with the same name cannot assume the role.
GITHUB_SUBJECT_PREFIX = "repo:a-a1231@211587116/ecommerce-ai-data-platform@1482820522"


@dataclass(frozen=True)
class Stage:
    name: str
    account: str = ACCOUNT
    region: str = REGION
    # DynamoDB tables stay outside CDK, so their stream ARNs are written here: (table, stream ARN).
    # A stream ARN changes if the stream is turned off and on again; update it then.
    ddb_streams: tuple[tuple[str, str], ...] = ()
    # Alarms on the alerts topic (infra/stacks/orchestration.py). CloudWatch alarms are few (the
    # account keeps to 10), so only the stages that need them have any.
    alarms: bool = False
    # The nightly Silver load runs here, so "orders not loaded for 26 h" is a real alarm. Gamma only
    # runs it in a pipeline check, which would leave the alarm on for no reason.
    silver_nightly: bool = False
    # DMS is made by hand: (replication instance id, task id) pairs the CDC latency alarm watches.
    # The names are the convention edp-<stage>-dms and edp-<stage>-dms-<source>.
    dms_tasks: tuple[tuple[str, str], ...] = ()
    # The perf copy (docs/numbers/p5-baseline.md): two one-off Glue jobs and their role. Beta only.
    perf: bool = False
    # The daily compaction job (glue/iceberg_maintenance.py, scheduled by Airflow). Beta only.
    maintenance: bool = False
    # The table context job (glue/metadata_context.py) and the LLM draft job
    # (glue/metadata_enrich.py), the publish job (glue/metadata_publish.py) and the embed job
    # (glue/metadata_embed.py), run by hand or by a
    # later DAG. Beta only.
    metadata: bool = False
    # The daily feature job (glue/feature_build.py), its role and the database edp_<stage>_features
    # (docs/features.md). Beta only until the pipeline carries it.
    features: bool = False
    # The search stack (infra/stacks/search.py): one OpenSearch domain, billed by the hour, created
    # and deleted on request. Beta only, and never in CD's deploy lists (.github/workflows/cd.yml),
    # so a merge neither creates nor re-creates it; .github/workflows/deploy-search.yml creates it
    # and .github/workflows/destroy-search.yml deletes it.
    search: bool = False
    # "A Glue job's DPU-seconds jumped" alarms (infra/stacks/job_metrics.py). Beta only: the metric
    # has no stage dimension in a way that matters (job names carry the stage) and the free tier
    # allows 10 custom metrics and 10 alarms in the account.
    job_alarms: bool = False
    # The live funnel (infra/stacks/funnel.py): a DynamoDB table, a writer Lambda and the mobile
    # checkout-to-order alarm. Beta only.
    funnel: bool = False
    # The Text-to-SQL agent's safe area (Day 13): the database edp_<stage>_agent_views (masked
    # copies of 12 Gold tables, scripts/build_agent_views.py), its Athena workgroup and the one
    # role the agent assumes. Beta only.
    agent: bool = False

    @property
    def dq_metrics(self) -> str:
        """Job argument: only beta sends the DQ metric. It has no stage dimension, and beta's
        alarms and dashboard read it."""
        return "true" if self.name == "beta" else "false"

    def resource(self, component: str) -> str:
        """edp-<stage>-<component>"""
        return f"edp-{self.name}-{component}"

    @property
    def landing_bucket(self) -> str:
        # bucket names are global, so the account id is part of the name
        return f"edp-{self.name}-landing-{self.account}"

    @property
    def bronze_bucket(self) -> str:
        return f"edp-{self.name}-bronze-{self.account}"

    @property
    def bronze_database(self) -> str:
        return f"edp_{self.name}_bronze"  # Glue names use underscores

    @property
    def glue_job(self) -> str:
        return self.resource("bronze-load")

    @property
    def silver_bucket(self) -> str:
        return f"edp-{self.name}-silver-{self.account}"

    @property
    def silver_database(self) -> str:
        return f"edp_{self.name}_silver"

    @property
    def silver_job(self) -> str:
        return self.resource("silver-load")

    @property
    def maintenance_job(self) -> str:
        return self.resource("maintenance")

    @property
    def metadata_job(self) -> str:
        return self.resource("metadata-context")

    @property
    def enrich_job(self) -> str:
        return self.resource("metadata-enrich")

    @property
    def publish_job(self) -> str:
        return self.resource("metadata-publish")

    @property
    def embed_job(self) -> str:
        return self.resource("metadata-embed")

    @property
    def search_domain(self) -> str:
        return self.resource("search")  # the stack and the OpenSearch domain share the name

    @property
    def metadata_database(self) -> str:
        return f"edp_{self.name}_metadata"  # beta only; the review decisions (Iceberg)

    @property
    def metadata_workgroup(self) -> str:
        return self.resource("metadata")

    @property
    def features_database(self) -> str:
        return f"edp_{self.name}_features"  # beta only; made by CDK, filled by the feature job

    @property
    def features_job(self) -> str:
        return self.resource("feature-build")

    @property
    def featurestore_database(self) -> str:
        return f"edp_{self.name}_featurestore"  # beta only; the offline store's Glue tables

    @property
    def ingest_job(self) -> str:
        return self.resource("feature-ingest")

    @property
    def train_job(self) -> str:
        """the Glue Python shell fallback of the reorder training (ml/train_reorder.py)"""
        return self.resource("train-reorder")

    @property
    def train_pipeline(self) -> str:
        return self.resource("reorder-pipeline")

    @property
    def training_job(self) -> str:
        return self.resource("training-set")

    def feature_group(self, entity: str) -> str:
        """edp-<stage>-customer-features, edp-<stage>-product-features (SageMaker Feature Store)"""
        return self.resource(f"{entity}-features")

    @property
    def perf_database(self) -> str:
        return f"edp_{self.name}_perf"  # beta only; made by the perf-build job

    @property
    def agent_database(self) -> str:
        return f"edp_{self.name}_agent_views"  # beta only; masked copies of 12 Gold tables

    @property
    def agent_logs_database(self) -> str:
        return f"edp_{self.name}_agent_logs"  # beta only; the agent's audit log (JSON in S3)

    @property
    def agent_workgroup(self) -> str:
        return self.resource("agent")

    @property
    def agent_role(self) -> str:
        return self.resource("text2sql-agent")

    @property
    def gold_bucket(self) -> str:
        return f"edp-{self.name}-gold-{self.account}"

    @property
    def gold_database(self) -> str:
        return f"edp_{self.name}_gold"

    def gold_colour_database(self, colour: str) -> str:
        """Blue-green Gold: dbt builds into one of these, the views in gold_database point at it."""
        return f"{self.gold_database}_{colour}"

    @property
    def dbt_workgroup(self) -> str:
        return self.resource("dbt")


def _stream(table: str, label: str) -> tuple[str, str]:
    return table, f"arn:aws:dynamodb:{REGION}:{ACCOUNT}:table/edp-beta-{table}/stream/{label}"


BETA = Stage(
    "beta",
    perf=True,
    maintenance=True,
    metadata=True,
    features=True,
    search=True,
    job_alarms=True,
    funnel=True,
    agent=True,
    alarms=True,
    silver_nightly=True,
    dms_tasks=(
        ("edp-beta-dms", "edp-beta-dms-postgres"),
        ("edp-beta-dms", "edp-beta-dms-mysql"),
    ),
    ddb_streams=(
        _stream("carts", "2026-12-05T19:10:14.330"),
        _stream("order-status", "2026-12-05T19:10:14.931"),
        _stream("sessions", "2026-12-05T19:10:15.629"),
        _stream("wishlists", "2026-12-07T03:54:39.681"),
    ),
)
# gamma and prod have no source tables yet, so no event source mappings.
GAMMA = Stage("gamma", alarms=True)
PROD = Stage("prod", silver_nightly=True)

STAGES = (BETA, GAMMA, PROD)

OWNER = "data-eng"  # the owner tag on every resource (docs/standards.md S7)
