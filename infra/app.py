"""The CDK app: three stacks per stage (beta, gamma, prod), plus one account-level stack.

    cd infra && cdk ls            # the 10 stacks, plus edp-beta-search (beta only, see below)
    cd infra && cdk synth         # local only, needs no AWS credentials

Deploys: beta from the laptop, gamma and prod only through the GitHub Actions pipeline.

The search stack (edp-beta-search, one OpenSearch domain billed by the hour) is separate on purpose:
CD's deploy lists name only the three stacks per stage, so it is neither created nor re-created by
a merge. It is created by the deploy-search workflow and deleted by the destroy-search workflow
(.github/workflows/).
"""

from __future__ import annotations

import aws_cdk as cdk

from stacks.account import AccountStack
from stacks.ingestion import IngestionStack
from stacks.lakehouse import LakehouseStack
from stacks.orchestration import OrchestrationStack
from stacks.search import SearchStack
from stages import ACCOUNT, OWNER, REGION, STAGES

STACKS = (
    ("ingestion", IngestionStack),
    ("lakehouse", LakehouseStack),
    ("orchestration", OrchestrationStack),
)


def build_app(outdir: str | None = None) -> cdk.App:
    app = cdk.App(outdir=outdir)
    for stage in STAGES:
        env = cdk.Environment(account=stage.account, region=stage.region)
        for name, stack_class in STACKS:
            stack = stack_class(
                app,
                stage.resource(name),  # edp-<stage>-<name>: the stage is visible in the stack name
                stage=stage,
                env=env,
                description=f"edp {stage.name} {name}",
            )
            cdk.Tags.of(stack).add("project", "edp")
            cdk.Tags.of(stack).add("stage", stage.name)
            cdk.Tags.of(stack).add("owner", OWNER)
        if stage.search:
            search = SearchStack(
                app,
                stage.search_domain,
                stage=stage,
                env=env,
                description=f"edp {stage.name} search: one OpenSearch domain (billed by the hour)",
            )
            cdk.Tags.of(search).add("project", "edp")
            cdk.Tags.of(search).add("stage", stage.name)
            cdk.Tags.of(search).add("owner", OWNER)
    # Account level: deployed once, not per stage (GitHub OIDC role + deny policy).
    account = AccountStack(
        app,
        "edp-account",
        env=cdk.Environment(account=ACCOUNT, region=REGION),
        description="edp account level: GitHub OIDC deploy role and the deny policy",
        termination_protection=True,
    )
    cdk.Tags.of(account).add("project", "edp")
    cdk.Tags.of(account).add("stage", "account")
    cdk.Tags.of(account).add("owner", OWNER)
    return app


if __name__ == "__main__":
    build_app().synth()
