"""The CDK app: three stacks per stage (beta, gamma, prod).

    cd infra && cdk ls            # the 9 stacks
    cd infra && cdk synth         # local only, needs no AWS credentials

Deploys: beta from the laptop, gamma and prod only through the GitHub Actions pipeline.
"""

from __future__ import annotations

import aws_cdk as cdk

from stacks.ingestion import IngestionStack
from stacks.lakehouse import LakehouseStack
from stacks.orchestration import OrchestrationStack
from stages import STAGES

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
    # TODO: account-level stack (GitHub OIDC role + deny policy). Later step, not stage-specific.
    return app


if __name__ == "__main__":
    build_app().synth()
