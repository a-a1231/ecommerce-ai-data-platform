# 0001: One AWS account, stages separated by naming and tags

- **Status:** Accepted
- **Date:** 2026-12-03

## Context
The platform needs three stages: beta (engineers try changes), gamma (prod-like final check) and prod. The usual practice is one AWS account per stage, grouped under AWS Organizations. This project runs on the AWS Free plan, where creating an Organization or a Control Tower landing zone upgrades the account to the Paid plan and ends the credits.

## Decision
All three stages live in one AWS account, in `us-east-1`.
- Every resource name follows `edp-<stage>-<component>`, for example `edp-beta-ingest`.
- Every resource carries the tags `project=edp`, `stage=<beta|gamma|prod>` and `component=<name>`.
- Beta is deployed from a laptop. Gamma and prod are deployed only by the CI/CD pipeline.

## Alternatives considered
- **One account per stage under AWS Organizations:** the standard, but it ends the Free plan.
- **One account, no stage separation:** simplest, but a change could not be tried safely before prod.

## Consequences
- A mistake in beta can reach gamma or prod resources, because there is no account boundary. Mitigations: IAM roles scoped to each stage's name prefix, a laptop guardrail that blocks gamma and prod commands, and gamma/prod deploys only through CI/CD.
- Cost per stage is tracked with the `stage` tag instead of separate account bills.
- Moving to one account per stage later means changing the deploy targets, not the code.
