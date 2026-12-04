# 0002: No long-lived access keys

- **Status:** Accepted
- **Date:** 2026-12-03

## Context
Code and tools need AWS credentials from two places: the engineer's laptop and the CI/CD pipeline. An IAM access key never expires, so one that leaks (for example in a commit) works for anyone until someone notices and deletes it.

## Decision
- **Laptop:** `aws login` with the IAM user `akshay-admin` (MFA on). The AWS CLI gets temporary credentials from the console sign-in and refreshes them automatically. Settings live in `~/.aws/`, outside the repo.
- **CI/CD:** GitHub Actions assumes an IAM role through OpenID Connect (OIDC). AWS issues short-lived credentials per run; no secret is stored in GitHub.
- The root user is never used for daily work or the CLI.

## Alternatives considered
- **IAM access keys on the laptop and as GitHub secrets:** the classic setup, rejected because the keys never expire.
- **IAM Identity Center (`aws sso login`):** the usual company choice, rejected because it needs AWS Organizations, which ends the Free plan (see 0001).

## Consequences
- Nothing in the repo or in GitHub settings can leak a working AWS key.
- The CLI session expires and needs `aws login` again; that is a few seconds a day.
- The OIDC role must be scoped tightly, because anyone who can run the workflow can use it.
