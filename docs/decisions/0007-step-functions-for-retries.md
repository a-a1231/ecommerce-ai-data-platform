# 0007: Step Functions owns the retries of Glue loads (not Airflow)

- **Status:** Accepted
- **Date:** 2026-12-19 (records the choice made in Platform 4)

## Context
A load can fail for a passing reason (lost capacity, throttling) or a real one (bad data, missing permission). Retrying the second kind wastes money and hides the problem. Airflow runs on a laptop.

## Decision
Every nightly Glue load goes through the state machine `edp-<stage>-glue-run`: a Lambda classifies the failure (`docs/failure-types.md`), transient ones are retried 3 times after 2, 4 and 8 minutes, a late file is rechecked every 15 minutes for 2 hours, anything else sends one `[HIGH]` email. Airflow's tasks have 0 retries and only wait for the execution.

## Alternatives considered
- **Airflow retries:** simple, but it retries every failure the same way, and it stops when the laptop sleeps.
- **Glue job retries:** no classification, no wait between tries.

## Consequences
- Easier: one place for retry rules; the retry survives Airflow stopping; measured failure to green 5 min 14 s with no person (`docs/numbers/p4-recovery.md`).
- Harder: two places to read a run (Airflow and Step Functions); a waiting task holds an Airflow worker slot, because the deferrable operator cannot use the laptop's `aws login` session.

## At production scale I'd
Keep failure classification close to the compute, use MWAA with deferrable operators so waiting is free, and send permanent failures to a pager with a runbook link.

> **At production scale**
> 1. **This build:** Airflow in Docker, one DAG owner, SNS email.
> 2. **At 100× volume or with a team:** MWAA shared by several teams, paging and tickets with severities.
> 3. **Downstream:** many more failures per week, so alert grouping and error budgets matter; retry storms need limits shared across pipelines.
> 4. **Earlier decisions that would change:** email as the only channel; non-deferrable waits; no automatic ticket.
