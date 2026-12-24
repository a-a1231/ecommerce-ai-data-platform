# 0005: AWS Glue for Spark (over EMR)

- **Status:** Accepted
- **Date:** 2026-12-19 (records the choice made in Project 1)

## Context
The loads are short Spark jobs, run a few times a day, on small data, by one person.

## Decision
Glue 5.0 (Spark 3.5.4), G.1X x 2 workers on every job, Flex for the nightly loads. A local Docker image pins the same versions for tests.

## Alternatives considered
- **EMR on EC2:** the usual choice for large pipelines, and the cheaper one per compute hour at steady load. Not available on this Free-plan account (`SubscriptionRequired`), and a cluster has to be sized, started and stopped.
- **EMR Serverless:** closest to Glue in use; same subscription limit.
- **Spark on the laptop:** free, but not a deployable platform.

## Consequences
- Easier: no cluster; pay per run; Glue Data Quality and the Data Catalog built in.
- Harder: 28 to 91 s of start-up on each run, little control of the Spark settings (the default of 4 shuffle partitions caused a 16 GB spill on the 20-million-order copy), and $0.44 per DPU-hour is high for steady load.
- The code is plain PySpark, so moving to EMR is mostly packaging, IAM and configuration.

## At production scale I'd
Use EMR (on EC2 with Spot task nodes, or Serverless) for the large steady pipelines, and keep Glue for small, spiky or catalog-centred jobs.

> **At production scale**
> 1. **This build:** 2 DPU per job, about 2 to 3 minutes each, about $0.41 a night.
> 2. **At 100× volume or with a team:** EMR clusters of tens of nodes, hours of work per night, Spot capacity that disappears mid-run.
> 3. **Downstream:** sizing, autoscaling, bootstrap and cluster monitoring become real work; retries must survive lost nodes; cost per stage is reviewed.
> 4. **Earlier decisions that would change:** the same 2 workers for every job; one job run per table; Flex for anything with a morning deadline.
