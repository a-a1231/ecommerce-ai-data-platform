# Reader access with Lake Formation (decision A): CLI proof, CDK moves to Day 8

Goal: engineer reads Bronze, Silver and Gold; analyst Silver and Gold; BI Gold only, without changing how
the Glue jobs, dbt, CD and the stage check reach the data (Lake Formation hybrid mode).

## What was proved (by CLI on beta, then undone)

A temporary role, assumable by `akshay-admin`, with Athena and Glue catalog read and **no S3 permissions**.
The Gold bucket was registered in hybrid mode, the role opted in for `edp_beta_gold`, and granted `SELECT`
and `DESCRIBE` on `fact_orders` only (plus `DESCRIBE` on the database). Run as that role:

| Query | Result |
|---|---|
| `count(*)` on `edp_beta_gold.fact_orders` (granted) | **11,049 rows** |
| `count(*)` on `edp_beta_gold.fact_payments` (not granted) | hidden: `TABLE_NOT_FOUND` |
| `count(*)` on `edp_beta_bronze.orders` (not opted in, no S3 access) | **denied**: `s3:GetObject` not authorized |

At the same time `akshay-admin` (not opted in) kept reading everything through IAM: Gold `fact_payments`
11,444 rows, Bronze `orders` 21,701 rows. So hybrid mode does what was wanted: only opted-in roles are
under Lake Formation, and the existing paths are unchanged. The role, grants, opt-ins and registration
were deleted afterwards.

## Why there is no CDK proof yet

The CDK version (3 roles per stage, locations, grants, opt-ins) was merged and deployed to beta by CD four
times (#33, #34, #35 and the reruns) and never completed:

1. Missing Glue read on the opt-in role (`Insufficient Glue permissions to access database`): fixed in #34.
2. Roles, grants and registrations were RETAIN, so a rolled-back deploy left orphans and the next create
   failed with `AlreadyExists`: fixed in #35 (DESTROY).
3. After that, the opt-in custom resources failed with `Database edp_beta_silver not found` and
   `Updating opt-in failed due to concurrent modifications`: the opt-in calls run in parallel, and run
   before the databases are visible to Lake Formation.

Each failure rolled the stack back. Per the plan we did not debug further: #33, #34 and #35 are reverted in
one PR so CD is green again, and the CDK version moves to **Day 8**. Notes for Day 8: run the opt-ins one
after another (a dependency chain, or one custom resource per role), make each depend on its database and
its grant, and retry on `concurrent modifications`.

## State after the revert

- Beta: no reader roles, no Lake Formation grants for them, no opt-ins, no registered locations.
  The Glue jobs, dbt and the stage check use IAM as before (`akshay-admin` counts: Bronze `orders` 21,701,
  Silver `orders` 11,049, Gold `fact_orders` 11,049).
- `edp-account` was deployed by hand during this work and still holds the Lake Formation settings (data
  lake administrators `akshay-admin`, the CDK execution role, `edp-lf-optin`) and the `edp-lf-optin` role.
  The code for them is reverted, so the live stack has drifted from the code. Day 8 either brings the code
  back or removes them with a manual `cdk deploy edp-account`.
- `akshay-admin` is a data lake administrator (added for the CLI proof and by the account deploy).
