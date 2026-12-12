# infra: the CDK app (Python)

One app, three stacks per stage, nine in all. Account `496744632397`, region `us-east-1`. Names are
`edp-<stage>-<component>`, so the stage is visible in every stack name (the deploy hook relies on it).

| Stack | Holds |
|---|---|
| `edp-<stage>-ingestion` | Landing bucket (30-day lifecycle from `config/s3/landing-lifecycle.json`), the DynamoDB-stream to landing Lambda and its role, and (beta only) the 4 event source mappings |
| `edp-<stage>-lakehouse` | Bronze bucket, Glue database `edp_<stage>_bronze`, Glue job `edp-<stage>-bronze-load` (Glue 5.0) and its role, and the uploads of `config/sources/*.json` and `glue/bronze_load.py`. Silver (all new, nothing to import): bucket `edp-<stage>-silver-<account>` (TLS only), database `edp_<stage>_silver`, role `edp-<stage>-silver-role`, job `edp-<stage>-silver-load`, and the uploads of `glue/silver_load.py` and `config/silver/*.json`. Gold (all new, nothing to import): bucket `edp-<stage>-gold-<account>` (TLS only) and database `edp_<stage>_gold`, and the Athena workgroup `edp-<stage>-dbt` (results in the Gold bucket under `_athena/`, workgroup settings enforced, 1 GB scan limit per query, managed query results off; the `primary` workgroup cannot be used because its managed results clash with dbt-athena's result location). No job or role: dbt runs from the laptop with the user's own login for now |
| `edp-<stage>-orchestration` | SNS topic `edp-<stage>-alerts`, and an EventBridge rule `edp-<stage>-load-failed` that publishes to it when the Bronze or Silver job ends `FAILED` or `TIMEOUT` |

The account-level stack (GitHub OIDC role and deny policy) comes in a later step. There is a TODO in `app.py`.

```bash
.venv/bin/pip install -e ".[infra]"
cd infra
PATH="$PWD/../.venv/bin:$PATH" cdk ls --no-notices                 # the 9 stacks
PATH="$PWD/../.venv/bin:$PATH" cdk synth --quiet --no-notices      # local only: needs no AWS credentials
```

Deploys: beta from the laptop. Gamma and prod only through the GitHub Actions pipeline.

## What is not in CDK, and why
| Not in CDK | Why |
|---|---|
| RDS PostgreSQL and MySQL | Billed by the hour and stopped after use (`generator/setup_sources.py`). A stack update must never be able to replace a database. |
| DynamoDB tables | They are the application's source data, not platform. Created by `generator/setup_sources.py`. The stacks only reference their stream ARNs (`stages.py`). |
| DMS | Billed by the hour, started and stopped around loads. Endpoints hold database passwords. Task mappings live in `config/dms/`. The role `edp-beta-dms-s3-role` was created by hand. |
| SSM parameters (`/edp/<stage>/...`) | They are `SecureString`, which CloudFormation cannot create, and putting values in a template would put secrets in git. |
| ECR (`edp-spark`) | The repository holds images pushed by the pipeline. Created once by hand. |

## Beta already exists: the next step is an import
Nothing here has been deployed or imported. The beta stage is written to match the live resources
(read on 2026-12-08), so `cdk import` can adopt them. Every imported resource is `RETAIN`.
Role permissions are inline inside each Role, never separate `AWS::IAM::Policy` resources, because
those cannot be imported.

### Order
1. `cdk bootstrap aws://496744632397/us-east-1`. One time, account-wide (it covers every stage). It creates the `CDKToolkit` stack: a staging bucket, an ECR repo and IAM roles. The Lambda code and the two uploads are assets, so a deploy needs it.
2. `cdk import edp-beta-ingestion`
3. `cdk import edp-beta-lakehouse`
4. `cdk deploy edp-beta-ingestion edp-beta-lakehouse edp-beta-orchestration` (beta only). This creates the new resources, and updates tags and Lambda code on the imported ones.

`edp-beta-orchestration` has nothing to import: all its resources are new, so it is only deployed in step 4.
Run `cdk diff <stack>` before steps 2 to 4 and check that only the changes listed below appear.

### Import list (identifier CDK will ask for)
**`edp-beta-ingestion`** (7 resources)
| Resource | Physical name or id |
|---|---|
| S3 bucket (landing) | `edp-beta-landing-496744632397` |
| IAM role | `edp-beta-ddb-stream-lambda-role` |
| Lambda function | `edp-beta-ddb-stream-to-landing` |
| Event source mapping, carts | `2c7da49a-6d27-499f-9600-8de3bb10aae9` |
| Event source mapping, order-status | `988e252e-900c-42ef-9067-f65ac1ec12f6` |
| Event source mapping, sessions | `1e8c8b6e-3632-49f5-a4b3-b9ebe645f6b5` |
| Event source mapping, wishlists | `6743d0be-4a12-4b3c-b6cc-c9dc799f8318` |

**`edp-beta-lakehouse`** (4 resources)
| Resource | Physical name or id |
|---|---|
| S3 bucket (Bronze) | `edp-beta-bronze-496744632397` |
| Glue database | `edp_beta_bronze` (catalog id `496744632397`) |
| IAM role | `edp-beta-glue-role` |
| Glue job | `edp-beta-bronze-load` |

**New in step 4, not imported**
- `edp-beta-lakehouse`: the two `BucketDeployment` uploads and their helper (a Lambda, its role and a layer).
- `edp-beta-orchestration`: SNS topic `edp-beta-alerts`, its topic policy and the rule `edp-beta-load-failed`.

**Stays outside CDK:** `edp-beta-dms-s3-role`, the 4 DynamoDB tables, the 3 SSM parameters and the ECR repo `edp-spark`.

### What step 4 will change on the imported resources
- Tags: `component` is added to both roles, the Glue job and the 4 mappings (they have none today). The Glue database cannot be tagged by CloudFormation, so it keeps its existing tags.
- The Lambda code is replaced by the CDK asset of `lambdas/` (same source).
- The upload overwrites `_jobs/glue/bronze_load.py` and the 9 files in `_jobs/config/sources/` with the repo's versions. Merge the code you want live first. Nothing else under those prefixes is deleted (`prune=False`).

## Follow-up: two broad managed policies
To match beta for the import, the roles keep the managed policies they have today. Both are broader than least privilege:
- `AWSLambdaDynamoDBExecutionRole` (Lambda role): stream read and CloudWatch Logs actions on `Resource: "*"`.
- `AWSGlueServiceRole` (Glue role): Glue, EC2 network and Logs actions on `*`, plus S3 access to buckets named `aws-glue-*`.

They are attached by ARN, so they are not statements in our templates and `tests/test_infra.py` does not see a wildcard. After the import, replace them with inline statements limited to the 4 stream ARNs, the function's log group, the Glue database and the job's log groups. Check which actions really need `*` first, and say why for each.

## Things to know
- **Bucket names have the account id** (`edp-<stage>-landing-<account>`) because bucket names are global. `docs/design.md` and `CLAUDE.md` still show `edp-<stage>-landing`.
- **Stream ARNs are in `stages.py`**, because the tables are outside CDK and synth must work without AWS access. If a stream is turned off and on, its ARN changes: update the file.
- **Gamma and prod** synthesize the same stacks. They have no source tables yet, so no event source mappings.
- **Failure alert:** an EventBridge rule on the Glue state change, not a CloudWatch metric alarm. A metric alarm would need `--enable-metrics` on the job and would miss scripts that crash before Spark starts. The topic has no subscription yet: add an email later.

## Promotion pipeline (`.github/workflows/cd.yml`)
Push to `main` (or a manual run) synthesizes once, then deploys that same `cdk.out` to beta, then gamma, then prod, each through the `edp-github-deploy` OIDC role.
- **beta:** deploy the 3 stacks, then `scripts/stage_check.py --stage beta` (run the Bronze job for `orders`, then `count(*) > 0` through Athena).
- **gamma:** deploy, copy beta's `orders` landing files to `edp-gamma-landing-<account>` (same keys), then the stage check for Bronze and then Silver (`--layer silver`); both write their data quality results to the step summary.
- **prod:** deploy the 3 stacks only. GitHub's plan does not allow required reviewers on this private repo, so prod runs **only from a manual run** (Actions > cd > Run workflow). A push to `main` stops at gamma.
- **Rollback:** run `cd` by hand with `ref` set to an older commit. It must already be on `main`, or the synth job fails.
- **Environments** `beta`, `gamma`, `prod` accept deployments from `main` only. The OIDC trust matches the environment name, so without this a feature branch run by hand could use the role.
- The role's permissions for the stage check live in `stacks/account.py`. Deploying them is a manual step: `cdk deploy edp-account`.
- The first pipeline run needs beta imported (see above), or `cdk deploy edp-beta-*` fails because the buckets exist.

## Reader access (Lake Formation, hybrid mode)

Three roles per stage, assumable by `akshay-admin` only: `edp-<stage>-engineer` (Bronze, Silver, Gold),
`-analyst` (Silver, Gold), `-bi` (Gold). They have Athena and Glue catalog read and no S3 permissions:
Lake Formation hands Athena the data access for what is granted (SELECT and DESCRIBE on every table
of the database, including tables dbt adds later). The three data locations are registered with
hybrid access and only these roles are opted in, so Glue jobs, dbt, CD and the stage check keep using
IAM as before. The code is in `stacks/access.py` (stage stacks) and `stacks/account.py` (the data
lake administrators and the opt-in role).

Deploy by hand, in this order (CD does not deploy `edp-account`):

1. `cd infra && cdk deploy edp-account` (adds the administrators `akshay-admin`, the CDK
   CloudFormation execution role and `edp-lf-optin`; keeps the IAM_ALLOWED_PRINCIPALS defaults).
2. `cdk deploy edp-beta-lakehouse` (roles, location registration, grants, opt-ins).
3. gamma and prod get the same through CD, but only after step 1 (CloudFormation grants as a data
   lake administrator).

Check: assume `edp-beta-analyst` and run `select count(*) from edp_beta_gold.fact_orders` (works) and
`... from edp_beta_bronze.orders` (denied).
