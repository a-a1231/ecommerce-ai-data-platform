# Restart beta after the teardown

On 20 Dec 2026 everything that bills while idle was removed. The data (S3), the Glue databases, tables and jobs, the Athena workgroups, the IAM roles, the CDK stacks and the DynamoDB tables are all still there. Nothing has to be rebuilt to run a job.

What is gone: the two RDS instances (no final snapshot; the generator recreates the data), DMS, the search domain, the SageMaker online store, and two alarms (`dq-warning`, `medium-dms-cdc-latency`).

## 1. Sign in

```bash
aws login
export AWS_REGION=us-east-1 AWS_PAGER=""
aws sts get-caller-identity
```

## 2. Sources: pick one

### A. Skip the databases (free; enough for adding a source or running a job)
Put files straight into landing. The DynamoDB tables still exist and their streams still reach landing.

```bash
.venv/bin/python -m generator --shipments --write --day 0     # one file in s3://edp-beta-landing-<account>/files/shipping/shipments/
```

### B. Recreate the RDS sources (billed by the hour until you delete them)
The parameter groups (CDC settings), security groups and SSM passwords are still there. The laptop tools need a public address, so this also bills one public IPv4 address per database. Put your current IP in both security groups first (port 5432 and 3306), and remove the old entries.

```bash
pw() { aws ssm get-parameter --name "/edp/beta/$1/admin-password" --with-decryption --query Parameter.Value --output text; }
aws rds create-db-instance --db-instance-identifier edp-beta-postgres --engine postgres --engine-version 17.9 \
  --db-instance-class db.t4g.micro --allocated-storage 20 --storage-type gp2 --backup-retention-period 1 \
  --master-username postgres --master-user-password "$(pw postgres)" \
  --db-parameter-group-name edp-beta-pg17-cdc --vpc-security-group-ids sg-04444400d81d9b71a \
  --publicly-accessible --tags Key=project,Value=edp Key=stage,Value=beta Key=component,Value=postgres \
  --query DBInstance.DBInstanceStatus
aws rds create-db-instance --db-instance-identifier edp-beta-mysql --engine mysql --engine-version 8.4.11 \
  --db-instance-class db.t4g.micro --allocated-storage 20 --storage-type gp2 --backup-retention-period 1 \
  --master-username admin --master-user-password "$(pw mysql)" \
  --db-parameter-group-name edp-beta-mysql-cdc --vpc-security-group-ids sg-0d9c27ac873ca021a \
  --publicly-accessible --tags Key=project,Value=edp Key=stage,Value=beta Key=component,Value=mysql \
  --query DBInstance.DBInstanceStatus
.venv/bin/python -m generator.setup_sources        # waits, creates databases and tables
.venv/bin/python -m generator --write --day 0      # then day 1, 2, ... in order
.venv/bin/python -m generator.count_sources
```

`--write` also writes the same day into DynamoDB. `setup_sources` warns that point-in-time recovery is off on the DynamoDB tables; that is on purpose.

Moving the RDS changes to landing needs DMS (instance `edp-beta-dms`, tasks `edp-beta-dms-postgres` and `edp-beta-dms-mysql`). It was made by hand and there is no script for it ([ADR 0004](decisions/0004-dms-over-debezium.md)). For a small test, skip DMS and use A.

## 3. Airflow: start with every DAG paused

```bash
cd airflow && docker compose up -d --force-recreate && cd ..   # a new container: every DAG starts paused
docker exec airflow-airflow-1 airflow dags list
```

Unpause only what you need; unpausing a scheduled DAG starts one run at once. **Keep `bronze_order_status` paused:** it runs a Glue job every 15 minutes (about $2 a day, **estimate**). Trigger it by hand when you want it. Without `--force-recreate`, an old container keeps the DAGs that were unpaused and runs them as it starts.

When you are done: `cd airflow && docker compose down`.

## 4. Add a source by config (the shipments example)

1. Add `config/sources/<name>.json` (copy [shipments.json](../config/sources/shipments.json): keys, landing path, format, checks).
2. PR, merge. CD uploads the config; no code change. Airflow shows a `bronze_<name>` DAG (mounted from `config/sources`).
3. Land a file, then load it (step 5).

## 5. Run Bronze, Silver, dbt

```bash
scripts/restart.sh beta bronze-load shipments        # one Bronze load through the retry state machine, no Airflow needed
docker exec airflow-airflow-1 airflow dags unpause silver_gold
docker exec airflow-airflow-1 airflow dags trigger silver_gold   # Silver loads, dbt build, masked views; 25 to 35 minutes
```

The nightly chain costs about $0.41 ([cost.md](cost.md)). `silver_gold` also tries to reload the search index and logs "no domain" when there is none.

## 6. The agent and the eval gate

```bash
.venv/bin/python -m agent.ask "What was net revenue on 3 October 2026?"
.venv/bin/python eval/score.py                       # the whole answer key: about $0.55
```

Both use Nova and Athena only, per use. The CI job `eval-gate` runs on a PR that changes the agent, about $0.65 per run.

## 7. Kafka and Flink (local, free; the funnel writes to DynamoDB per request)

```bash
scripts/flink_up.sh --submit sql/flink/funnel.sql
.venv/bin/python scripts/lambda_forwarder.py &
.venv/bin/python -m generator --kafka --live --day 0 --start-time 19:00 --minutes 6
docker compose -f docker/kafka/compose.yml down      # when done
kill %1                                              # the forwarder
```

## 8. Search domain: create and delete in the same session

```bash
gh workflow run deploy-search.yml -f confirm=edp-beta-search     # about 17 minutes
.venv/bin/python scripts/search_index.py create
.venv/bin/python scripts/search_index.py load
gh workflow run destroy-search.yml -f confirm=edp-beta-search    # the same day
aws opensearch list-domain-names                                  # must be empty afterwards
```

## 9. What costs money, and how to stop it

| Thing | Cost while it exists | Stop it |
|---|---|---|
| RDS db.t4g.micro (each) | about $0.016 an hour, plus storage even when stopped; restarts itself after 7 days | `aws rds delete-db-instance --db-instance-identifier <id> --skip-final-snapshot --delete-automated-backups` |
| Public IPv4 address (public RDS) | $0.005 an hour each | delete the instance |
| DMS replication instance | about $0.036 an hour | delete it |
| OpenSearch domain | about $0.04 an hour | `destroy-search` |
| Glue, Athena, Bedrock | per run only | do not run; pause the DAGs |
| S3 (kept data, about 7 GB) | about $0.16 a month | this is the price of keeping beta usable |
| ECR (one image, about 460 MB) | under $0.05 a month | rebuildable from `docker/spark/Dockerfile` |

Alerts: an AWS Budget `edp-monthly-1usd` (email at 50% and 100% of $1 actual, and 100% forecast) and daily Cost Anomaly Detection email. Both are free.

Check after any session:

```bash
aws rds describe-db-instances --query 'DBInstances[].DBInstanceIdentifier' --output text
aws dms describe-replication-instances --query 'ReplicationInstances[].ReplicationInstanceIdentifier' --output text
aws opensearch list-domain-names
```
