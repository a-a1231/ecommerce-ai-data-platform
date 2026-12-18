#!/usr/bin/env bash
# Start the local Kafka + Flink cluster with an AWS session, for the Bronze sink (beta only).
#
#   scripts/flink_up.sh              check the AWS session, create the Bronze table, start the cluster
#   scripts/flink_up.sh --no-table   same without the Athena step
#   scripts/flink_up.sh --submit sql/flink/funnel.sql    also submit that file with the SQL client
#
# Your own session (aws login) is used for the checks and the Athena step. The cluster gets a session of
# the role edp-beta-flink-local instead (assume-role, 2 h, or 1 h if refused; refused when under 50
# minutes would be left). Its 3 values reach the JobManager and the TaskManager only as environment
# variables (compose substitutes ${AWS_ACCESS_KEY_ID:-} and so on). Nothing is written to a file and
# the keys are never printed; only the expiry time is. When they expire the Iceberg sink can no longer
# commit. Run this script again (it recreates the two Flink containers with a fresh session; the job
# then restarts from its savepoint).
# Without this script, `docker compose up` still works: Kafka and the Kafka-only parts of a job run.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
compose=(docker compose -f "$root/docker/kafka/compose.yml")
table=1
submit=""
while [ $# -gt 0 ]; do
  case "$1" in
    --no-table) table=0 ;;
    --submit) shift; submit="${1:?--submit needs a file}" ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
  shift
done

stamp() { printf '[%s] %s\n' "$(date +%T)" "$*"; }

stamp "checking the AWS session"
if ! aws sts get-caller-identity --query Account --output text >/dev/null 2>&1; then
  echo "The AWS session is missing or expired. Run: aws login   (then start this again)" >&2
  exit 2
fi

if [ "$table" = 1 ]; then
  stamp "creating the Bronze table edp_beta_bronze.funnel_events if it does not exist (Athena)"
  # drop the comment lines: Athena DDL is sent as one statement
  ddl="$(grep -v '^[[:space:]]*--' "$root/sql/flink/bronze_funnel_events.sql")"
  qid="$(aws athena start-query-execution --work-group primary --query-string "$ddl" \
    --query-execution-context Database=edp_beta_bronze --query QueryExecutionId --output text)"
  for _ in $(seq 1 60); do
    state="$(aws athena get-query-execution --query-execution-id "$qid" \
      --query QueryExecution.Status.State --output text)"
    case "$state" in
      SUCCEEDED) break ;;
      FAILED|CANCELLED)
        aws athena get-query-execution --query-execution-id "$qid" \
          --query QueryExecution.Status.StateChangeReason --output text >&2
        exit 1 ;;
    esac
    sleep 2
  done
  [ "$state" = SUCCEEDED ] || { echo "Athena did not finish in 2 minutes" >&2; exit 1; }
  stamp "Bronze table ready"
fi

# The cluster does not get the keys of `aws login` (they last about 15 minutes and are the admin
# user's): it gets a session of the dedicated role edp-beta-flink-local (infra/stacks/funnel.py), which
# can only reach the one Bronze table the job writes. 2 hours if the role allows it, else 1 hour.
# The 3 values stay in this shell's environment only (never a file, never printed).
stamp "assuming the role edp-beta-flink-local (session name flink-local)"
account="$(aws sts get-caller-identity --query Account --output text)"
role_arn="arn:aws:iam::${account}:role/edp-beta-flink-local"
session=""
for seconds in 7200 3600; do
  if session="$(aws sts assume-role --role-arn "$role_arn" --role-session-name flink-local \
      --duration-seconds "$seconds" \
      --query 'Credentials.[AccessKeyId,SecretAccessKey,SessionToken,Expiration]' \
      --output text 2>/dev/null)"; then
    break
  fi
  session=""
  stamp "the role did not give a ${seconds} s session"
done
if [ -z "$session" ]; then
  echo "Could not assume $role_arn. Is it deployed (CD of the PR that adds it)? Run: aws login" >&2
  exit 2
fi
IFS=$'\t' read -r AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN expiry <<<"$session"
unset session
export AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
left="$(python3 - "$expiry" <<'PY'
import sys
from datetime import datetime, timezone
end = datetime.fromisoformat(sys.argv[1].replace("Z", "+00:00"))
print(int((end - datetime.now(timezone.utc)).total_seconds() // 60))
PY
)"
stamp "role session expires: $expiry ($left minutes left)"
if [ "$left" -lt 50 ]; then
  echo "The role session has only $left minutes left (need 50). Not starting." >&2
  exit 2
fi

stamp "starting Kafka and Flink"
"${compose[@]}" up -d --build

if [ "$table" = 1 ]; then
  stamp "waiting for the Flink cluster"
  for _ in $(seq 1 60); do
    curl -s localhost:8081/overview 2>/dev/null | grep -q '"taskmanagers":1' && break
    sleep 2
  done
  # Athena's table property write.object-storage.path stops Iceberg 1.12 (see the SQL file)
  stamp "preparing the Bronze table for Flink (sql/flink/bronze_prepare.sql)"
  "${compose[@]}" exec -T jobmanager ./bin/sql-client.sh -f /sql/bronze_prepare.sql >/dev/null
fi

if [ -n "$submit" ]; then
  name="$(basename "$submit")"
  stamp "submitting $name"
  "${compose[@]}" exec jobmanager ./bin/sql-client.sh -f "/sql/$name"
fi
stamp "done. Flink UI: http://localhost:8081"
