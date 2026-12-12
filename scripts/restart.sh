#!/usr/bin/env bash
# One-step restart after a fix.
#
#   scripts/restart.sh <stage> <what failed> [table-or-source] [--dry-run]
#
#   scripts/restart.sh beta bronze_orders            clear the failed Airflow task of that DAG
#   scripts/restart.sh beta silver_gold orders       clear silver_orders and everything after it
#   scripts/restart.sh beta silver_gold              clear every failed task of silver_gold
#   scripts/restart.sh beta bronze-load orders       start the retry state machine for that source
#   scripts/restart.sh beta silver-load orders       ... for that Silver table (outside Airflow)
#
# A Glue job name goes through the state machine edp-<stage>-glue-run (retries, one alert). A DAG id
# clears the failed Airflow task, which starts the same state machine and unblocks the tasks after it.
# --dry-run prints what would run and runs nothing. Airflow runs on the laptop, so DAGs are beta only.
set -euo pipefail

ACCOUNT=496744632397
REGION=us-east-1
CONTAINER=${AIRFLOW_CONTAINER:-airflow-airflow-1}

usage() {
  sed -n '2,12p' "$0" | sed 's/^# \{0,1\}//' >&2
  [ $# -eq 0 ] || echo "error: $*" >&2
  exit 2
}

dry=0
args=()
for a in "$@"; do
  if [ "$a" = "--dry-run" ]; then dry=1; else args+=("$a"); fi
done
[ ${#args[@]} -ge 2 ] || usage "need a stage and what failed"
stage=${args[0]}
target=${args[1]}
table=${args[2]:-}
case "$stage" in beta | gamma | prod) ;; *) usage "stage must be beta, gamma or prod, not '$stage'" ;; esac

run() {
  if [ "$dry" = 1 ]; then
    printf 'DRY RUN, would run:'
    printf ' %q' "$@"
    printf '\n'
  else
    "$@"
  fi
}

case "$target" in
  bronze-load | silver-load)
    [ -n "$table" ] || usage "$target needs the source (bronze-load) or the table (silver-load)"
    flag=--source
    [ "$target" = silver-load ] && flag=--table
    input=$(printf '{"job_name":"edp-%s-%s","arguments":{"%s":"%s","--stage":"%s"}}' \
      "$stage" "$target" "$flag" "$table" "$stage")
    machine="arn:aws:states:$REGION:$ACCOUNT:stateMachine:edp-$stage-glue-run"
    run aws stepfunctions start-execution --region "$REGION" --state-machine-arn "$machine" \
      --name "restart-$(date -u +%Y%m%dT%H%M%S)" --input "$input" \
      --query executionArn --output text
    [ "$dry" = 1 ] || echo "Watch it: Step Functions console -> edp-$stage-glue-run -> newest execution." >&2
    ;;
  *)
    [ "$stage" = beta ] || usage "Airflow runs on the laptop (beta only); for $stage use: $0 $stage bronze-load|silver-load <name>"
    case "$target" in
      silver_gold) task=${table:+^silver_$table\$} ;;
      bronze_*) task="^load_to_bronze\$" ;;
      *) task=${table:+^$table\$} ;;
    esac
    run docker exec "$CONTAINER" airflow tasks clear "$target" \
      --task-regex "${task:-.*}" --only-failed --downstream --yes --start-date 2020-01-01
    [ "$dry" = 1 ] || echo "Cleared. Watch it in Airflow: http://localhost:8080/dags/$target" >&2
    ;;
esac
