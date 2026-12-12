#!/usr/bin/env bash
# Blue-green build of Gold (beta from the laptop or Airflow; gamma and prod through the pipeline).
# Builds every model into the colour that is not live and runs all tests there. Only if dbt exits 0
# are the views in edp_<stage>_gold repointed; on a failure they stay on the old colour.
# Usage: dbt/gold_build.sh [extra dbt build args, e.g. --select ...]
# Env: DBT (default dbt), PY (default python3), EDP_STAGE (default beta), DBT_TARGET_PATH,
#      EXTRA_VARS (more dbt vars as YAML pairs, e.g. EXTRA_VARS='gold_fail_probe: true').
# Extra vars go through EXTRA_VARS, not a second --vars: dbt keeps only the last --vars, which
# would drop gold_colour.
set -uo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
DBT="${DBT:-dbt}"
PY="${PY:-python3}"

live="$("$PY" "$here/gold_colour.py" live)" || exit 1
next="$("$PY" "$here/gold_colour.py" next)" || exit 1
echo "gold colour: live=$live, building into $next"

"$DBT" build --project-dir "$here" --profiles-dir "$here" --vars "{gold_colour: $next${EXTRA_VARS:+, $EXTRA_VARS}}" "$@"
rc=$?
if [ "$rc" -ne 0 ]; then
  echo "gold build FAILED (exit $rc): views stay on $live"
  exit "$rc"
fi

# run-operation writes its own run_results.json; keep the build's for the DQ alerts
DBT_TARGET_PATH="${DBT_TARGET_PATH:-$here/target}_switch" \
  "$DBT" run-operation switch_gold_views --project-dir "$here" --profiles-dir "$here" \
  --vars "{gold_colour: $next}" --args "{colour: $next}"
rc=$?
[ "$rc" -eq 0 ] && echo "gold colour: now live=$next" || echo "gold switch FAILED (exit $rc)"
exit "$rc"
