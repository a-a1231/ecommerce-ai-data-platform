#!/usr/bin/env bash
# Publish dbt's manifest for the table context job (glue/metadata_context.py): `dbt parse` opens no
# connection, then one S3 copy. Beta only; run it after a dbt model or schema.yml change.
#   scripts/publish_dbt_manifest.sh        (needs the dbt virtualenv on PATH and AWS credentials)
set -euo pipefail
cd "$(dirname "$0")/.."
STAGE="${EDP_STAGE:-beta}"
[ "$STAGE" = "beta" ] || { echo "beta only (stage is $STAGE)" >&2; exit 1; }
export EDP_STAGE="$STAGE"
dbt parse --project-dir dbt --profiles-dir dbt
aws s3 cp dbt/target/manifest.json "s3://edp-${STAGE}-silver-496744632397/_metadata/dbt/manifest.json" \
  --only-show-errors
echo "published the dbt manifest for $STAGE"
