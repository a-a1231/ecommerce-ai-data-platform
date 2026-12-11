#!/usr/bin/env bash
# Keeps short-lived AWS credentials fresh for the local Airflow containers (beta only).
# Calls `aws configure export-credentials`; holds no secrets itself.
# Writes airflow/.env (read by compose at container start) and airflow/.env.aws-credentials
# (a shared-credentials file mounted into the containers, re-read by the AWS SDK on each new session).
# Both files are gitignored. Usage: scripts/airflow_credentials.sh [--once]   (default: loop every 240 s)
set -euo pipefail
dir="$(cd "$(dirname "$0")/../airflow" && pwd)"
profile_args=()
[ -n "${AWS_PROFILE:-}" ] && profile_args=(--profile "$AWS_PROFILE")

refresh() {
  umask 077
  local env_out creds_out
  env_out="$(aws configure export-credentials --format env-no-export ${profile_args[@]+"${profile_args[@]}"})"
  creds_out="$(aws configure export-credentials --format process ${profile_args[@]+"${profile_args[@]}"} |
    python3 -c 'import json,sys; c=json.load(sys.stdin); print("[default]"); print("aws_access_key_id = "+c["AccessKeyId"]); print("aws_secret_access_key = "+c["SecretAccessKey"]); print("aws_session_token = "+c.get("SessionToken",""))')"
  printf '%s\n' "$env_out" > "$dir/.env.tmp" && mv "$dir/.env.tmp" "$dir/.env"
  # written in place (same inode) so the single-file bind mount keeps seeing updates
  printf '%s\n' "$creds_out" > "$dir/.env.aws-credentials"
}

refresh
[ "${1:-}" = "--once" ] && exit 0
while sleep 240; do refresh || echo "credential refresh failed" >&2; done
