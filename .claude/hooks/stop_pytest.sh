#!/usr/bin/env bash
# Stop hook: run pytest -q; exit 2 (keep working) if tests fail.
# Exit code 5 means "no tests collected" (empty repo), which is not a failure.
set -uo pipefail

input="$(cat)"
active="$(printf '%s' "$input" | jq -r '.stop_hook_active // false' 2>/dev/null)"

if [ "$active" = "true" ]; then
  exit 0
fi

cd "${CLAUDE_PROJECT_DIR:-.}" || exit 0

if [ -x .venv/bin/python ]; then
  out="$(.venv/bin/python -m pytest -q 2>&1)"
else
  out="$(pytest -q 2>&1)"
fi
status=$?

if [ $status -ne 0 ] && [ $status -ne 5 ]; then
  echo "pytest -q failed; fix the tests before finishing:" >&2
  printf '%s\n' "$out" | tail -n 40 >&2
  exit 2
fi

exit 0
