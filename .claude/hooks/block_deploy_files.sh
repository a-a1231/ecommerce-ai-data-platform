#!/usr/bin/env bash
# PreToolUse hook for Write and Edit: blocks writing gamma/prod deploy settings, so a file write
# cannot be used to get around the Bash rules in block_risky.sh.
# Reads the tool input JSON on stdin; exit 2 blocks the call and shows stderr to Claude.
#   - any file under config/gamma/ or config/prod/
#   - cdk.context.json when the content (written, replaced or removed) has a gamma or prod entry
# Ordinary files that merely mention gamma or prod (tests, docs) are fine.
set -uo pipefail

input="$(cat)"
path="$(printf '%s' "$input" | jq -r '.tool_input.file_path // empty' 2>/dev/null)"

if [ -z "$path" ]; then
  exit 0
fi

if printf '%s' "$path" | grep -Eiq '(^|/)config/(gamma|prod)(/|$)'; then
  echo "BLOCKED: $path holds gamma/prod deploy settings. Those change only through the CI/CD pipeline and a PR." >&2
  exit 2
fi

if [ "${path##*/}" = "cdk.context.json" ]; then
  text="$(printf '%s' "$input" | jq -r '[.tool_input.content, .tool_input.old_string, .tool_input.new_string] | map(select(. != null)) | join("\n")' 2>/dev/null)"
  # whole words only, so "products" is fine
  if printf '%s\n' "$text" | grep -Eiq '(^|[^[:alnum:]])(gamma|prod)([^[:alnum:]]|$)'; then
    echo "BLOCKED: cdk.context.json entries for gamma or prod change only through the CI/CD pipeline." >&2
    exit 2
  fi
fi

exit 0
