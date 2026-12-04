#!/usr/bin/env bash
# PreToolUse hook for Bash: blocks gamma/prod deploys, Free-plan killers and git commit/push on main.
# Reads the tool input JSON on stdin; exit 2 blocks the call and shows stderr to Claude.
set -uo pipefail

input="$(cat)"
cmd="$(printf '%s' "$input" | jq -r '.tool_input.command // empty' 2>/dev/null)"

if [ -z "$cmd" ]; then
  exit 0
fi

# 1. Environments: only beta is deployed from a laptop. Gamma and prod deploy only through CI/CD.
ENV_PATTERN='(-t|--target)[ =](gamma|prod)|--profile[ =](gamma|prod)|env=(gamma|prod)|[-_](gamma|prod)([-_[:space:]]|$)'
if printf '%s' "$cmd" | grep -Eiq -- "$ENV_PATTERN"; then
  echo "BLOCKED: this command targets gamma or prod. Use beta; gamma and prod deploy only through CI/CD." >&2
  exit 2
fi

# 2. Free plan: these upgrade the account to the Paid plan or buy something.
if printf '%s' "$cmd" | grep -Eiq 'aws[[:space:]]+(organizations|controltower|marketplace)'; then
  echo "BLOCKED: AWS Organizations, Control Tower and Marketplace are on the never-do list." >&2
  exit 2
fi

# 3. Git: never commit or push while on main.
if printf '%s' "$cmd" | grep -Eq '(^|[;&|[:space:]])git[[:space:]]+(commit|push)([[:space:]]|$)'; then
  branch="$(git rev-parse --abbrev-ref HEAD 2>/dev/null || true)"
  if [ "$branch" = "main" ]; then
    echo "BLOCKED: git commit/push while on main. Work on dev and merge by PR." >&2
    exit 2
  fi
fi

exit 0
