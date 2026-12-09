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
#    Only real targets are blocked, not text that merely mentions gamma or prod (a test file
#    written with a heredoc, a table called "products"). So: join backslash-continued lines,
#    drop heredoc bodies (the line that opens the heredoc stays, it is part of the command),
#    then match whole tokens:
#      - cdk deploy|destroy with a stack name containing -gamma- or -prod-, or ending -gamma/-prod
#      - --profile gamma|prod, -t/--target gamma|prod, stage=gamma|prod, env=gamma|prod
scan="$(printf '%s' "$cmd" | perl -0pe '
  s/\\\n/ /g;
  s/(?<!<)(<<-?[ \t]*([\x27"]?)(\w+)\2[^\n]*)\n(?:.*?\n)?[ \t]*\3[ \t]*(?=\n|\z)/$1/gs;
' 2>/dev/null)"
if [ -z "$scan" ]; then
  scan="$cmd"  # perl missing or failed: scan the whole text (stricter, never looser)
fi

QUOTE=$'[\'"]?'
BEFORE=$'(^|[[:space:];&|(\'"])'
AFTER=$'($|[[:space:];&|)\'"])'
STAGE='(gamma|prod)'
CDK_TOKEN=$'[^[:space:]\'";&|]*-(gamma|prod)(-[^[:space:]\'";&|]*)?'
ENV_PATTERNS=(
  "(^|[[:space:];&|(])cdk[[:space:]]+(deploy|destroy)([[:space:]][^;&|]*)?[[:space:]'\"]${CDK_TOKEN}${AFTER}"
  "${BEFORE}--profile([[:space:]]+|=)${QUOTE}${STAGE}${AFTER}"
  "${BEFORE}(-t|--target)([[:space:]]+|=)${QUOTE}${STAGE}${AFTER}"
  "${BEFORE}(stage|env)=${QUOTE}${STAGE}${AFTER}"
)
for pattern in "${ENV_PATTERNS[@]}"; do
  if printf '%s\n' "$scan" | grep -Eiq -- "$pattern"; then
    echo "BLOCKED: this command targets gamma or prod. Use beta; gamma and prod deploy only through CI/CD." >&2
    exit 2
  fi
done

# 2. Free plan: these upgrade the account to the Paid plan or buy something.
#    Same idea as section 1: look only at the command itself (heredoc bodies already dropped in
#    $scan), and only where `aws` is the command being run: at the start of a line or after
#    ; & | ( ` or a quote, optionally behind sudo/time/exec/command/nohup/env. Prose such as a
#    description saying "AWS Marketplace" or a policy file naming aws-marketplace:Subscribe is fine.
#    The Marketplace CLI services are marketplace-catalog, marketplace-entitlement, marketplace-agreement,
#    marketplacecommerceanalytics, meteringmarketplace ...: a bare "AWS Marketplace" is only text.
AWS_CMD=$'(^|[;&|(`\'"])[[:space:]]*((sudo|time|exec|command|nohup|env)[[:space:]]+)?aws[[:space:]]+'
if printf '%s\n' "$scan" | grep -Eiq -- "${AWS_CMD}(organizations|controltower|marketplace[a-z-]+|meteringmarketplace)"; then
  echo "BLOCKED: AWS Organizations, Control Tower and Marketplace are on the never-do list." >&2
  exit 2
fi

# 3. Git: never commit or push while on main.
if printf '%s' "$cmd" | grep -Eq '(^|[;&|[:space:]])git[[:space:]]+(commit|push)([[:space:]]|$)'; then
  branch="$(git rev-parse --abbrev-ref HEAD 2>/dev/null || true)"
  if [ "$branch" = "main" ]; then
    echo "BLOCKED: git commit/push while on main. Work on a task branch and merge by PR." >&2
    exit 2
  fi
fi

exit 0
