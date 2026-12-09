"""Tests for the Claude Code guardrail hooks (.claude/hooks/*.sh).

Each hook gets the tool-call JSON on stdin, like Claude Code sends it. Exit code 2 means
blocked (reason on stderr), 0 means allowed.
"""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
BASH_HOOK = ROOT / ".claude" / "hooks" / "block_risky.sh"
FILE_HOOK = ROOT / ".claude" / "hooks" / "block_deploy_files.sh"

pytestmark = pytest.mark.skipif(
    not (shutil.which("jq") and shutil.which("perl")), reason="hooks need jq and perl"
)


def run_hook(
    script: Path, tool_input: dict, cwd: Path | None = None
) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["bash", str(script)],
        input=json.dumps({"tool_input": tool_input}),
        capture_output=True,
        text=True,
        cwd=cwd or ROOT,
        timeout=30,
    )


def bash(cmd: str, cwd: Path | None = None) -> subprocess.CompletedProcess:
    return run_hook(BASH_HOOK, {"command": cmd}, cwd)


@pytest.fixture(scope="module")
def repos(tmp_path_factory) -> dict[str, Path]:
    """Two throwaway git repos with one commit each: one on main, one on dev."""
    out = {}
    for branch in ("main", "dev"):
        path = tmp_path_factory.mktemp(branch)
        git = ["git", "-c", "user.name=t", "-c", "user.email=t@example.com"]
        subprocess.run([*git, "init", "-q", "-b", branch], cwd=path, check=True)
        subprocess.run([*git, "commit", "-q", "--allow-empty", "-m", "init"], cwd=path, check=True)
        out[branch] = path
    return out


# ---------- Bash hook: must block ----------
BLOCKED = [
    "cdk deploy edp-prod-ingest",
    "cdk deploy edp-gamma-ingest --require-approval never",
    "cdk destroy edp-ingest-gamma",
    "cdk deploy -c stage=prod",
    "cdk deploy --context env=gamma edp-beta-ingest",
    "aws s3 ls --profile prod",
    "aws s3 ls --profile=gamma",
    "dbt run -t prod",
    "dbt run --target gamma",
    "aws organizations list-accounts",
    "aws controltower list-landing-zones",
    "aws marketplace-catalog list-entities",
    "cd infra && aws marketplace-entitlement get-entitlements",
    "aws marketplacecommerceanalytics generate-data-set --data-set-type x",
    "aws meteringmarketplace register-usage --product-code x",
    "sudo aws organizations list-accounts",
    'bash -c "aws controltower list-landing-zones"',
    "echo start; aws MARKETPLACE-catalog list-entities",
    # a real Marketplace command after a heredoc is still blocked
    "cat > f.txt <<'EOF'\nharmless\nEOF\naws marketplace-catalog list-entities",
    # a heredoc is stripped only up to its terminator; what follows is still checked
    "cat > f.txt <<'EOF'\nharmless text\nEOF\ncdk deploy edp-prod-x",
    # the line that opens the heredoc is part of the command
    "cdk deploy edp-prod-x <<'EOF'\nbody\nEOF",
]


@pytest.mark.parametrize("cmd", BLOCKED)
def test_bash_hook_blocks(cmd):
    r = bash(cmd)
    assert r.returncode == 2, f"expected a block for {cmd!r}, got {r.returncode}: {r.stderr}"
    assert "BLOCKED" in r.stderr


# ---------- Bash hook: must allow ----------
TEST_FILE_BODY = (
    "def test_refuses_other_stages():\n"
    "    for bad in ('edp-gamma-carts', 'edp-prod-aurora'):\n"
    "        assert refuses(bad)\n"
    "    run('cdk deploy edp-prod-ingest --profile prod -t prod stage=prod')\n"
)
POLICY_FILE_BODY = (
    'DENY = ["aws-marketplace:Subscribe"]\n'
    'DESCRIPTION = "Amazon models only; no AWS Marketplace subscriptions"\n'
    "# never run: aws marketplace-catalog list-entities, aws organizations list-accounts\n"
)
ALLOWED = [
    # text that merely names Marketplace, in a heredoc or a search, is not a Marketplace command
    f"cat > infra/stacks/account.py <<'EOF'\n{POLICY_FILE_BODY}EOF",
    f"cat > infra/stacks/account.py <<EOF\n{POLICY_FILE_BODY}EOF\nls infra",
    'grep -rn "AWS Marketplace" docs/ CLAUDE.md',
    "git log --oneline -- docs/marketplace-notes.md",
    'echo "we never use aws marketplace or aws organizations"',
    f"cat > tests/test_x.py <<'EOF'\n{TEST_FILE_BODY}EOF",
    f"cat > tests/test_x.py <<EOF\n{TEST_FILE_BODY}EOF\nls tests",
    f"cat <<-'END' > t.py\n\t{TEST_FILE_BODY}\tEND",
    "python -m generator --write --day 0",
    "python -m generator.setup_sources",
    "grep -rn products generator/",
    "ls data/products_2026.parquet",
    "git log --oneline -- products",
    "cdk deploy edp-beta-ingest",
    "cdk deploy edp-beta-prodcatalog",
    "dbt run -t beta",
    "aws s3 ls --profile beta",
    "echo done <<< 'edp-prod-aurora'",
    "pytest -q",
]


@pytest.mark.parametrize("cmd", ALLOWED)
def test_bash_hook_allows(cmd):
    r = bash(cmd)
    assert r.returncode == 0, f"expected {cmd!r} to pass, got {r.returncode}: {r.stderr}"


def test_bash_hook_ignores_empty_input():
    r = subprocess.run(["bash", str(BASH_HOOK)], input="{}", capture_output=True, text=True)
    assert r.returncode == 0


# ---------- Bash hook: git on main ----------
@pytest.mark.parametrize(
    "cmd", ["git commit -m x", "git push origin dev", "git add . && git commit -am x"]
)
def test_git_commit_and_push_blocked_on_main(repos, cmd):
    r = bash(cmd, cwd=repos["main"])
    assert r.returncode == 2 and "main" in r.stderr


@pytest.mark.parametrize("cmd", ["git commit -m x", "git push origin dev", "git status"])
def test_git_commit_and_push_allowed_on_dev(repos, cmd):
    assert bash(cmd, cwd=repos["dev"]).returncode == 0


def test_git_status_allowed_on_main(repos):
    assert bash("git status", cwd=repos["main"]).returncode == 0


# ---------- Write/Edit hook ----------
def write(path: str, content: str = "x") -> subprocess.CompletedProcess:
    return run_hook(FILE_HOOK, {"file_path": path, "content": content})


def edit(path: str, old: str, new: str) -> subprocess.CompletedProcess:
    return run_hook(FILE_HOOK, {"file_path": path, "old_string": old, "new_string": new})


@pytest.mark.parametrize(
    "path",
    [
        "config/prod/settings.yaml",
        "config/gamma/settings.json",
        str(ROOT / "config" / "prod" / "ingest.yaml"),
        "./config/gamma/nested/deep.yaml",
    ],
)
def test_file_hook_blocks_gamma_and_prod_config_dirs(path):
    r = write(path)
    assert r.returncode == 2 and "BLOCKED" in r.stderr
    assert edit(path, "a", "b").returncode == 2


@pytest.mark.parametrize(
    "content",
    ['{"stage": "prod"}', '{"edp-gamma-ingest": {"vpc": "x"}}', '{"env": "gamma"}'],
)
def test_file_hook_blocks_gamma_prod_entries_in_cdk_context(content):
    assert write("cdk.context.json", content).returncode == 2
    assert write(str(ROOT / "cdk.context.json"), content).returncode == 2
    assert edit("cdk.context.json", "{}", content).returncode == 2
    assert edit("cdk.context.json", content, "{}").returncode == 2  # removing an entry too


def test_file_hook_allows_ordinary_files_even_with_those_words_inside():
    body = "bad = ['edp-gamma-carts', 'edp-prod-aurora']  # config/prod/x.yaml\n"
    assert write("tests/test_x.py", body).returncode == 0
    assert write("docs/notes.md", "deploys to prod via CI").returncode == 0
    assert edit("generator/sources.py", "a", "edp-prod-aurora").returncode == 0


def test_file_hook_allows_beta_config_and_clean_cdk_context():
    assert write("config/beta/settings.yaml", "stage: beta").returncode == 0
    assert write("cdk.context.json", '{"stage": "beta", "tables": ["products"]}').returncode == 0
    assert edit("cdk.context.json", '"beta"', '"beta2"').returncode == 0
    assert write("config/products/x.yaml").returncode == 0  # "products" is not "prod"


def test_file_hook_ignores_empty_input():
    r = subprocess.run(["bash", str(FILE_HOOK)], input="{}", capture_output=True, text=True)
    assert r.returncode == 0


def test_settings_json_registers_both_hooks():
    settings = json.loads((ROOT / ".claude" / "settings.json").read_text())
    entries = settings["hooks"]["PreToolUse"]
    by_matcher = {e["matcher"]: e["hooks"][0]["command"] for e in entries}
    assert "block_risky.sh" in by_matcher["Bash"]
    assert "block_deploy_files.sh" in by_matcher["Write|Edit"]
