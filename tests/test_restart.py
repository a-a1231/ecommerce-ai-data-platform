"""scripts/restart.sh: the one-step restart. aws and docker are fakes that record their arguments,
so nothing real runs."""
import json
import os
import re
import stat
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path("scripts/restart.sh").resolve()


@pytest.fixture
def fake(tmp_path):
    """A bin folder with fake aws and docker; calls land in calls.txt, one JSON list per line."""
    for name in ("aws", "docker"):
        path = tmp_path / name
        path.write_text(
            "#!/usr/bin/env python3\nimport json, sys\n"
            f"log = open({str(tmp_path / 'calls.txt')!r}, 'a')\n"
            f"log.write(json.dumps(['{name}'] + sys.argv[1:]) + '\\n')\n"
        )
        path.chmod(path.stat().st_mode | stat.S_IEXEC)

    def run(*args):
        env = {**os.environ, "PATH": f"{tmp_path}:{os.environ['PATH']}"}
        done = subprocess.run([str(SCRIPT), *args], capture_output=True, text=True, env=env)
        calls_file = tmp_path / "calls.txt"
        calls = [json.loads(line) for line in calls_file.read_text().splitlines()] \
            if calls_file.exists() else []
        return done, calls

    return run


def test_glue_job_goes_through_the_state_machine(fake):
    done, calls = fake("beta", "silver-load", "orders")
    assert done.returncode == 0, done.stderr
    (call,) = calls
    assert call[:3] == ["aws", "stepfunctions", "start-execution"]
    assert call[call.index("--state-machine-arn") + 1].endswith(":stateMachine:edp-beta-glue-run")
    assert json.loads(call[call.index("--input") + 1]) == {
        "job_name": "edp-beta-silver-load", "arguments": {"--table": "orders", "--stage": "beta"}}
    assert re.fullmatch(r"restart-\d{8}T\d{6}", call[call.index("--name") + 1])


def test_bronze_load_uses_source_not_table(fake):
    _, (call,) = fake("beta", "bronze-load", "returns")
    args = json.loads(call[call.index("--input") + 1])["arguments"]
    assert args == {"--source": "returns", "--stage": "beta"}


def test_a_dag_clears_only_the_failed_task_and_what_follows(fake):
    done, (call,) = fake("beta", "silver_gold", "orders")
    assert done.returncode == 0
    assert call[:4] == ["docker", "exec", "airflow-airflow-1", "airflow"]
    assert call[4:7] == ["tasks", "clear", "silver_gold"]
    assert call[call.index("--task-regex") + 1] == "^silver_orders$"
    for flag in ("--only-failed", "--downstream", "--yes"):
        assert flag in call


def test_a_dag_without_a_table_clears_every_failed_task(fake):
    _, calls = fake("beta", "silver_gold")
    assert calls[-1][calls[-1].index("--task-regex") + 1] == ".*"
    _, calls = fake("beta", "bronze_orders")  # the fakes keep one log, so look at the last call
    assert calls[-1][calls[-1].index("--task-regex") + 1] == "^load_to_bronze$"


def test_dry_run_prints_the_command_and_runs_nothing(fake):
    for args in (("beta", "silver_gold", "orders"), ("gamma", "bronze-load", "orders")):
        done, calls = fake(*args, "--dry-run")
        assert done.returncode == 0 and calls == []
        assert done.stdout.startswith("DRY RUN, would run:")
    done, calls = fake("--dry-run", "beta", "bronze-load", "orders")  # flag position is free
    assert calls == [] and "edp-beta-glue-run" in done.stdout


@pytest.mark.parametrize("args, message", [
    (("beta",), "need a stage and what failed"),
    (("dev", "silver_gold"), "stage must be beta, gamma or prod"),
    (("beta", "bronze-load"), "needs the source"),
    (("gamma", "silver_gold", "orders"), "Airflow runs on the laptop"),
])
def test_bad_calls_are_refused_with_a_reason_and_run_nothing(fake, args, message):
    done, calls = fake(*args)
    assert done.returncode == 2 and message in done.stderr
    assert calls == []
