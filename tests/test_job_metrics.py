"""lambdas/job_metrics.py: a DPU-seconds metric per finished run of a tracked job, no perf."""
import json
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lambdas"))
import job_metrics as jm  # noqa: E402

USUAL = {"edp-beta-bronze-load": 200, "edp-beta-silver-load": 310, "edp-beta-maintenance": 400}


@pytest.fixture(autouse=True)
def usual(monkeypatch):
    monkeypatch.setenv("USUAL_DPU_SECONDS", json.dumps(USUAL))


def event(job, state="SUCCEEDED", run="jr_1"):
    return {"source": "aws.glue", "detail": {"jobName": job, "jobRunId": run, "state": state}}


def test_a_tracked_run_puts_its_ratio_to_the_usual_on_the_one_metric():
    glue, cw = MagicMock(), MagicMock()
    glue.get_job_run.return_value = {"JobRun": {"DPUSeconds": 620.0, "ExecutionTime": 310}}
    out = jm.handle(event("edp-beta-silver-load"), glue, cw)
    assert out == {"published": True, "job": "edp-beta-silver-load", "value": 620.0,
                   "ratio": 2.0}
    cw.put_metric_data.assert_called_once_with(
        Namespace="EDP/Jobs",
        MetricData=[{"MetricName": "JobDpuRatio", "Unit": "None", "Value": 2.0}],  # no dimension
    )


def test_a_normal_run_is_a_ratio_near_1():
    glue, cw = MagicMock(), MagicMock()
    glue.get_job_run.return_value = {"JobRun": {"DPUSeconds": 205.0}}
    assert jm.handle(event("edp-beta-bronze-load"), glue, cw)["ratio"] == 1.025


@pytest.mark.parametrize("job", [
    "edp-beta-perf-build", "edp-beta-perf-join", "edp-prod-perf-join",  # perf: never
    "edp-beta-some-other-job", "edp-gamma-silver-load",  # not tracked
])
def test_perf_and_untracked_jobs_publish_nothing_and_are_not_even_looked_up(job):
    glue, cw = MagicMock(), MagicMock()
    assert jm.handle(event(job), glue, cw)["published"] is False
    glue.get_job_run.assert_not_called()
    cw.put_metric_data.assert_not_called()


def test_a_perf_job_is_ignored_even_if_someone_adds_it_to_the_usual_list(monkeypatch):
    monkeypatch.setenv("USUAL_DPU_SECONDS", json.dumps({**USUAL, "edp-beta-perf-join": 300}))
    glue, cw = MagicMock(), MagicMock()
    assert jm.handle(event("edp-beta-perf-join"), glue, cw)["published"] is False
    cw.put_metric_data.assert_not_called()


def test_dpu_seconds_fall_back_to_execution_time_times_capacity():
    assert jm.dpu_seconds({"DPUSeconds": 400}) == 400.0
    assert jm.dpu_seconds({"ExecutionTime": 150, "MaxCapacity": 2.0}) == 300.0
    assert jm.dpu_seconds({"ExecutionTime": 150}) is None


def test_it_asks_again_if_the_run_has_no_dpu_seconds_yet_then_gives_up():
    glue, cw, sleeps = MagicMock(), MagicMock(), []
    glue.get_job_run.side_effect = [
        {"JobRun": {}}, {"JobRun": {}}, {"JobRun": {"DPUSeconds": 99}}]
    out = jm.handle(event("edp-beta-bronze-load"), glue, cw, sleep=sleeps.append)
    assert out["published"] is True and out["value"] == 99.0 and len(sleeps) == 2
    glue.get_job_run.side_effect = None
    glue.get_job_run.return_value = {"JobRun": {}}
    gave_up = jm.handle(event("edp-beta-bronze-load"), glue, MagicMock(), sleep=lambda s: None)
    assert gave_up["published"] is False and glue.get_job_run.call_count == 3 + jm.LOOKUPS


def test_namespace_and_metric_match_the_stack():
    text = (ROOT / "infra/stacks/common.py").read_text()
    assert f'JOBS_NAMESPACE = "{jm.NAMESPACE}"' in text
    assert f'JOBS_METRIC = "{jm.METRIC}"' in text
