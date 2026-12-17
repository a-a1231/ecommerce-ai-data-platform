"""scripts/reorder_run.py: the UNLOAD, the watchdog, reading the metrics. No AWS."""

from __future__ import annotations

import importlib.util
import io
import json
import tarfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("reorder_run", ROOT / "scripts/reorder_run.py")
rr = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rr)

RECORD = {
    "start_date": "2026-10-01", "end_date": "2026-10-03",
    "outputs": {"training": {"table": "glue.edp_beta_features.customer_training_set",
                             "snapshot_id": 123456789}},
}


def test_the_unload_reads_that_runs_snapshot_and_days_into_its_own_prefix():
    sql = rr.unload_sql(RECORD, "20261217T012039Z-training-set")
    assert "FROM edp_beta_features.customer_training_set FOR VERSION AS OF 123456789" in sql
    assert "feature_date >= DATE '2026-10-01' AND feature_date <= DATE '2026-10-03'" in sql
    assert ("TO 's3://edp-beta-gold-496744632397/ml/reorder/data/20261217T012039Z-training-set/'"
            in sql)
    assert "format = 'PARQUET'" in sql
    for column in ("customer_id", "feature_date", "order_count_30d", "label"):
        assert column in sql
    assert "customer_labels" not in sql and "label_time" not in sql


def test_only_beta_is_ever_touched():
    assert rr.STAGE == "beta"
    for name in (rr.GOLD, rr.PIPELINE, rr.GLUE_JOB):
        assert "gamma" not in name and "prod" not in name and "beta" in name


def test_wait_returns_when_done_and_stops_at_the_limit(monkeypatch):
    monkeypatch.setattr(rr.time, "sleep", lambda s: None)
    states = iter(["Executing", "Executing", "Succeeded"])
    assert rr.wait(lambda: next(states), lambda s: s == "Succeeded", 20, lambda: None, "x") == (
        "Succeeded")
    clock = iter(range(0, 100000, 400))  # 400 s per look: past 20 min on the 4th
    monkeypatch.setattr(rr.time, "time", lambda: next(clock))
    stopped = []
    assert rr.wait(lambda: "Executing", lambda s: False, 20, lambda: stopped.append(1), "x") is None
    assert stopped == [1]


def test_metrics_are_read_from_the_model_archive():
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        for name, body in (("model.joblib", b"\x00"), ("metrics.json", b'{"test_auc": 0.7}')):
            info = tarfile.TarInfo(name)
            info.size = len(body)
            tar.addfile(info, io.BytesIO(body))
    assert rr.metrics_from_targz(buffer.getvalue()) == {"test_auc": 0.7}


class S3:
    def __init__(self, contents):
        self.contents = contents

    def get_object(self, Bucket, Key):  # noqa: N803
        return {"Body": io.BytesIO(json.dumps(RECORD).encode())}

    def list_objects_v2(self, **kw):
        return {"Contents": self.contents} if self.contents else {}


def test_export_refuses_a_prefix_that_is_not_empty(monkeypatch):
    class Athena:
        def start_query_execution(self, **kw):
            pytest.fail("Athena must not be called")

    monkeypatch.setattr("boto3.client", lambda name, **k: S3([{"Key": "x"}]) if name == "s3"
                        else Athena())
    with pytest.raises(SystemExit, match="not empty"):
        rr.main(["export", "r1"])
