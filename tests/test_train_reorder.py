"""ml/train_reorder.py on a tiny fake training set: the time split, the TRAIN-only fits, the
baseline, the lineage. Skipped without scikit-learn/pandas (CI installs the ml extra)."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "ml"))

pd = pytest.importorskip("pandas")
pytest.importorskip("sklearn")
pytest.importorskip("joblib")
np = pytest.importorskip("numpy")

import train_reorder as tr  # noqa: E402


def fake(n_per_day=60, seed=0, days=("2026-10-01", "2026-10-02", "2026-10-03")):
    """order_count_30d drives the label; some features are null."""
    rng = np.random.default_rng(seed)
    frames = []
    for day in days:
        count = rng.integers(0, 10, n_per_day)
        label = (count + rng.normal(0, 1.5, n_per_day) > 5).astype(int)
        frame = pd.DataFrame({
            "customer_id": [f"C{i}" for i in range(n_per_day)],
            "feature_date": pd.to_datetime(day).date(),
            "order_count_30d": count,
            "avg_order_value_90d": rng.uniform(10, 200, n_per_day),
            "return_rate_90d": rng.uniform(0, 0.3, n_per_day),
            "days_since_last_order": rng.integers(0, 30, n_per_day),
            "label": label})
        frame.loc[frame.index[:5], "return_rate_90d"] = None
        frame.loc[frame.index[5:8], "avg_order_value_90d"] = None
        frames.append(frame)
    return pd.concat(frames, ignore_index=True)


def test_the_split_is_by_time_test_is_the_last_day():
    train, test, train_days, test_day = tr.split_by_time(fake())
    assert train_days == ["2026-10-01", "2026-10-02"] and test_day == "2026-10-03"
    assert set(pd.to_datetime(train["feature_date"]).dt.day) == {1, 2}
    assert set(pd.to_datetime(test["feature_date"]).dt.day) == {3}
    assert len(train) == 120 and len(test) == 60
    # an explicit test day ignores later days
    train, test, train_days, test_day = tr.split_by_time(fake(), "2026-10-02")
    assert train_days == ["2026-10-01"] and len(test) == 60 and test_day == "2026-10-02"
    with pytest.raises(tr.TrainingError):
        tr.split_by_time(fake(days=("2026-10-03",)))  # no earlier day to train on


def test_nulls_get_the_train_median_and_a_was_null_flag_per_feature():
    train = fake()
    medians = {f: float(train[f].median()) for f in tr.FEATURES}
    x, names = tr.feature_matrix(train.head(8), medians)
    assert names == [n for f in tr.FEATURES for n in (f, f + "_was_null")]
    rate = names.index("return_rate_90d")
    assert (x[:5, rate] == medians["return_rate_90d"]).all()  # nulls -> the median
    assert (x[:5, rate + 1] == 1).all() and (x[5:, rate + 1] == 0).all()  # flags
    assert not np.isnan(x).any()


def test_medians_and_scaling_come_from_train_only():
    df = fake()
    # plant a huge test-day value: if the test day leaked into the fit the median/mean would move
    df.loc[df["feature_date"] == pd.to_datetime("2026-10-03").date(), "order_count_30d"] = 10_000
    train, test, _, _ = tr.split_by_time(df)
    parts = tr.fit(train)
    assert parts["medians"]["order_count_30d"] == float(train["order_count_30d"].median()) < 10
    col = parts["columns"].index("order_count_30d")
    assert parts["scaler"].mean_[col] == pytest.approx(
        train["order_count_30d"].astype(float).mean())
    # the test rows are transformed with the train statistics (a huge value stays huge)
    assert tr.predict_proba(parts, test).shape == (60,)


def test_metrics_have_everything_asked_for_and_the_baseline_is_the_train_majority(tmp_path):
    df = fake()
    metrics = tr.train_and_save(df, str(tmp_path), "20261217T012039Z-training-set")
    for key in ("rows_train", "rows_test", "test_auc", "test_accuracy", "baseline_accuracy",
                "base_rate_train", "base_rate_test", "coefficients", "training_set_run_id"):
        assert key in metrics
    assert metrics["rows_train"] == 120 and metrics["rows_test"] == 60
    assert metrics["training_set_run_id"] == "20261217T012039Z-training-set"  # lineage
    assert set(metrics["coefficients"]) == {n for f in tr.FEATURES
                                            for n in (f, f + "_was_null")}
    assert metrics["coefficients"]["order_count_30d"] > 0  # the feature that drives the label
    assert 0.5 < metrics["test_auc"] <= 1
    train_rate = df[df["feature_date"] < pd.to_datetime("2026-10-03").date()]["label"].mean()
    majority = int(train_rate >= 0.5)
    assert metrics["baseline_class"] == majority
    test_y = df[df["feature_date"] == pd.to_datetime("2026-10-03").date()]["label"]
    assert metrics["baseline_accuracy"] == pytest.approx((test_y == majority).mean())
    assert metrics["base_rate_train"] == pytest.approx(train_rate)
    assert metrics["test_accuracy"] >= metrics["baseline_accuracy"] - 0.2
    saved = json.loads((tmp_path / "metrics.json").read_text())
    assert saved["test_auc"] == metrics["test_auc"]


def test_the_saved_model_loads_and_predicts_like_the_fit(tmp_path):
    import joblib

    df = fake()
    tr.train_and_save(df, str(tmp_path), "r1")
    parts = joblib.load(tmp_path / "model.joblib")
    assert parts["training_set_run_id"] == "r1" and parts["features"] == list(tr.FEATURES)
    proba = tr.predict_proba(parts, df.head(10))
    assert ((proba >= 0) & (proba <= 1)).all()


def test_a_single_class_train_set_is_refused():
    df = fake()
    df["label"] = 0
    with pytest.raises(tr.TrainingError, match="single class"):
        tr.fit(tr.split_by_time(df)[0])


def test_a_test_day_with_one_class_gives_no_auc_not_a_crash(tmp_path):
    df = fake()
    df.loc[df["feature_date"] == pd.to_datetime("2026-10-03").date(), "label"] = 1
    assert tr.train_and_save(df, str(tmp_path), "r")["test_auc"] is None


def test_args_need_the_run_id_data_and_a_place_to_write():
    env = {"SM_CHANNEL_TRAIN": "/d", "SM_MODEL_DIR": "/m",
           "SM_HPS": '{"training_set_run_id": "r9"}'}
    args = tr.parse_args(["--sagemaker_program", "x"], env)  # SageMaker's own extras are ignored
    assert (args.training_set_run_id, args.data_dir, args.model_dir) == ("r9", "/d", "/m")
    args = tr.parse_args(["--training_set_run_id", "r1", "--data_uri", "s3://b/d/",
                          "--out_uri", "s3://b/o/", "--JOB_NAME", "j"], {})
    assert args.data_uri == "s3://b/d/" and args.out_uri == "s3://b/o/"
    with pytest.raises(tr.TrainingError, match="training_set_run_id"):
        tr.parse_args(["--data_uri", "s3://b/d/", "--out_uri", "s3://b/o/"], {})
    with pytest.raises(tr.TrainingError, match="no data"):
        tr.parse_args(["--training_set_run_id", "r"], {"SM_MODEL_DIR": "/m"})
    with pytest.raises(tr.TrainingError, match="nowhere to write"):
        tr.parse_args(["--training_set_run_id", "r", "--data_uri", "s3://b/d/"], {})


def test_sagemaker_mode_reads_parquet_files_without_extension(tmp_path):
    data, model = tmp_path / "train", tmp_path / "model"
    data.mkdir()
    df = fake()
    half = len(df) // 2
    df.iloc[:half].to_parquet(data / "20261217_000_abc")  # Athena UNLOAD names: no extension
    df.iloc[half:].to_parquet(data / "20261217_001_def")
    (data / "_SUCCESS").write_text("")
    metrics = tr.run(tr.parse_args(["--training_set_run_id", "r2"], {
        "SM_CHANNEL_TRAIN": str(data), "SM_MODEL_DIR": str(model)}))
    assert metrics["rows_train"] == 120 and (model / "model.joblib").exists()
    assert json.loads((model / "metrics.json").read_text())["training_set_run_id"] == "r2"


def test_glue_mode_downloads_trains_and_uploads(tmp_path, monkeypatch):
    df = fake()
    src = tmp_path / "src.parquet"
    df.to_parquet(src)
    uploads = []

    class S3:
        def get_paginator(self, name):
            return type("P", (), {"paginate": lambda s, **kw: [
                {"Contents": [{"Key": "ml/reorder/data/r3/part-0"},
                              {"Key": "ml/reorder/data/r3/"}]}]})()

        def download_file(self, bucket, key, local):
            Path(local).write_bytes(src.read_bytes())

        def upload_file(self, local, bucket, key):
            uploads.append((bucket, key, Path(local).exists()))

    monkeypatch.setattr("boto3.client", lambda *a, **k: S3())
    tr.run(tr.parse_args(["--training_set_run_id", "r3", "--data_uri",
                          "s3://g/ml/reorder/data/r3/", "--out_uri",
                          "s3://g/ml/reorder/models/glue/r3/"], {}))
    assert uploads == [("g", "ml/reorder/models/glue/r3/metrics.json", True),
                       ("g", "ml/reorder/models/glue/r3/model.joblib", True)]
