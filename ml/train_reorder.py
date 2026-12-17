"""Reorder model on the training set (Day 11 Task 6, docs/features.md "Training a model").

Will the customer place a counted order in the next 3 days (label) given the 4 daily features?
A proof that features -> labels -> training set -> model works, not a product model.

    python train_reorder.py --training_set_run_id <id> [--test_day 2026-10-03]

Runs unchanged in two places:
- a SageMaker training job (script mode, prebuilt scikit-learn image): data in
  $SM_CHANNEL_TRAIN (Parquet files), model and metrics in $SM_MODEL_DIR (-> model.tar.gz);
- a Glue Python shell job: --data_uri s3://.../ (Parquet) and --out_uri s3://.../ (the files).

TIME split: test = the latest feature_date (or --test_day), train = every day before it. Nulls
become the median of TRAIN plus a "was null" flag per feature; the scaler is fit on TRAIN only.
Writes model.joblib and metrics.json (rows, test AUC, test accuracy, the baseline accuracy of always
predicting the majority class of TRAIN, base rates, coefficients, and the training-set run id).

Written for Python 3.8+ and scikit-learn 1.2+ (the prebuilt image, Glue Python shell).
Nothing at import time touches AWS or the disk.
"""

import argparse
import json
import os
import sys
import tempfile
from datetime import datetime, timezone

FEATURES = ("order_count_30d", "avg_order_value_90d", "return_rate_90d", "days_since_last_order")
FLAG_SUFFIX = "_was_null"
LABEL = "label"
DATE = "feature_date"


class TrainingError(Exception):
    """The data cannot be trained on."""


def log(message):
    print("[%s] %s" % (datetime.now(timezone.utc).strftime("%H:%M:%S"), message), flush=True)


def parse_args(argv, environ=None):
    environ = os.environ if environ is None else environ
    parser = argparse.ArgumentParser()
    parser.add_argument("--training_set_run_id", default=None)
    parser.add_argument("--test_day", default=None)
    parser.add_argument("--data_uri", default=None)  # Glue Python shell: s3://bucket/prefix/
    parser.add_argument("--out_uri", default=None)  # Glue Python shell: s3://bucket/prefix/
    parser.add_argument("--data_dir", default=environ.get("SM_CHANNEL_TRAIN"))
    parser.add_argument("--model_dir", default=environ.get("SM_MODEL_DIR"))
    args, _ = parser.parse_known_args(argv)  # SageMaker and Glue add arguments of their own
    if not args.training_set_run_id:  # SageMaker also keeps the hyperparameters here
        hps = json.loads(environ.get("SM_HPS", "{}") or "{}")
        args.training_set_run_id = hps.get("training_set_run_id")
    if not args.training_set_run_id:
        raise TrainingError("no training_set_run_id: the model must say which training set it used")
    if not (args.data_uri or args.data_dir):
        raise TrainingError("no data: pass --data_uri (Glue) or run as a SageMaker training job")
    if not (args.out_uri or args.model_dir):
        raise TrainingError("nowhere to write: pass --out_uri (Glue) or run in SageMaker")
    return args


# ---------- the model (pure: the tests call these) ----------


def split_by_time(df, test_day=None):
    """(train, test): test = rows of `test_day` (default: the latest feature_date), train = every
    earlier day. Days after test_day are not used at all."""
    import pandas as pd

    days = pd.to_datetime(df[DATE]).dt.normalize()
    last = pd.Timestamp(test_day) if test_day else days.max()
    train, test = df[days < last].copy(), df[days == last].copy()
    if train.empty or test.empty:
        raise TrainingError("need at least one day before the test day (%s)" % last.date())
    return train, test, sorted({d.date().isoformat() for d in days[days < last]}), \
        last.date().isoformat()


def feature_matrix(df, medians):
    """The model's input: each feature with nulls filled by the TRAIN median, plus a 0/1 was-null
    flag per feature (the same columns for any frame)."""
    import numpy as np

    columns = {}
    for name in FEATURES:
        col = df[name].astype("float64")
        columns[name] = col.fillna(medians[name]).to_numpy()
        columns[name + FLAG_SUFFIX] = col.isna().astype(int).to_numpy()
    names = [n for f in FEATURES for n in (f, f + FLAG_SUFFIX)]
    return np.column_stack([columns[n] for n in names]), names


def fit(train):
    """The fitted parts, from TRAIN only: medians, scaler, model."""
    from sklearn.linear_model import LogisticRegression
    from sklearn.preprocessing import StandardScaler

    medians = {}
    for name in FEATURES:
        med = train[name].astype("float64").median()
        medians[name] = 0.0 if med != med else float(med)  # an all-null column: 0
    x, names = feature_matrix(train, medians)
    scaler = StandardScaler().fit(x)  # train only
    y = train[LABEL].astype(int).to_numpy()
    if len(set(y)) < 2:
        raise TrainingError("train has a single class; a classifier needs both")
    model = LogisticRegression(max_iter=1000).fit(scaler.transform(x), y)
    return {"medians": medians, "scaler": scaler, "model": model, "columns": names}


def predict_proba(parts, df):
    x, _ = feature_matrix(df, parts["medians"])
    return parts["model"].predict_proba(parts["scaler"].transform(x))[:, 1]


def evaluate(parts, train, test, run_id, train_days, test_day):
    """metrics.json as a dict."""
    import sklearn
    from sklearn.metrics import accuracy_score, roc_auc_score

    y_train = train[LABEL].astype(int)
    y_test = test[LABEL].astype(int)
    proba = predict_proba(parts, test)
    majority = int(y_train.mean() >= 0.5)  # the majority class of TRAIN (a tie counts as 1)
    both = len(set(y_test)) == 2
    coefficients = dict(zip(parts["columns"], (float(c) for c in parts["model"].coef_[0])))
    return {
        "training_set_run_id": run_id,
        "train_days": train_days, "test_day": test_day,
        "rows_train": int(len(train)), "rows_test": int(len(test)),
        "test_auc": float(roc_auc_score(y_test, proba)) if both else None,
        "test_accuracy": float(accuracy_score(y_test, proba >= 0.5)),
        "baseline_accuracy": float(accuracy_score(y_test, [majority] * len(y_test))),
        "baseline_class": majority,
        "base_rate_train": float(y_train.mean()), "base_rate_test": float(y_test.mean()),
        "coefficients": coefficients, "intercept": float(parts["model"].intercept_[0]),
        "train_medians": parts["medians"],
        "scaler_mean": dict(zip(parts["columns"], (float(v) for v in parts["scaler"].mean_))),
        "sklearn_version": sklearn.__version__,
        "trained_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }


def train_and_save(df, out_dir, run_id, test_day=None):
    """Split, fit on TRAIN, evaluate on the test day, write model.joblib and metrics.json."""
    import joblib

    train, test, train_days, last = split_by_time(df, test_day)
    log("train %d rows (%s), test %d rows (%s)" % (len(train), ", ".join(train_days), len(test),
                                                    last))
    parts = fit(train)
    metrics = evaluate(parts, train, test, run_id, train_days, last)
    os.makedirs(out_dir, exist_ok=True)
    parts = dict(parts, training_set_run_id=run_id, features=list(FEATURES))
    joblib.dump(parts, os.path.join(out_dir, "model.joblib"))
    with open(os.path.join(out_dir, "metrics.json"), "w") as handle:
        json.dump(metrics, handle, indent=1, sort_keys=True)
    log("test AUC %s, accuracy %.4f vs baseline %.4f" % (
        None if metrics["test_auc"] is None else round(metrics["test_auc"], 4),
        metrics["test_accuracy"], metrics["baseline_accuracy"]))
    return metrics


# ---------- reading and the two ways to run ----------


def read_parquet_dir(path):
    """Every Parquet file under `path` (Athena UNLOAD names them without an extension)."""
    import pandas as pd

    frames = []
    for root, _, files in os.walk(path):
        for name in sorted(files):
            if name.startswith((".", "_")):
                continue
            frames.append(pd.read_parquet(os.path.join(root, name)))
    if not frames:
        raise TrainingError("no Parquet files under %s" % path)
    df = pd.concat(frames, ignore_index=True)
    missing = {DATE, LABEL, *FEATURES} - set(df.columns)
    if missing:
        raise TrainingError("the data has no column %s" % ", ".join(sorted(missing)))
    return df


def split_uri(uri):
    bucket, _, prefix = uri[len("s3://"):].partition("/")
    return bucket, prefix.rstrip("/") + "/" if prefix else ""


def download_prefix(s3, uri, target):
    bucket, prefix = split_uri(uri)
    count = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", []):
            if item["Key"].endswith("/"):
                continue
            local = os.path.join(target, os.path.relpath(item["Key"], prefix))
            os.makedirs(os.path.dirname(local), exist_ok=True)
            s3.download_file(bucket, item["Key"], local)
            count += 1
    log("downloaded %d file(s) from %s" % (count, uri))


def upload_dir(s3, source, uri):
    bucket, prefix = split_uri(uri)
    for name in sorted(os.listdir(source)):
        s3.upload_file(os.path.join(source, name), bucket, prefix + name)
        log("uploaded s3://%s/%s%s" % (bucket, prefix, name))


def run(args):
    if args.data_uri:  # Glue Python shell: S3 in, S3 out
        import boto3

        s3 = boto3.client("s3")
        with tempfile.TemporaryDirectory() as work:
            data, out = os.path.join(work, "data"), os.path.join(work, "out")
            download_prefix(s3, args.data_uri, data)
            metrics = train_and_save(read_parquet_dir(data), out, args.training_set_run_id,
                                     args.test_day)
            upload_dir(s3, out, args.out_uri)
        return metrics
    return train_and_save(read_parquet_dir(args.data_dir), args.model_dir,
                          args.training_set_run_id, args.test_day)


def main(argv=None):
    try:
        run(parse_args(sys.argv[1:] if argv is None else argv))
    except TrainingError as err:
        log("FAILED: %s" % err)
        sys.exit(1)


if __name__ == "__main__":
    main()
