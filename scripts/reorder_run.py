"""Run the reorder model by hand (beta only; AWS credentials; not in Airflow).

    python scripts/reorder_run.py export   <training set run id>   # Athena UNLOAD -> Parquet
    python scripts/reorder_run.py pipeline <training set run id>   # SageMaker Pipeline, 1 step
    python scripts/reorder_run.py glue     <training set run id>   # fallback: Glue Python shell
    python scripts/reorder_run.py check                              # nothing left running

The training set run id is the one training_set.py printed (its record is under
s3://<gold>/features/_runs/). `export` reads exactly that run's output snapshot of
customer_training_set (Iceberg time travel), for the run's days, to
s3://<gold>/ml/reorder/data/<run id>/. A run waits at most --max-minutes (20), then stops it.
"""

import argparse
import io
import json
import sys
import tarfile
import time
from datetime import datetime

REGION = "us-east-1"
ACCOUNT = "496744632397"
STAGE = "beta"  # never gamma or prod
GOLD = f"edp-{STAGE}-gold-{ACCOUNT}"
PIPELINE = f"edp-{STAGE}-reorder-pipeline"
GLUE_JOB = f"edp-{STAGE}-train-reorder"
DATA = "ml/reorder/data/"
MODELS = "ml/reorder/models/"
COLUMNS = ("customer_id", "feature_date", "order_count_30d", "avg_order_value_90d",
           "return_rate_90d", "days_since_last_order", "label")


def log(message):
    print(f"[{datetime.now():%H:%M:%S}] {message}", flush=True)


def unload_sql(record, run_id):
    """UNLOAD of exactly the rows of that training-set run: its snapshot, its days."""
    snapshot = record["outputs"]["training"]["snapshot_id"]
    table = record["outputs"]["training"]["table"].removeprefix("glue.")
    return (f"UNLOAD (SELECT {', '.join(COLUMNS)} FROM {table} FOR VERSION AS OF {snapshot} "
            f"WHERE feature_date >= DATE '{record['start_date']}' "
            f"AND feature_date <= DATE '{record['end_date']}') "
            f"TO 's3://{GOLD}/{DATA}{run_id}/' WITH (format = 'PARQUET', compression = 'SNAPPY')")


def read_record(s3, run_id):
    body = s3.get_object(Bucket=GOLD, Key=f"features/_runs/{run_id}.json")["Body"].read()
    return json.loads(body)


def wait(poll, done, max_minutes, stop, what):
    """Poll until done(state) or the time is up (then stop it and return None)."""
    start = time.time()
    while True:
        state = poll()
        log(f"{what}: {state} ({(time.time() - start) / 60:.1f} min)")
        if done(state):
            return state
        if time.time() - start > max_minutes * 60:
            log(f"WATCHDOG: {max_minutes} min passed, stopping {what}")
            stop()
            return None
        time.sleep(20)


def metrics_from_targz(body):
    """metrics.json inside a SageMaker model.tar.gz."""
    with tarfile.open(fileobj=io.BytesIO(body), mode="r:gz") as tar:
        return json.load(tar.extractfile("metrics.json"))


def do_export(args):
    import boto3

    s3, athena = boto3.client("s3", region_name=REGION), boto3.client("athena", region_name=REGION)
    record = read_record(s3, args.run_id)
    if s3.list_objects_v2(Bucket=GOLD, Prefix=f"{DATA}{args.run_id}/", MaxKeys=1).get("Contents"):
        sys.exit(f"s3://{GOLD}/{DATA}{args.run_id}/ is not empty: not overwriting")
    sql = unload_sql(record, args.run_id)
    log(sql)
    qid = athena.start_query_execution(QueryString=sql, WorkGroup="primary")["QueryExecutionId"]
    state = wait(lambda: athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
                 ["Status"]["State"], lambda s: s in ("SUCCEEDED", "FAILED", "CANCELLED"), 10,
                 lambda: athena.stop_query_execution(QueryExecutionId=qid), "UNLOAD")
    if state != "SUCCEEDED":
        sys.exit(f"UNLOAD {state}")
    listing = s3.list_objects_v2(Bucket=GOLD, Prefix=f"{DATA}{args.run_id}/")
    files = [(c["Key"], c["Size"]) for c in listing.get("Contents", [])]
    log(f"exported {len(files)} file(s), {sum(size for _, size in files)} bytes to "
        f"s3://{GOLD}/{DATA}{args.run_id}/")


def do_pipeline(args):
    import boto3

    sm, s3 = boto3.client("sagemaker", region_name=REGION), boto3.client("s3", region_name=REGION)
    try:
        arn = sm.start_pipeline_execution(
            PipelineName=PIPELINE,
            PipelineParameters=[{"Name": "TrainingSetRunId", "Value": args.run_id}],
            PipelineExecutionDescription=f"reorder model on training set {args.run_id}",
        )["PipelineExecutionArn"]
    except Exception as err:  # refused: the caller falls back to the Glue job
        log(f"PIPELINE NOT STARTED: {type(err).__name__}: {err}")
        sys.exit(2)
    log(f"started {arn}")
    status = wait(lambda: sm.describe_pipeline_execution(PipelineExecutionArn=arn)
                  ["PipelineExecutionStatus"],
                  lambda s: s in ("Succeeded", "Failed", "Stopped"), args.max_minutes,
                  lambda: sm.stop_pipeline_execution(PipelineExecutionArn=arn), "pipeline")
    steps = sm.list_pipeline_execution_steps(PipelineExecutionArn=arn)["PipelineExecutionSteps"]
    for step in steps:
        log(f"step {step['StepName']}: {step['StepStatus']} {step.get('FailureReason', '')}")
    if status != "Succeeded":
        sys.exit(f"pipeline {status}")
    job = steps[0]["Metadata"]["TrainingJob"]["Arn"].split("/")[-1]
    info = sm.describe_training_job(TrainingJobName=job)
    log(f"training job {job}: {info['TrainingJobStatus']}, billable "
        f"{info.get('BillableTimeInSeconds')} s, {info['ResourceConfig']['InstanceType']}")
    uri = info["ModelArtifacts"]["S3ModelArtifacts"]
    bucket, key = uri[len("s3://"):].split("/", 1)
    print(json.dumps({"model": uri, "metrics": metrics_from_targz(
        s3.get_object(Bucket=bucket, Key=key)["Body"].read())}, indent=1))


def do_glue(args):
    import boto3

    glue, s3 = boto3.client("glue", region_name=REGION), boto3.client("s3", region_name=REGION)
    out = f"s3://{GOLD}/{MODELS}glue/{args.run_id}/"
    rid = glue.start_job_run(JobName=GLUE_JOB, Arguments={
        "--training_set_run_id": args.run_id,
        "--data_uri": f"s3://{GOLD}/{DATA}{args.run_id}/", "--out_uri": out})["JobRunId"]
    log(f"started {rid}")
    state = wait(lambda: glue.get_job_run(JobName=GLUE_JOB, RunId=rid)["JobRun"]["JobRunState"],
                 lambda s: s in ("SUCCEEDED", "FAILED", "STOPPED", "ERROR", "TIMEOUT"),
                 args.max_minutes,
                 lambda: glue.batch_stop_job_run(JobName=GLUE_JOB, JobRunIds=[rid]), "glue job")
    run = glue.get_job_run(JobName=GLUE_JOB, RunId=rid)["JobRun"]
    log(f"{state}: {run.get('ExecutionTime')} s, {run.get('DPUSeconds')} DPU-s "
        f"{run.get('ErrorMessage', '')}")
    if state != "SUCCEEDED":
        sys.exit(f"glue job {state}")
    bucket, key = out[len("s3://"):].split("/", 1)
    metrics = json.loads(s3.get_object(Bucket=bucket, Key=key + "metrics.json")["Body"].read())
    print(json.dumps({"model": out + "model.joblib", "metrics": metrics}, indent=1))


def do_check(_args):
    import boto3

    sm, glue = boto3.client("sagemaker", region_name=REGION), boto3.client("glue",
                                                                          region_name=REGION)
    running = sm.list_training_jobs(StatusEquals="InProgress")["TrainingJobSummaries"]
    endpoints = sm.list_endpoints()["Endpoints"]
    pipelines = [e for e in sm.list_pipeline_executions(PipelineName=PIPELINE)[
        "PipelineExecutionSummaries"] if e["PipelineExecutionStatus"] in ("Executing", "Stopping")]
    runs = [r for r in glue.get_job_runs(JobName=GLUE_JOB, MaxResults=5)["JobRuns"]
            if r["JobRunState"] in ("STARTING", "RUNNING", "STOPPING", "WAITING")]
    log(f"training jobs InProgress: {len(running)}; endpoints: {len(endpoints)}; pipeline "
        f"executions running: {len(pipelines)}; glue runs active: {len(runs)}")
    if running or endpoints or pipelines or runs:
        sys.exit(1)


def main(argv=None):
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    for name, fn in (("export", do_export), ("pipeline", do_pipeline), ("glue", do_glue)):
        p = sub.add_parser(name)
        p.add_argument("run_id")
        p.add_argument("--max-minutes", type=int, default=20)
        p.set_defaults(fn=fn)
    sub.add_parser("check").set_defaults(fn=do_check)
    args = parser.parse_args(argv)
    args.fn(args)


if __name__ == "__main__":
    main()
