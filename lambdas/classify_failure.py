"""Glue failure classifier and alert builder for the edp-<stage>-glue-run state machine.

Patterns come from the "How to recognise it" column of docs/failure-types.md. Transient = the same
run could succeed later; permanent = a person must change something. Anything unrecognised is
permanent: alert at once, never retry what we do not understand. Permanent patterns are checked
first, so a message that matches both is never retried. One exception comes before them: Spark
reports a denied S3 read as PATH_NOT_FOUND inside an AnalysisException, so for that message the
path is listed; if it exists, the failure is access_denied, not a schema change.

Entry points (event["action"]):
  classify   {error, cause, tries}                    -> {class, reason, kind, wait_seconds, ...}
  alert      {job_name, error, cause, tries, classification} -> {subject, message}
  (no action, source aws.glue)  the Glue "state change" event: publish [HIGH] unless the run
             belongs to the state machine (--edp_managed), which alerts for itself.
Never imports anything outside the standard library at module level except boto3 inside handlers.
"""

from __future__ import annotations

import json
import os
import random
import re
from urllib.parse import unquote

REGION = os.environ.get("AWS_REGION", "us-east-1")
RUNBOOK = "https://github.com/a-a1231/ecommerce-ai-data-platform/blob/main/docs/runbooks.md"
MANAGED_ARG = "--edp_managed"
MAX_RETRIES = 3  # then alert
BACKOFF_SECONDS = 120  # 2, 4, 8 minutes: BACKOFF_SECONDS * 2 ** tries, plus jitter
JITTER_SECONDS = 15
LATE_FILE_WAIT_SECONDS = 15 * 60
LATE_FILE_MAX_TRIES = 8  # 8 x 15 min = 2 h, then alert

# (kind, regex) in docs/failure-types.md order. Case-insensitive.
PERMANENT = [
    ("expired_token", r"ExpiredToken|security token included in the request is expired"),
    ("access_denied", r"AccessDenied|Insufficient Lake Formation permission"),
    ("no_space", r"No space left on device|Errno 28"),
    ("schema_change", r"AnalysisException|cannot resolve|Column .{1,80} not found"),
    ("data_quality", r"DataQualityError|critical (data quality|rule)"),
    ("dbt_test", r"Failure in test|dbt build.{0,40}(exit|fail)"),
]
TRANSIENT = [
    ("concurrent_runs", r"ConcurrentRunsExceededException"),
    ("throttling", r"ThrottlingException|Rate exceeded|TooManyRequestsException"),
    ("concurrent_modification", r"ConcurrentModificationException"),
    ("late_file", r"LateFileError|expected landing file (is )?missing|landing file (is )?late"),
    ("lost_capacity", r"ExecutorLostFailure|executor.{0,20}lost|container released|"
                      r"Container killed|lost node|execution_timeout"),
]
PATH_NOT_FOUND = r"PATH_NOT_FOUND|Path does not exist"
TRANSIENT_STATES = {"TIMEOUT": "timeout", "STOPPED": "stopped"}  # Glue run states


def parse_failure(error: str = "", cause: str = "") -> tuple[str, str, str, str]:
    """The Step Functions failure -> (state, message, job_run_id, text to match).

    A failed Glue run gives Cause = the JobRun JSON (JobRunState, ErrorMessage, Id); a failed
    StartJobRun call gives Cause = the exception text and Error = its name.
    """
    state = message = run_id = ""
    try:
        run = json.loads(cause)
        if isinstance(run, dict):
            state = str(run.get("JobRunState", ""))
            message = str(run.get("ErrorMessage", ""))
            run_id = str(run.get("Id", ""))
            if not (state or message):
                message = cause
    except (TypeError, ValueError):
        message = cause or ""
    return state, message, run_id, f"{error} {message}".strip()


def path_exists(message: str, client=None) -> bool | None:
    """Is there an object at (or under) the first s3 path in the message? None: cannot tell."""
    found = re.search(r"s3[an]?://([^/\s]+)/(\S+)", message)
    if not found:
        return None
    bucket, key = found.group(1), unquote(found.group(2).rstrip(".,;:'\")]"))
    try:
        if client is None:
            import boto3

            client = boto3.client("s3", region_name=REGION)
        return client.list_objects_v2(Bucket=bucket, Prefix=key, MaxKeys=1)["KeyCount"] > 0
    except Exception as err:
        print(f"could not list s3://{bucket}/{key}: {type(err).__name__}")
        return None


def classify(state: str, message: str, tries: int = 0, s3=None) -> dict:
    """Glue run (state, ErrorMessage text) -> class and the wait before a rerun."""
    if re.search(PATH_NOT_FOUND, message, re.I):
        exists = path_exists(message, s3)
        if exists:
            return _answer("permanent", "access_denied",
                           "PATH_NOT_FOUND, but the path exists: check the role's permissions",
                           tries)
        why = "the path does not exist" if exists is False else "could not check the path"
        return _answer("permanent", "unknown", f"PATH_NOT_FOUND and {why}", tries)
    for kind, pattern in PERMANENT:
        if re.search(pattern, message, re.I):
            return _answer("permanent", kind, f"matches {kind}", tries)
    for kind, pattern in TRANSIENT:
        if re.search(pattern, message, re.I):
            return _answer("transient", kind, f"matches {kind}", tries)
    if state in TRANSIENT_STATES:
        return _answer("transient", TRANSIENT_STATES[state], f"Glue run state {state}", tries)
    if state == "ERROR" and re.search(r"lost|released|killed", message, re.I):
        return _answer("transient", "lost_capacity", "state ERROR with a capacity message", tries)
    return _answer("permanent", "unknown", "not in docs/failure-types.md", tries)


def _answer(cls: str, kind: str, reason: str, tries: int) -> dict:
    out = {"class": cls, "kind": kind, "reason": reason, "max_tries": 0, "wait_seconds": 0}
    if cls == "transient" and kind == "late_file":
        out.update(max_tries=LATE_FILE_MAX_TRIES, wait_seconds=LATE_FILE_WAIT_SECONDS)
    elif cls == "transient":
        wait = BACKOFF_SECONDS * 2 ** int(tries) + random.randint(0, JITTER_SECONDS)
        out.update(max_tries=MAX_RETRIES, wait_seconds=wait)
    return out


# --- alert text ---------------------------------------------------------------------------
def log_link(job_run_id: str) -> str:
    if not job_run_id:
        return "(no run id: the run did not start)"
    group = "$252Faws-glue$252Fjobs$252Ferror"
    return (f"https://{REGION}.console.aws.amazon.com/cloudwatch/home?region={REGION}"
            f"#logsV2:log-groups/log-group/{group}$3FlogStreamNameFilter$3D{job_run_id}")


def runbook_link(cls: str, kind: str, retries_left: bool) -> str:
    """docs/runbooks.md#<anchor> (Task 6 writes the sections; the anchors are fixed here)."""
    if cls == "transient" and not retries_left:
        anchor = f"retries-exhausted-{kind.replace('_', '-')}"
    else:
        anchor = f"glue-failed-{kind.replace('_', '-')}"
    return f"{RUNBOOK}#{anchor}"


def last_good_run(job_name: str, client=None) -> str:
    """Start time and id of the newest SUCCEEDED run, or a note. Never raises."""
    try:
        if client is None:
            import boto3

            client = boto3.client("glue", region_name=REGION)
        runs = client.get_job_runs(JobName=job_name, MaxResults=50)["JobRuns"]
        good = [r for r in runs if r.get("JobRunState") == "SUCCEEDED"]
        if not good:
            return "none in the last 50 runs"
        best = max(good, key=lambda r: r["StartedOn"])
        return f"{best['StartedOn']:%Y-%m-%d %H:%M} UTC ({best['Id']})"
    except Exception as err:
        return f"unknown ({type(err).__name__})"


def build_alert(job_name, error, cause, tries, classification, client=None) -> dict:
    state, message, run_id, _ = parse_failure(error, cause)
    cls, kind = classification["class"], classification["kind"]
    retried = int(tries)
    left = cls == "transient" and retried < int(classification.get("max_tries", 0))
    why = "permanent: no retry"
    if cls == "transient":
        why = f"transient, gave up after {retried} retries"
    subject = f"[HIGH] Glue job {job_name} failed ({why})"[:100]
    body = "\n".join([
        f"[HIGH] Glue job {job_name} failed",
        f"job: {job_name}",
        f"error: {state + ': ' if state else ''}{(message or error)[:600]}",
        f"class: {cls} ({classification['reason']})",
        f"retries: {retried} of {classification.get('max_tries', 0)}",
        f"last good run: {last_good_run(job_name, client)}",
        f"logs: {log_link(run_id)}",
        f"runbook: {runbook_link(cls, kind, left)}",
    ])
    return {"subject": subject, "message": body}


# --- the Glue event filter ---------------------------------------------------------------
def is_managed(job_name: str, run_id: str, client=None) -> bool:
    """True if the state machine started this run (it passes --edp_managed)."""
    if client is None:
        import boto3

        client = boto3.client("glue", region_name=REGION)
    run = client.get_job_run(JobName=job_name, RunId=run_id)["JobRun"]
    return MANAGED_ARG in (run.get("Arguments") or {})


def is_perf_job(job_name: str) -> bool:
    """edp-<stage>-perf-*: the perf copy's jobs. They fail while we tune and must never page."""
    parts = job_name.split("-", 2)
    return len(parts) == 3 and parts[0] == "edp" and parts[2].startswith("perf-")


def glue_event_message(detail: dict) -> tuple[str, str]:
    text = (f"[HIGH] Glue job {detail.get('jobName')} {detail.get('state')} "
            f"(run {detail.get('jobRunId')}): {detail.get('message')}")
    return text[:100], text


def handle_glue_event(event: dict, glue=None, sns=None) -> dict:
    """Publish the [HIGH] message for a failed Glue run that is not the state machine's.
    Runs of edp-<stage>-perf-* jobs are ignored, whatever happened.
    If we cannot tell whose it is, publish: a duplicate beats a missed alert."""
    detail = event.get("detail", {})
    if is_perf_job(str(detail.get("jobName", ""))):
        return {"published": False, "reason": "perf jobs never alert"}
    try:
        if is_managed(detail["jobName"], detail["jobRunId"], glue):
            return {"published": False, "reason": "the state machine alerts for this run"}
    except Exception as err:
        print(f"could not look up the run, alerting anyway: {err}")
    if sns is None:
        import boto3

        sns = boto3.client("sns", region_name=REGION)
    subject, message = glue_event_message(detail)
    sns.publish(TopicArn=os.environ["TOPIC_ARN"], Subject=subject, Message=message)
    return {"published": True}


def handler(event, context=None):
    action = event.get("action")
    if action == "classify":
        state, _, _, text = parse_failure(event.get("error", ""), event.get("cause", ""))
        return classify(state, text, int(event.get("tries", 0)))
    if action == "alert":
        return build_alert(event["job_name"], event.get("error", ""), event.get("cause", ""),
                           event.get("tries", 0), event["classification"])
    if event.get("source") == "aws.glue":
        return handle_glue_event(event)
    raise ValueError(f"unknown event: {str(event)[:200]}")
