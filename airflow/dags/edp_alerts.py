"""Airflow failure alert: one SNS message to the stage's alerts topic, tagged [MEDIUM].

Used as on_failure_callback, which Airflow calls only after the last retry has failed (a retry
calls on_retry_callback, which we do not set). Never raises: a failed alert must not change a
task's state.
"""
import os

STAGE = os.environ.get("EDP_STAGE", "beta")
REGION = "us-east-1"
ACCOUNT = "496744632397"
TOPIC_ARN = os.environ.get(
    "EDP_ALERT_TOPIC_ARN", f"arn:aws:sns:{REGION}:{ACCOUNT}:edp-{STAGE}-alerts"
)


def message(context):
    """(subject, body). Subject is one line of at most 100 characters (an SNS rule)."""
    ti = context["task_instance"]
    map_index = getattr(ti, "map_index", -1)
    where = f"{ti.dag_id}.{ti.task_id}" + (f"[{map_index}]" if map_index not in (-1, None) else "")
    subject = f"[MEDIUM] Airflow task failed after retries: {where}"[:100]
    body = (
        f"[MEDIUM] Airflow task failed after {ti.try_number} tries\n"
        f"stage: {STAGE}\ndag: {ti.dag_id}\ntask: {where}\nrun: {context.get('run_id')}\n"
        f"error: {context.get('exception')}\nlog: {ti.log_url}"
    )
    return subject, body


def notify_failure(context, client=None):
    subject, body = message(context)
    print(f"ALERT: {subject}")
    try:
        if client is None:
            import boto3

            client = boto3.client("sns", region_name=REGION)
        client.publish(TopicArn=TOPIC_ARN, Subject=subject, Message=body)
    except Exception as err:
        print(f"alert not sent to {TOPIC_ARN}: {err}")
