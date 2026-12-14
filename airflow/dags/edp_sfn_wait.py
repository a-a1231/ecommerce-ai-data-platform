"""Wait for a Step Functions execution by polling describe_execution (plain boto3, no Airflow
import, so tests can run it). Used by edp_glue_run.GlueRunOperator."""
import time

RUNNING = "RUNNING"
FAILED_STATES = {"FAILED", "TIMED_OUT", "ABORTED"}


def wait_for_execution(describe, execution_arn, delay, max_attempts, sleep=time.sleep):
    """describe: the client's describe_execution. Returns the execution arn when it SUCCEEDED;
    raises RuntimeError if it failed, timed out, was aborted, or still runs after max_attempts."""
    for attempt in range(max_attempts):
        run = describe(executionArn=execution_arn)
        status = run["status"]
        if status == "SUCCEEDED":
            return execution_arn
        if status in FAILED_STATES:
            raise RuntimeError(
                f"{execution_arn} {status}: {run.get('error')} {run.get('cause', '')}".strip()
            )
        if attempt + 1 < max_attempts:
            sleep(delay)
    raise RuntimeError(f"{execution_arn} still {RUNNING} after {max_attempts} polls of {delay} s")
