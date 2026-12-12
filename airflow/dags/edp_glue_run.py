"""Start the stage's retry state machine for one Glue load, and wait for it.

The state machine (infra/stacks/glue_run.py) is the only place that retries: it classifies a failure
(docs/failure-types.md), retries a transient one 3 times after 2, 4 and 8 minutes, and sends one
[HIGH] message for the rest. So these tasks have Airflow retries 0. The task is deferrable, which
keeps its pool slot (glue_bronze has include_deferred) while the Triggerer polls the execution.
"""
import os
from datetime import timedelta

from airflow.providers.amazon.aws.operators.step_function import StepFunctionStartExecutionOperator

STAGE = os.environ.get("EDP_STAGE", "beta")
REGION = "us-east-1"
ACCOUNT = "496744632397"
STATE_MACHINE_ARN = f"arn:aws:states:{REGION}:{ACCOUNT}:stateMachine:edp-{STAGE}-glue-run"
WAIT_DELAY = 30  # seconds between polls
# 5 h is the state machine's own timeout; a late file alone can wait 2 h
WAIT_MAX_ATTEMPTS = 5 * 3600 // WAIT_DELAY


def glue_run(task_id, job_name, arguments, **kwargs):
    """arguments: the Glue job's script_args ({"--source": ..., "--stage": ...})."""
    return StepFunctionStartExecutionOperator(
        task_id=task_id,
        state_machine_arn=STATE_MACHINE_ARN,
        state_machine_input={"job_name": job_name, "arguments": arguments},
        deferrable=True,
        waiter_delay=WAIT_DELAY,
        waiter_max_attempts=WAIT_MAX_ATTEMPTS,
        retries=0,  # retries live in the state machine
        execution_timeout=timedelta(hours=5, minutes=30),
        **kwargs,
    )
