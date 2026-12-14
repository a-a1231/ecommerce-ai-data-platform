"""Start the stage's retry state machine for one Glue load, and wait for it.

The state machine (infra/stacks/glue_run.py) is the only place that retries: it classifies a failure
(docs/failure-types.md), retries a transient one 3 times after 2, 4 and 8 minutes, and sends one
[HIGH] message for the rest. So these tasks have Airflow retries 0. The task starts the execution
and waits for it itself (polling with plain boto3), holding its pool slot and a worker slot.
On MWAA the deferrable operator works (credentials from the execution role); here aiobotocore
can't read the laptop's aws login session, so the Triggerer would fail every wait.
"""
import os
from datetime import timedelta

from edp_sfn_wait import wait_for_execution

from airflow.providers.amazon.aws.operators.step_function import StepFunctionStartExecutionOperator

STAGE = os.environ.get("EDP_STAGE", "beta")
REGION = "us-east-1"
ACCOUNT = "496744632397"
STATE_MACHINE_ARN = f"arn:aws:states:{REGION}:{ACCOUNT}:stateMachine:edp-{STAGE}-glue-run"
WAIT_DELAY = 30  # seconds between polls
# 5 h is the state machine's own timeout; a late file alone can wait 2 h
WAIT_MAX_ATTEMPTS = 5 * 3600 // WAIT_DELAY


class GlueRunOperator(StepFunctionStartExecutionOperator):
    """Start the execution (not deferrable: the provider's non-deferrable start returns at once),
    then poll it until it ends. A failed execution fails the task, so the DAG fails closed."""

    def execute(self, context):
        arn = super().execute(context)
        return wait_for_execution(
            self.hook.conn.describe_execution, arn, self.waiter_delay, self.waiter_max_attempts
        )


def glue_run(task_id, job_name, arguments, **kwargs):
    """arguments: the Glue job's script_args ({"--source": ..., "--stage": ...})."""
    return GlueRunOperator(
        task_id=task_id,
        state_machine_arn=STATE_MACHINE_ARN,
        state_machine_input={"job_name": job_name, "arguments": arguments},
        deferrable=False,
        waiter_delay=WAIT_DELAY,
        waiter_max_attempts=WAIT_MAX_ATTEMPTS,
        retries=0,  # retries live in the state machine
        execution_timeout=timedelta(hours=5, minutes=30),
        **kwargs,
    )
