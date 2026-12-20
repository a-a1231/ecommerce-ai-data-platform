"""The retry machinery of a stage: the classifier Lambda and the edp-<stage>-glue-run state machine.

Start Glue job (sync) -> success: done. Failure -> classifier -> transient and tries left ->
Wait (2, 4, 8 minutes + jitter; a late file waits 15 minutes, 8 times) -> run again. Permanent,
unknown or out of tries -> one [HIGH] message to the alerts topic -> the execution fails (so
Airflow's task fails). Retries live here and nowhere else: Airflow's nightly Bronze and Silver
tasks have none. Every run the machine starts carries --edp_managed, so the Glue-failed rule's
Lambda stays quiet for it (the machine alerts for itself) and alerts for every other run.
"""

from __future__ import annotations

from aws_cdk import Duration
from aws_cdk import aws_iam as iam
from aws_cdk import aws_lambda as lambda_
from aws_cdk import aws_sns as sns
from aws_cdk import aws_stepfunctions as sfn
from aws_cdk import aws_stepfunctions_tasks as tasks
from constructs import Construct

from stacks.common import aws_managed, keep_logs_14_days, tag_component, tag_workload
from stages import REPO_ROOT, Stage

# the arguments the caller gave, plus the marker the Glue-failed rule's Lambda looks for
MANAGED = (
    "States.JsonMerge($.arguments, "
    "States.StringToJson('{\"--edp_managed\":\"true\"}'), false)"
)


def add_glue_run(scope: Construct, stage: Stage, topic: sns.ITopic):
    """Returns (classifier function, state machine)."""
    job_arns = f"arn:aws:glue:{stage.region}:{stage.account}:job/edp-{stage.name}-*"

    role = iam.Role(
        scope,
        "ClassifyRole",
        role_name=stage.resource("classify-role"),
        assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
        managed_policies=[aws_managed("service-role/AWSLambdaBasicExecutionRole")],
        inline_policies={
            "classify": iam.PolicyDocument(
                statements=[
                    iam.PolicyStatement(
                        actions=["glue:GetJobRun", "glue:GetJobRuns"], resources=[job_arns]
                    ),
                    iam.PolicyStatement(actions=["sns:Publish"], resources=[topic.topic_arn]),
                    # to tell a denied read (PATH_NOT_FOUND on a path that exists) from a
                    # missing one; names only, no object is read
                    iam.PolicyStatement(
                        actions=["s3:ListBucket"],
                        resources=[
                            f"arn:aws:s3:::{bucket}"
                            for bucket in (stage.landing_bucket, stage.bronze_bucket,
                                           stage.silver_bucket, stage.gold_bucket)
                        ],
                    ),
                ]
            )
        },
    )
    tag_component(role, "retry")
    function = lambda_.Function(
        scope,
        "Classify",
        function_name=stage.resource("classify-failure"),
        runtime=lambda_.Runtime.PYTHON_3_12,
        architecture=lambda_.Architecture.X86_64,
        handler="classify_failure.handler",
        code=lambda_.Code.from_asset(
            str(REPO_ROOT / "lambdas"), exclude=["__pycache__", "*.pyc"]
        ),
        role=role,
        memory_size=128,
        timeout=Duration.seconds(30),
        environment={"TOPIC_ARN": topic.topic_arn},
    )
    tag_component(function, "retry")
    keep_logs_14_days(scope, "ClassifyLogs", f"/aws/lambda/{stage.resource('classify-failure')}")

    # --- the machine ---
    start = sfn.Pass(
        scope, "Start", result=sfn.Result.from_number(0), result_path="$.tries"
    )
    mark = sfn.Pass(
        scope,
        "MarkManaged",
        parameters={
            "job_name.$": "$.job_name",
            "tries.$": "$.tries",
            "arguments.$": MANAGED,
        },
    )
    run = tasks.GlueStartJobRun(
        scope,
        "RunGlueJob",
        glue_job_name=sfn.JsonPath.string_at("$.job_name"),
        arguments=sfn.TaskInput.from_json_path_at("$.arguments"),
        integration_pattern=sfn.IntegrationPattern.RUN_JOB,
        result_path=sfn.JsonPath.DISCARD,
    )
    classify = tasks.LambdaInvoke(
        scope,
        "Classify failure",
        lambda_function=function,
        payload=sfn.TaskInput.from_object(
            {
                "action": "classify",
                "error": sfn.JsonPath.string_at("$.failure.Error"),
                "cause": sfn.JsonPath.string_at("$.failure.Cause"),
                "tries": sfn.JsonPath.number_at("$.tries"),
            }
        ),
        payload_response_only=True,
        result_path="$.classification",
    )
    wait = sfn.Wait(
        scope, "Wait before rerun",
        time=sfn.WaitTime.seconds_path("$.classification.wait_seconds"),
    )
    bump = sfn.Pass(
        scope,
        "Count the retry",
        parameters={
            "job_name.$": "$.job_name",
            "tries.$": "States.MathAdd($.tries, 1)",
            "arguments.$": "$.arguments",
        },
    )
    build = tasks.LambdaInvoke(
        scope,
        "Build alert",
        lambda_function=function,
        payload=sfn.TaskInput.from_object(
            {
                "action": "alert",
                "job_name": sfn.JsonPath.string_at("$.job_name"),
                "error": sfn.JsonPath.string_at("$.failure.Error"),
                "cause": sfn.JsonPath.string_at("$.failure.Cause"),
                "tries": sfn.JsonPath.number_at("$.tries"),
                "classification": sfn.JsonPath.object_at("$.classification"),
            }
        ),
        payload_response_only=True,
        result_path="$.alert",
    )
    alert = tasks.SnsPublish(
        scope,
        "Send alert",
        topic=topic,
        subject=sfn.JsonPath.string_at("$.alert.subject"),
        message=sfn.TaskInput.from_json_path_at("$.alert.message"),
        result_path=sfn.JsonPath.DISCARD,
    )
    failed = sfn.Fail(scope, "Glue job failed", error="GlueJobFailed",
                      cause="The alert was sent; see the execution input and history.")

    run.add_catch(classify, errors=["States.ALL"], result_path="$.failure")
    retry_it = sfn.Condition.and_(
        sfn.Condition.string_equals("$.classification.class", "transient"),
        sfn.Condition.number_less_than_json_path("$.tries", "$.classification.max_tries"),
    )
    chain = (
        start.next(mark).next(run).next(sfn.Succeed(scope, "Done"))
    )
    decide = sfn.Choice(scope, "Retry?").when(retry_it, wait).otherwise(build)
    classify.next(decide)
    wait.next(bump)
    bump.next(run)
    build.next(alert).next(failed)

    machine = sfn.StateMachine(
        scope,
        "GlueRun",
        state_machine_name=stage.resource("glue-run"),
        definition_body=sfn.DefinitionBody.from_chainable(chain),
        timeout=Duration.hours(5),
        role=iam.Role(
            scope,
            "GlueRunRole",
            role_name=stage.resource("glue-run-role"),
            assumed_by=iam.ServicePrincipal("states.amazonaws.com"),
        ),
    )
    # CDK scopes the Glue statement it generates to job/$.job_name (the job name is a path in the
    # input, so it cannot know the real name); this one names the stage's jobs.
    machine.add_to_role_policy(
        iam.PolicyStatement(
            actions=["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns",
                     "glue:BatchStopJobRun"],
            resources=[job_arns],
        )
    )
    tag_component(machine, "retry")
    tag_workload(machine, "recovery")
    tag_component(machine.role, "retry")
    return function, machine
