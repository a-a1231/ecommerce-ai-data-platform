"""Nothing in the recovery path is made by hand: CD deploys the stack that holds it, for every
stage, and gives the synth job the email secret (the jobs deploy the assembly synth built)."""
import re
from pathlib import Path

CD = Path(".github/workflows/cd.yml").read_text()


def test_cd_deploys_orchestration_with_the_other_stacks_for_every_stage():
    # orchestration holds the classifier Lambda, the state machine, the alarms, the rules, the topic
    for stage in ("beta", "gamma", "prod"):
        match = re.search(rf"cdk deploy ([^\n]*edp-{stage}-orchestration[^\n]*)", CD)
        assert match, f"CD does not deploy edp-{stage}-orchestration"
        for stack in ("lakehouse", "ingestion"):
            assert f"edp-{stage}-{stack}" in match.group(1)


def test_the_alert_email_comes_from_a_secret_never_from_git():
    assert "EDP_ALERT_EMAIL: ${{ secrets.EDP_ALERT_EMAIL }}" in CD
    assert not re.search(r"[\w.+-]+@[\w-]+\.[a-z]{2,}", CD)  # no address (actions/x@v4 is fine)


def test_the_recovery_pieces_are_in_cdk():
    stack = Path("infra/stacks/orchestration.py").read_text()
    machine = Path("infra/stacks/glue_run.py").read_text()
    for needed in ("sns.Topic", "events.Rule", "cloudwatch.Alarm", "add_glue_run"):
        assert needed in stack, needed
    for needed in ("lambda_.Function", "sfn.StateMachine", "classify_failure.handler"):
        assert needed in machine, needed
