"""docs/runbooks.md: every link the alerts can send lands on a section, and every row of
docs/failure-types.md has one."""
import re
from pathlib import Path

import classify_failure as cf

TEXT = Path("docs/runbooks.md").read_text()
ANCHORS = set(re.findall(r'<a id="([^"]+)"></a>', TEXT))


def test_every_anchor_the_alert_can_link_to_exists():
    wanted = set()
    for kind, _ in cf.PERMANENT:
        wanted.add(cf.runbook_link("permanent", kind, False).split("#")[1])
    for kind, _ in cf.TRANSIENT:
        wanted.add(cf.runbook_link("transient", kind, False).split("#")[1])
    for kind in cf.TRANSIENT_STATES.values():
        wanted.add(cf.runbook_link("transient", kind, False).split("#")[1])
    wanted.add(cf.runbook_link("permanent", "unknown", False).split("#")[1])
    wanted.add(cf.runbook_link("transient", "lost_capacity", False).split("#")[1])
    assert wanted - ANCHORS == set()


def test_each_section_has_the_four_parts():
    sections = re.split(r'<a id="[^"]+"></a>', TEXT)[1:]
    assert len(sections) == len(ANCHORS)
    for anchor, body in zip(re.findall(r'<a id="([^"]+)"></a>', TEXT), sections, strict=True):
        body = body.split("## Other alerts")[0]
        parts = ("**Set the stage first:**", "**Alert means:**",
                 "**Who is affected / who to tell:**", "**Check", "**Fix", "**Restart")
        for part in parts:
            assert part in body, f"{anchor} has no {part}"
        assert body.index("**Set the stage first:**") < body.index("**Alert means:**")


def test_restart_commands_in_the_runbooks_name_a_real_script():
    for command in re.findall(r"scripts/(\w+\.\w+)", TEXT):
        assert Path("scripts", command).exists(), command


def test_every_section_starts_with_the_stage_line_and_says_who_to_tell():
    # the 14 failure sections and "Other alerts"
    assert TEXT.count("**Set the stage first:** `S=beta`") == len(ANCHORS) + 1
    assert TEXT.count("**Who is affected / who to tell:**") == len(ANCHORS) + 1
    assert "9 a.m." in TEXT and "source owner" in TEXT


def test_changes_ship_only_through_pr_merge_cd_and_queries_use_the_athena_console():
    assert "cdk deploy" not in TEXT and "deploy from a laptop" not in TEXT.replace(
        "Nothing is deployed from a laptop", "")
    assert "start-query-execution" not in TEXT and "get-query-results" not in TEXT
    assert "Athena console" in TEXT and "workgroup `primary`" in TEXT
