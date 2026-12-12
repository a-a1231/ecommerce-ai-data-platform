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
        for part in ("**Alert means:**", "**Check", "**Fix", "**Restart"):
            assert part in body, f"{anchor} has no {part}"


def test_restart_commands_in_the_runbooks_name_a_real_script():
    for command in re.findall(r"scripts/(\w+\.\w+)", TEXT):
        assert Path("scripts", command).exists(), command
