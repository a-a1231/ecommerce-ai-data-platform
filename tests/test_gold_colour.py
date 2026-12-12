"""dbt/gold_colour.py: which Gold colour is live, read from a view definition."""

from __future__ import annotations

import base64
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "dbt"))
import gold_colour as gc  # noqa: E402


def athena_view(sql: str) -> str:
    body = base64.b64encode(json.dumps({"originalSql": sql}).encode()).decode()
    return f"/* Presto View: {body} */"


def test_the_live_colour_is_read_from_an_athena_view():
    view = athena_view('SELECT * FROM "edp_beta_gold_green"."fact_orders"')
    assert gc.live_colour_from_view(view, "edp_beta_gold") == "green"
    assert gc.live_colour_from_view(
        athena_view("select * from `edp_beta_gold_blue`.`fact_orders`"), "edp_beta_gold") == "blue"


def test_no_view_or_an_old_layout_means_none():
    assert gc.live_colour_from_view(None, "edp_beta_gold") == "none"
    assert gc.live_colour_from_view(athena_view("select 1"), "edp_beta_gold") == "none"


def test_another_stage_s_colour_does_not_count():
    view = athena_view('select * from "edp_gamma_gold_blue"."fact_orders"')
    assert gc.live_colour_from_view(view, "edp_beta_gold") == "none"


def test_next_is_the_other_colour_and_blue_first():
    assert gc.other("blue") == "green" and gc.other("green") == "blue"
    assert gc.other("none") == "blue"


def test_the_build_script_switches_only_after_a_passing_build():
    script = (Path(gc.__file__).parent / "gold_build.sh").read_text()
    build = script.index('"$DBT" build')
    switch = script.index("switch_gold_views")
    guard = script.index('if [ "$rc" -ne 0 ]')
    assert build < guard < switch  # a failed build exits before the switch
    assert 'exit "$rc"' in script[guard:switch]


def test_extra_vars_are_merged_into_the_one_vars_argument():
    script = (Path(gc.__file__).parent / "gold_build.sh").read_text()
    assert '--vars "{gold_colour: $next${EXTRA_VARS:+, $EXTRA_VARS}}" "$@"' in script
