"""Which Gold colour is live: read from the view <gold database>.fact_orders in the Glue catalog.

    python gold_colour.py live   # blue, green or none (no view yet, or the old layout)
    python gold_colour.py next   # the colour to build into: the other one (blue when none is live)

The stage comes from EDP_STAGE (default beta). Stdlib plus boto3 (dbt's own virtualenv has it).
"""

from __future__ import annotations

import base64
import json
import os
import re
import sys

PROBE_VIEW = "fact_orders"


def live_colour_from_view(view_text: str | None, database: str) -> str:
    """The colour a Presto/Athena view definition selects from, or "none"."""
    if not view_text:
        return "none"
    text = view_text
    match = re.search(r"/\* Presto View: (.*?) \*/", view_text, re.S)
    if match:  # Athena stores the SQL base64-encoded inside a JSON document
        text = json.loads(base64.b64decode(match.group(1))).get("originalSql", "")
    found = re.findall(rf"{re.escape(database)}_(blue|green)\b", text)
    return found[0] if found else "none"


def other(colour: str) -> str:
    return "green" if colour == "blue" else "blue"


def live_colour(stage: str) -> str:
    import boto3
    from botocore.exceptions import ClientError

    database = f"edp_{stage}_gold"
    try:
        table = boto3.client("glue").get_table(DatabaseName=database, Name=PROBE_VIEW)["Table"]
    except ClientError as err:
        if err.response["Error"]["Code"] == "EntityNotFoundException":
            return "none"
        raise
    if table.get("TableType") != "VIRTUAL_VIEW":
        return "none"
    return live_colour_from_view(table.get("ViewOriginalText"), database)


def main(argv: list[str]) -> int:
    what = argv[0] if argv else ""
    if what not in ("live", "next"):
        print("usage: gold_colour.py live|next", file=sys.stderr)
        return 2
    live = live_colour(os.environ.get("EDP_STAGE", "beta"))
    print(live if what == "live" else other(live))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
