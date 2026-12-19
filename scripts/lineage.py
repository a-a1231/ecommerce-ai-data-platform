"""Draw the lineage (sources -> Bronze -> Silver -> Gold) from the repo, offline, into README.md.

    .venv/bin/python scripts/lineage.py            # rewrite the block in README.md
    .venv/bin/python scripts/lineage.py --check    # exit 1 if the block is out of date

Sources and Bronze come from config/sources/*.json, Silver from config/silver/*.json, Gold from the
ref() and source() calls in dbt/models and dbt/snapshots. The data quality history models
(dq_history, dq_daily) are left out: they read every layer's results, not business data.
No AWS and no dbt connection.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
START, END = "<!-- lineage:start -->", "<!-- lineage:end -->"
SKIP = {"dq_history", "dq_daily"}
SYSTEMS = {"dms": "DMS", "dms_rebase": "DMS", "ddb_stream": "DynamoDB", "ddb_export": "DynamoDB"}


def edges(root: Path = ROOT) -> list[tuple[str, str]]:
    found = set()
    for path in sorted((root / "config/sources").glob("*.json")):
        config = json.loads(path.read_text())
        for table in config["tables"]:
            for inp in table["inputs"]:
                system = inp["system"].split(".")[0]
                name, via = config["source"], SYSTEMS.get(system, system)
                found.add((f"src_{name}[{name}: {via}]", f"bronze_{table['table']}"))
    for path in sorted((root / "config/silver").glob("*.json")):
        config = json.loads(path.read_text())
        found.add((f"bronze_{config['bronze_table']}", f"silver_{config['table']}"))
    files = [*(root / "dbt/models").glob("*.sql"), *(root / "dbt/snapshots").glob("*.sql")]
    for path in sorted(files):
        name = path.stem
        if name in SKIP:
            continue
        sql = re.sub(r"\{#.*?#\}|--[^\n]*", "", path.read_text(), flags=re.S)
        for ref in re.findall(r"ref\(\s*'(\w+)'\s*\)", sql):
            found.add((ref, name))
        for layer, table in re.findall(r"source\(\s*'(\w+)'\s*,\s*'(\w+)'\s*\)", sql):
            found.add((f"{layer}_{table}", name))
        if "funnel_events_deduped()" in sql:
            found.add(("bronze_funnel_events", name))
    found.add(("src_funnel[funnel events: Kafka + Flink]", "bronze_funnel_events"))
    return sorted(found)


def _node(name: str) -> str:
    return name.split("[")[0]


def render(root: Path = ROOT) -> str:
    pairs = edges(root)
    names = {n for pair in pairs for n in pair}
    labels = {_node(n): n[len(_node(n)) + 1:-1] for n in names if "[" in n}
    layers = {"Sources": [], "Bronze": [], "Silver": [], "Gold": []}
    for node in sorted({_node(n) for n in names}):
        prefix = node.split("_")[0]
        layer = {"src": "Sources", "bronze": "Bronze", "silver": "Silver"}.get(prefix, "Gold")
        layers[layer].append(node)
    out = [START, "```mermaid", "flowchart LR"]
    for layer, nodes in layers.items():
        out.append(f"  subgraph {layer}")
        for node in nodes:
            label = labels.get(node) or re.sub(r"^(bronze|silver)_", "", node)
            out.append(f'    {node}["{label}"]')
        out.append("  end")
    out += [f"  {_node(a)} --> {_node(b)}" for a, b in pairs]
    out += ["```", END]
    return "\n".join(out)


def main(argv: list[str]) -> int:
    readme = ROOT / "README.md"
    text = readme.read_text()
    block = re.compile(f"{START}.*?{END}", re.S)
    if not block.search(text):
        print(f"README.md has no {START} ... {END} block")
        return 1
    new = block.sub(lambda _: render(), text)
    if "--check" in argv:
        print("lineage is up to date" if new == text else "lineage is out of date: run lineage.py")
        return int(new != text)
    readme.write_text(new)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
