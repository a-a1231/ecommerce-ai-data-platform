"""Discovery time with and without table search (Day 10, Task 9).

    .venv/bin/python scripts/discovery_time.py [--questions eval/search_questions.csv]
                                               [--bucket edp-beta-silver-<account>]
                                               [--out-dir docs/numbers]
                                               [--seconds-per-table 30]

For each question of the eval set (eval/search_questions.csv):
  WITH search     the person reads the search results top down until the first right table:
                  steps = the rank of the first right table in the exact-cosine ranking over the
                  stored Titan vectors (the Task 7 ranker, scripts/score_search.py)
  WITHOUT search  the person browses the 21 tables in catalog order (database, then table name:
                  the 14 Gold tables, then the 7 Silver) and reads each description until the first
                  right table: steps = its position in that order
ASSUMPTION (not measured): reading one table's description takes --seconds-per-table (default 30 s)
for both ways. Time without = steps x that. Time with = the MEASURED wall-clock of the search for
that question (the Titan call plus the cosine ranking over 21 vectors, on this laptop) + steps x
that. The search domain is not used (it is billed by the hour and stays deleted), so the measured
time leaves out one OpenSearch round trip. Writes <out-dir>/p3-discovery-time.{csv,md}.
"""

from __future__ import annotations

import argparse
import csv
import json
import statistics
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import score_search as ss  # noqa: E402

me = ss.me
DEFAULT_SECONDS = 30.0


def catalog_order(ids: list) -> list:
    """The order a person sees browsing the catalog: database name, then table name."""
    return sorted(ids, key=lambda i: tuple(i.split(".", 1)))


def browse_steps(order: list, right: list) -> int:
    """Descriptions read until the first right table (that one included)."""
    return min(order.index(t) for t in right) + 1


def build_rows(questions: list, profiles: list, embed_question, seconds: float,
               clock=time.perf_counter) -> list:
    order = catalog_order([p["id"] for p in profiles])
    rows = []
    for q in questions:
        start = clock()
        vector = embed_question(q["question"])
        ranking = ss.rank_vector(profiles, vector)
        search_s = clock() - start
        with_steps = ss.best_rank(ranking, q["right"])
        without_steps = browse_steps(order, q["right"])
        rows.append({
            "id": q["id"], "kind": q["kind"], "question": q["question"],
            "with_steps": with_steps, "without_steps": without_steps,
            "search_seconds": round(search_s, 3),
            "with_seconds": round(search_s + with_steps * seconds, 1),
            "without_seconds": round(without_steps * seconds, 1),
        })
    return rows


def totals(rows: list) -> dict:
    def stat(key):
        values = [r[key] for r in rows]
        return {"total": sum(values), "median": statistics.median(values),
                "mean": statistics.fmean(values)}
    return {key: stat(key) for key in ("with_steps", "without_steps", "search_seconds",
                                       "with_seconds", "without_seconds")}


def summary_md(rows: list, seconds: float, model: str) -> str:
    t = totals(rows)
    n = len(rows)
    faster = sum(r["with_seconds"] < r["without_seconds"] for r in rows)
    lines = [
        "# Discovery time with and without table search (Day 10, Task 9)", "",
        f"{n} questions (eval/search_questions.csv) against the 21 table profiles.", "",
        "**With search:** read the ranked results top down until the first right table; rank from "
        f"exact cosine on {model} vectors (the Task 7 ranker). **Without search:** browse the 21 "
        "tables in catalog order (database, then name: 14 Gold, then 7 Silver) and read each "
        "description until the first right table.", "",
        f"**Assumption, not measured: reading one table's description takes {seconds:g} s**, the "
        "same with and without search. Times below scale with it; the step counts do not.", "",
        "The search time is measured: wall-clock of the Titan embedding call plus the ranking, per "
        f"question (median {t['search_seconds']['median']:.2f} s, mean "
        f"{t['search_seconds']['mean']:.2f} s). It leaves out one OpenSearch round trip, because "
        "the domain was not running.", "",
        "| | with search | without search |", "|---|---:|---:|",
        f"| descriptions read, total | {t['with_steps']['total']} | "
        f"{t['without_steps']['total']} |",
        f"| descriptions read, median | {t['with_steps']['median']:g} | "
        f"{t['without_steps']['median']:g} |",
        f"| time, total | {t['with_seconds']['total'] / 60:.1f} min | "
        f"{t['without_seconds']['total'] / 60:.1f} min |",
        f"| time, median per question | {t['with_seconds']['median']:.1f} s | "
        f"{t['without_seconds']['median']:.1f} s |",
        f"| time, mean per question | {t['with_seconds']['mean']:.1f} s | "
        f"{t['without_seconds']['mean']:.1f} s |", "",
        f"Search is faster for {faster} of {n} questions.", "",
    ]
    slower = [r for r in rows if r["with_seconds"] >= r["without_seconds"]]
    if slower:
        lines += ["Questions where browsing is as fast or faster:"]
        lines += [f"- {r['id']} ({r['kind']}): with {r['with_steps']} step(s) / "
                  f"{r['with_seconds']:g} s, without {r['without_steps']} / "
                  f"{r['without_seconds']:g} s: {r['question']}" for r in slower]
    return "\n".join(lines) + "\n"


def write_outputs(rows: list, out_dir: Path, seconds: float, model: str) -> list:
    out_dir.mkdir(parents=True, exist_ok=True)
    csv_path, md_path = out_dir / "p3-discovery-time.csv", out_dir / "p3-discovery-time.md"
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    md_path.write_text(summary_md(rows, seconds, model), encoding="utf-8")
    return [csv_path, md_path]


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--questions", type=Path, default=ss.QUESTIONS)
    p.add_argument("--bucket", default=f"edp-beta-silver-{ss.ACCOUNT}")
    p.add_argument("--out-dir", type=Path, default=ss.OUT_DIR)
    p.add_argument("--seconds-per-table", type=float, default=DEFAULT_SECONDS)
    return p.parse_args(argv)


def main(argv=None) -> int:
    import boto3
    from botocore.config import Config
    args = parse_args(argv)
    config = json.loads(ss.CONFIG_PATH.read_text())
    try:
        profiles = ss.read_profiles(boto3.client("s3"), args.bucket)
        questions = ss.read_questions(args.questions, {p["id"] for p in profiles})
        bedrock = boto3.client("bedrock-runtime", region_name=config["region"],
                               config=Config(retries={"max_attempts": 8, "mode": "adaptive"}))
        me.embed(bedrock, config, "warm up the connection")  # not timed: the first call opens TLS
        rows = build_rows(questions, profiles, lambda text: me.embed(bedrock, config, text)[0],
                          args.seconds_per_table)
    except (ss.EvalError, me.ProfileError) as err:
        print(f"error: {err}", file=sys.stderr)
        return 1
    paths = write_outputs(rows, args.out_dir, args.seconds_per_table, config["model_id"])
    print(paths[1].read_text())
    print("wrote " + ", ".join(str(p) for p in paths))
    return 0


if __name__ == "__main__":
    sys.exit(main())
