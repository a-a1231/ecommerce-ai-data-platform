"""The accuracy gate (Day 13, Task 10): compare a scoring run with eval/baseline.json.

    .venv/bin/python eval/gate.py <run_id>                        # exit 1 = the gate fails
    .venv/bin/python eval/gate.py --write-baseline <run_id> ...   # rewrite eval/baseline.json

The gate FAILS when the run has fewer than baseline - 4 correct pairs, when any category has 3 or
more correct pairs fewer than the baseline, when the run is not complete, or when the baseline was
written under another compare rule. The summary goes to $GITHUB_STEP_SUMMARY (else stdout). The
gate reads the run's records from S3 and never writes, commits or pushes anything.

The margins allow for Nova's run-to-run noise: two runs with identical prompts (19 Dec) scored 85
and 82 of 95, with 38 SQL texts and 5 verdicts different.

--write-baseline judges the saved Nova results of the runs again with the answer key as it is now
(gold SQL on Athena, no Nova), so the file is never typed by hand. With several runs, a later run
replaces an earlier one's verdict for the pairs it holds.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "eval")]

import compare as C  # noqa: E402
import score  # noqa: E402
from gold_check import CATEGORIES, load_eval  # noqa: E402

from agent import ask as A  # noqa: E402

BASELINE = ROOT / "eval" / "baseline.json"
TOTAL_SLACK = 4  # correct may be this much below the baseline
CATEGORY_DROP = 3  # a category that loses this many fails the gate


def build_baseline(run_ids: list, pairs: list, s3, clients) -> dict:
    """The baseline of one or more saved runs, judged with the answer key `pairs`."""
    verdicts, prompts = {}, []
    with tempfile.TemporaryDirectory() as scratch:  # rescore's own score file is not kept
        for run_id in run_ids:
            _, rows = score.rescore(run_id, s3, clients, pairs, Path(scratch))
            verdicts.update({r["id"]: r for r in rows})
            prompts.append(score.load_run(s3, run_id)[0]["prompt_version"])
    missing = [p["id"] for p in pairs if p["id"] not in verdicts]
    if missing:
        raise RuntimeError(f"no verdict for {', '.join(missing)}: score the whole key")
    passing = sorted(i for i, r in verdicts.items() if r["correct"])
    return {
        "runs": run_ids,
        "compare_version": C.VERSION,
        "prompt_version": ", ".join(dict.fromkeys(prompts)),
        "total": len(pairs),
        "correct": len(passing),
        "by_category": {c: sum(p["id"] in passing for p in pairs if p["category"] == c)
                        for c in CATEGORIES},
        "passing": passing,
    }


def evaluate(baseline: dict, manifest: dict, records: dict, pairs: list) -> dict:
    """The gate's decision for one run: {"passed", "reasons", ...}."""
    passing = {p["id"] for p in pairs
               if records.get(p["id"], {}).get("verdict") == "correct"}
    by_category = {c: sum(p["id"] in passing for p in pairs if p["category"] == c)
                   for c in CATEGORIES}
    reasons = []
    missing = [p["id"] for p in pairs if p["id"] not in records]
    if missing:
        reasons.append(f"the run is not complete: {len(missing)} pairs were not scored "
                       f"({', '.join(missing[:10])})")
    if baseline["compare_version"] != C.VERSION:
        reasons.append("the baseline was written under another compare rule: write it again")
    if len(passing) < baseline["correct"] - TOTAL_SLACK:
        reasons.append(f"{len(passing)} correct, the baseline has {baseline['correct']} "
                       f"(at most {TOTAL_SLACK} fewer is allowed)")
    for category, before in baseline["by_category"].items():
        now = by_category.get(category, 0)
        if before - now >= CATEGORY_DROP:
            reasons.append(f"{category} dropped from {before} to {now}")
    tokens = [(a["input_tokens"], a["output_tokens"])
              for r in records.values() for a in r["attempts"]]
    before_ids = set(baseline["passing"])
    return {
        "passed": not reasons, "reasons": reasons, "run_id": manifest["run_id"],
        "correct": len(passing), "total": len(pairs), "by_category": by_category,
        "regressed": sorted(before_ids - passing), "improved": sorted(passing - before_ids),
        "nova_calls": manifest.get("nova_calls"),
        "usd": A.cost_usd([(A.SQL_MODEL_ID, i, o) for i, o in tokens]),
    }


def summary(baseline: dict, result: dict) -> str:
    """Markdown with ids and counts only: no SQL, no data."""
    lines = [f"## Accuracy gate: {'PASS' if result['passed'] else 'FAIL'}\n",
             f"Run `{result['run_id']}` against the baseline of `{', '.join(baseline['runs'])}`.\n"]
    lines += [f"- **{reason}**" for reason in result["reasons"]]
    lines += ["", "| | baseline | this run | change |", "|---|---|---|---|",
              f"| **overall** | {baseline['correct']}/{baseline['total']} | "
              f"{result['correct']}/{result['total']} | "
              f"{result['correct'] - baseline['correct']:+d} |"]
    lines += [f"| {c} | {before} | {result['by_category'].get(c, 0)} | "
              f"{result['by_category'].get(c, 0) - before:+d} |"
              for c, before in baseline["by_category"].items()]
    lines += ["", f"Regressed: {', '.join(result['regressed']) or 'none'}",
              "", f"Improved: {', '.join(result['improved']) or 'none'}",
              "", f"Nova Pro calls: {result['nova_calls']}, cost ${result['usd']:.4f}."]
    if result["passed"] and result["correct"] > baseline["correct"]:
        lines += ["", f"The score is above the baseline. To make {result['correct']}/"
                  f"{result['total']} the new baseline, run this and commit the file:", "",
                  "```bash",
                  f".venv/bin/python eval/gate.py --write-baseline {result['run_id']}", "```"]
    return "\n".join(lines) + "\n"


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("run_id", nargs="*")
    parser.add_argument("--write-baseline", action="store_true")
    args = parser.parse_args(argv)
    if not args.run_id or (len(args.run_id) > 1 and not args.write_baseline):
        parser.error("give one run id (or several with --write-baseline)")
    import boto3  # the caller's own login reads eval_runs/

    s3 = boto3.client("s3", region_name="us-east-1")
    if args.write_baseline:
        data = build_baseline(args.run_id, load_eval(), s3, A.RoleSession(score.STAGE).client)
        BASELINE.write_text(json.dumps(data, indent=1) + "\n")
        print(f"wrote {BASELINE.relative_to(ROOT)}: {data['correct']}/{data['total']}")
        return 0
    baseline = json.loads(BASELINE.read_text())
    result = evaluate(baseline, *score.load_run(s3, args.run_id[0]), load_eval())
    text = summary(baseline, result)
    target = os.environ.get("GITHUB_STEP_SUMMARY")
    if target:
        with open(target, "a") as handle:
            handle.write(text)
    print(text)
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
