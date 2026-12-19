"""Score the text-to-SQL agent against the answer key (Day 13, Task 8): execution accuracy.

    .venv/bin/python eval/score.py --gold-only   # AWS, no Nova: every gold SQL, pinned
    .venv/bin/python eval/score.py               # AWS + Nova Pro: all pairs of text2sql_eval.yaml

The agent runs as in agent/ask.py (retrieval, prompt, guard, one retry, log), except that no Nova
Lite answer is written, both SQLs are pinned to the run's snapshots and the log says source="eval".
One run per question, 2 workers, at most 200 Nova Pro calls in all. Per question the full record
(SQL and both results' rows) goes to s3://edp-beta-gold-<account>/eval_runs/<run_id>/, written with
the caller's own login, not the agent role. The repository only gets eval/scores/<run_id>.md, which
has no data rows.
"""

from __future__ import annotations

import argparse
import json
import random
import re
import subprocess
import sys
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "eval")]

import compare as C  # noqa: E402
import snapshots as S  # noqa: E402
from gold_check import CATEGORIES, DIFFICULTIES, load_eval  # noqa: E402

from agent import ask as A  # noqa: E402
from agent import athena, guard, log, retrieve  # noqa: E402

STAGE = "beta"
CAP = 200  # Nova Pro requests, retries after throttling included
WORKERS = 2
THROTTLE_TRIES = 6
THROTTLED = ("ThrottlingException", "TooManyRequestsException", "ServiceUnavailableException",
             "ModelNotReadyException")
PREFIX = "eval_runs/"
SCORES = ROOT / "eval" / "scores"
FAILURE_TYPES = ("sql_error", "empty", "wrong_numbers", "wrong_shape", "false_refusal",
                 "missed_refusal", "timeout")
USD_PER_TB, MIN_BYTES_PER_QUERY = 5.0, 10 * 1024 * 1024  # Athena us-east-1


class CapReached(RuntimeError):
    pass


class Budget:
    def __init__(self, cap: int = CAP):
        self.cap, self.used, self.refused, self._lock = cap, 0, False, threading.Lock()

    def take(self) -> None:
        with self._lock:
            if self.used >= self.cap:
                self.refused = True
                raise CapReached(f"the cap of {self.cap} Nova Pro calls is reached")
            self.used += 1


class Nova:
    """A bedrock-runtime client that counts calls and backs off when throttled."""

    def __init__(self, client, budget: Budget, sleep=time.sleep):
        self.client, self.budget, self.sleep = client, budget, sleep

    def converse(self, **kw):
        for attempt in range(THROTTLE_TRIES):
            self.budget.take()
            try:
                return self.client.converse(**kw)
            except Exception as err:
                code = getattr(err, "response", {}).get("Error", {}).get("Code", "")
                if code not in THROTTLED or attempt == THROTTLE_TRIES - 1:
                    raise
                self.sleep(2 ** attempt + random.random())


def short(text: str, limit: int = 140) -> str:
    """One line for the public score file: quoted literals (which could be data) removed."""
    text = re.sub(r"'[^']*'", "'…'", " ".join(str(text).split()))
    return text.replace("|", "/")[:limit]


def judge(pair: dict, answer, gold) -> C.Verdict:
    """The verdict for one question. `gold` is the gold SQL's Result (None when out of scope)."""
    if not pair.get("gold_sql"):
        if answer.status == "out_of_scope":
            return C.Verdict(True)
        return C.Verdict(False, "missed_refusal", reason="wrote SQL instead of refusing")
    last = answer.attempts[-1]
    if answer.status == "out_of_scope":
        why = last["guard_reason"].removeprefix("out of scope: ")
        return C.Verdict(False, "false_refusal", reason="refused: " + short(why))
    if answer.status == "failed":
        kind = "timeout" if last["status"] == "timeout" else "sql_error"
        return C.Verdict(False, kind, reason=short(last["error"]))
    return C.compare(gold.columns, gold.rows, answer.columns, answer.rows,
                     ordered=C.ordered_matters(pair["gold_sql"]))


def model_failed(answer) -> bool:
    """The question failed because Bedrock did, which says nothing about the agent's SQL."""
    return answer.status == "failed" and any(
        a["error"].startswith("the model call failed") for a in answer.attempts)


def run_gold(pair: dict, pins: dict, client) -> athena.Result:
    ok, final, reason, _ = guard.check(pair["gold_sql"], STAGE)
    if not ok:
        raise RuntimeError(f"{pair['id']}: the guard refused the gold SQL: {reason}")
    result = athena.run(S.pin(final, pins, STAGE), stage=STAGE, athena=client)
    if result.status != "ok":
        raise RuntimeError(f"{pair['id']}: gold SQL {result.status}: {result.error}")
    return result


def score_one(pair: dict, pins: dict, clients, semantic: dict):
    """(record for S3, row for the summary), or None when the agent could not be run."""
    gold = run_gold(pair, pins, clients("athena")) if pair.get("gold_sql") else None
    answer = A.ask(pair["question"], stage=STAGE, clients=clients, semantic=semantic,
                   transform_sql=lambda sql: S.pin(sql, pins, STAGE), answer_line=False,
                   source="eval")
    if model_failed(answer):
        return None
    verdict = judge(pair, answer, gold)
    record = {
        "id": pair["id"], "question": pair["question"],
        "nova_sql": [a["sql_generated"] for a in answer.attempts],
        "attempts": answer.attempts, "gold_sql": pair.get("gold_sql"),
        "verdict": "correct" if verdict.correct else "wrong",
        "failure_type": verdict.failure_type, "tag": verdict.tag, "reason": verdict.reason,
        "gold_result": {"columns": gold.columns, "rows": gold.rows} if gold else None,
        "nova_result": {"columns": answer.columns, "rows": answer.rows},
    }
    bytes_each = [a["bytes_scanned"] for a in answer.attempts if a["guard_ok"]]
    if gold:
        bytes_each.append(gold.bytes_scanned)
    row = {
        "id": pair["id"], "category": pair["category"], "difficulty": pair["difficulty"],
        "correct": verdict.correct, "failure_type": verdict.failure_type, "tag": verdict.tag,
        "reason": verdict.reason, "attempts": len(answer.attempts),
        "input_tokens": sum(u[1] for u in answer.usage),
        "output_tokens": sum(u[2] for u in answer.usage),
        "usd": A.cost_usd(answer.usage), "athena_bytes": sum(bytes_each),
        "athena_billed_bytes": sum(max(b, MIN_BYTES_PER_QUERY) for b in bytes_each),
    }
    return record, row


def share(rows: list) -> str:
    good = sum(r["correct"] for r in rows)
    return f"{good}/{len(rows)} | {100 * good / len(rows):.1f}%" if rows else "0/0 | -"


def markdown(manifest: dict, rows: list, total: int, nova_calls: int) -> str:
    rows = sorted(rows, key=lambda r: r["id"])
    failed = [r for r in rows if not r["correct"]]
    types = Counter(r["failure_type"] for r in failed)
    tokens_in = sum(r["input_tokens"] for r in rows)
    tokens_out = sum(r["output_tokens"] for r in rows)
    billed = sum(r["athena_billed_bytes"] for r in rows)
    lines = [
        f"# Text-to-SQL score, run {manifest['run_id']}\n",
        f"Execution accuracy (eval/compare.py), one run per question, temperature 0. UTC "
        f"{manifest['utc']}, git `{manifest['git_sha'][:7]}`, "
        f"prompt `{manifest['prompt_version']}`,"
        f" SQL model `{A.SQL_MODEL_ID}`. Scored {len(rows)} of {total} pairs.\n",
        f"**Overall: {share(rows).replace(' | ', ' = ')}** (of these, "
        f"{sum(r['tag'] == 'superset' for r in rows)} correct with extra columns; "
        f"{sum(r['attempts'] > 1 for r in rows)} questions used the retry).\n",
    ]
    for title, key, names in (("Category", "category", CATEGORIES),
                              ("Difficulty", "difficulty", DIFFICULTIES)):
        lines += [f"## By {title.lower()}\n", f"| {title} | Correct | Accuracy |", "|---|---|---|"]
        lines += [f"| {n} | {share([r for r in rows if r[key] == n])} |" for n in names]
        lines += [""]
    lines += ["## Failures by type\n", "| Type | Count |", "|---|---|"]
    lines += [f"| {t} | {types.get(t, 0)} |" for t in FAILURE_TYPES]
    lines += ["", f"## Failed pairs ({len(failed)})\n", "| id | type | reason |", "|---|---|---|"]
    lines += [f"| {r['id']} | {r['failure_type']} | {r['reason']} |" for r in failed]
    lines += [
        "", "## Cost\n",
        f"- Nova Pro: {sum(r['attempts'] for r in rows)} answered calls ({nova_calls} requests "
        f"counted against the cap, throttled ones included), {tokens_in} input + {tokens_out} "
        f"output tokens, ${sum(r['usd'] for r in rows):.4f}.",
        f"- Athena (gold and model SQL): {sum(r['athena_bytes'] for r in rows)} bytes scanned; "
        f"billed at 10 MB minimum per query about ${billed / 1024 ** 4 * USD_PER_TB:.4f}.",
    ]
    return "\n".join(lines) + "\n"


class ThreadClients:
    """clients(name) with one agent-role session per thread (re-assumed after 50 minutes)."""

    def __init__(self, budget: Budget):
        self.budget, self.local, self.lock = budget, threading.local(), threading.Lock()

    def __call__(self, name: str):
        if not hasattr(self.local, "role"):
            self.local.role = A.RoleSession(STAGE)
        with self.lock:  # creating sessions and clients is not thread safe
            client = self.local.role.client(name)
        return Nova(client, self.budget) if name == "bedrock-runtime" else client


def say(text: str) -> None:
    print(f"[{datetime.now():%H:%M:%S}] {text}", flush=True)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--gold-only", action="store_true",
                        help="run the pinned gold SQL only: no Nova, nothing written")
    args = parser.parse_args(argv)
    pairs, budget = load_eval(), Budget()
    clients = ThreadClients(budget)
    pins = S.latest_snapshots(clients("athena"), STAGE)
    say(f"snapshots of {len(pins)} tables recorded")
    if args.gold_only:
        bad = 0
        for pair in (p for p in pairs if p.get("gold_sql")):
            try:
                run_gold(pair, pins, clients("athena"))
            except RuntimeError as err:
                bad += 1
                say(str(err))
        say(f"gold SQL done, {bad} failed")
        return 1 if bad else 0

    import boto3  # the caller's own login: the agent role may not write eval_runs/

    git = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True,
                         check=True).stdout.strip()
    manifest = S.manifest(pins, git)
    s3, bucket = boto3.client("s3", region_name="us-east-1"), log.bucket(STAGE)
    folder = f"{PREFIX}{manifest['run_id']}/"

    def put(name: str, data: dict) -> None:
        s3.put_object(Bucket=bucket, Key=folder + name, ContentType="application/json",
                      Body=json.dumps(data, ensure_ascii=False, indent=1).encode())

    put("manifest.json", manifest)
    say(f"run {manifest['run_id']}: {len(pairs)} pairs -> s3://{bucket}/{folder}")
    semantic = retrieve.load_semantic()
    rows, unscored = [], []

    def work(pair):
        if budget.refused:
            return None
        return score_one(pair, pins, clients, semantic)

    with ThreadPoolExecutor(WORKERS) as pool:
        futures = {pool.submit(work, p): p for p in pairs}
        for done, future in enumerate(as_completed(futures), 1):
            pair, result = futures[future], future.result()
            if result is None:
                unscored.append(pair["id"])
                say(f"{done}/{len(pairs)} {pair['id']}: NOT SCORED (Nova call failed or cap)")
                continue
            record, row = result
            put(f"{pair['id']}.json", record)
            rows.append(row)
            say(f"{done}/{len(pairs)} {pair['id']}: {record['verdict']} {row['failure_type']}"
                f"{row['tag']} (Nova calls {budget.used})")

    put("manifest.json", {**manifest, "scored": len(rows), "unscored": sorted(unscored),
                          "nova_calls": budget.used,
                          "correct": sum(r["correct"] for r in rows)})
    SCORES.mkdir(exist_ok=True)
    path = SCORES / f"{manifest['run_id']}.md"
    path.write_text(markdown(manifest, rows, len(pairs), budget.used))
    say(f"wrote {path.relative_to(ROOT)}: {share(rows)}; Nova calls {budget.used}")
    if unscored:
        say(f"not scored: {', '.join(sorted(unscored))}")
    return 1 if unscored else 0


if __name__ == "__main__":
    sys.exit(main())
