"""The Day 13 pilot: the 6 questions of eval/pilot_questions.txt, asked of the real agent.

    .venv/bin/python eval/pilot.py [--out pilot.json]

At most 18 Nova calls in all (the cap stops the run).
Prints, per question, the retrieved tables, every attempt (SQL, guard, rows, tokens, bytes) and the
answer line. Each attempt is logged to S3 by agent.log like any other question.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from agent import ask as A  # noqa: E402

CAP = 18
QUESTIONS = [q for q in (ROOT / "eval" / "pilot_questions.txt").read_text().splitlines() if q]


class Counting:
    def __init__(self, client, calls):
        self.client, self.calls = client, calls

    def converse(self, **kw):
        self.calls["n"] += 1
        if self.calls["n"] > CAP:
            raise RuntimeError(f"Nova call budget of {CAP} reached")
        return self.client.converse(**kw)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out")
    args = parser.parse_args(argv)
    calls, session, out = {"n": 0}, A.RoleSession("beta"), []

    def clients(name):
        client = session.client(name)
        return Counting(client, calls) if name == "bedrock-runtime" else client

    for i, question in enumerate(QUESTIONS, 1):
        print(f"[{datetime.now():%H:%M:%S}] Q{i}: {question} (Nova calls so far {calls['n']})")
        answer = A.ask(question, clients=clients)
        out.append({"question": question, "status": answer.status, "answer": answer.answer,
                    "tables": answer.retrieved_tables, "attempts": answer.attempts,
                    "rows": len(answer.rows), "first5": answer.rows[:5],
                    "latency_ms": answer.latency_ms, "usage": answer.usage,
                    "cost_usd": round(A.cost_usd(answer.usage), 6),
                    "bytes_scanned": answer.bytes_scanned})
        print(json.dumps(out[-1], indent=1, default=str))
    if args.out:
        Path(args.out).write_text(json.dumps(out, indent=1, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
