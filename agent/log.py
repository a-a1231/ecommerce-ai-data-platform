"""One JSON line per question in S3 (Day 13, Task 5): the agent's own audit trail.

    key = write(record(...), s3, stage)    # s3: a boto3 S3 client of the agent role

s3://edp-<stage>-gold-<account>/agent_logs/date=YYYY-MM-DD/<uuid>.json, one object per question,
one line each. It holds what was asked and done, never the result rows (record() has no field for
them and refuses any key it does not know). The agent role may only PutObject there: it cannot read
the logs or query edp_<stage>_agent_logs.text2sql_log (Glue table, JSON, partition projection on
date; infra/stacks/lakehouse.py). Objects expire after 30 days (S3 lifecycle rule).
"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime

ACCOUNT = "496744632397"
PREFIX = "agent_logs/"
STATUSES = ("ok", "rejected", "error", "timeout", "empty")
FIELDS = ("ts", "question", "retrieved_tables", "sql_generated", "sql_final", "guard_ok",
          "guard_reason", "status", "rows_returned", "truncated", "bytes_scanned",
          "latency_llm_ms", "latency_athena_ms", "model_id", "prompt_version", "error")
# Written in the JSON as well, but NOT columns of the Glue table text2sql_log yet (its columns are
# FIELDS; the Hive JSON SerDe ignores keys it has no column for). Exposing them takes a CDK change.
EXTRA_FIELDS = ("attempt", "answer_model_id", "input_tokens", "output_tokens", "out_of_scope",
                "source")  # source: "ask" or "eval"
NUMBERS = ("rows_returned", "bytes_scanned", "latency_llm_ms", "latency_athena_ms")


def bucket(stage: str) -> str:
    return f"edp-{stage}-gold-{ACCOUNT}"


def record(*, question: str, status: str, ts: datetime | None = None, retrieved_tables=(),
           sql_generated: str = "", sql_final: str = "", guard_ok: bool = False,
           guard_reason: str = "", rows_returned: int = 0, truncated: bool = False,
           bytes_scanned: int = 0, latency_llm_ms: int = 0, latency_athena_ms: int = 0,
           model_id: str = "", prompt_version: str = "", error: str = "", attempt: int = 1,
           answer_model_id: str = "", input_tokens: int = 0, output_tokens: int = 0,
           out_of_scope: bool = False, source: str = "ask") -> dict:
    """The log line as a dict: FIELDS in the documented order, then EXTRA_FIELDS. Raises on an
    unknown status. There is no field for result rows."""
    if status not in STATUSES:
        raise ValueError(f"status must be one of {STATUSES}, not {status!r}")
    ts = ts or datetime.now(UTC)
    out = {
        "ts": ts.astimezone(UTC).isoformat(timespec="milliseconds"),
        "question": question, "retrieved_tables": list(retrieved_tables),
        "sql_generated": sql_generated, "sql_final": sql_final,
        "guard_ok": bool(guard_ok), "guard_reason": guard_reason, "status": status,
        "rows_returned": int(rows_returned), "truncated": bool(truncated),
        "bytes_scanned": int(bytes_scanned), "latency_llm_ms": int(latency_llm_ms),
        "latency_athena_ms": int(latency_athena_ms), "model_id": model_id,
        "prompt_version": prompt_version, "error": error,
    }
    out.update(attempt=int(attempt), answer_model_id=answer_model_id,
               input_tokens=int(input_tokens), output_tokens=int(output_tokens),
               out_of_scope=bool(out_of_scope), source=source)
    assert tuple(out) == FIELDS + EXTRA_FIELDS
    return out


def key_for(rec: dict, unique: str | None = None) -> str:
    day = rec["ts"][:10]  # the UTC date of ts: the partition (Athena's current_date is UTC too)
    return f"{PREFIX}date={day}/{unique or uuid.uuid4()}.json"


def write(rec: dict, s3, stage: str = "beta") -> str:
    """Put the line; returns the key. Unknown keys (such as result rows) are refused."""
    extra = set(rec) - set(FIELDS) - set(EXTRA_FIELDS)
    if extra:
        raise ValueError(f"not a log field: {sorted(extra)}")
    key = key_for(rec)
    s3.put_object(Bucket=bucket(stage), Key=key, ContentType="application/json",
                  Body=(json.dumps(rec, ensure_ascii=False) + "\n").encode())
    return key
