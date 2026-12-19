"""The text-to-SQL agent (Day 13, Task 6): question, SQL, guard, Athena, one sentence.

    .venv/bin/python -m agent.ask "Which 5 product categories sold the most units?" [--json]

Flow (beta, under the role edp-beta-text2sql-agent, Athena workgroup edp-beta-agent):
  question -> agent.retrieve (top 3 tables + the ones they join to + 2 sample SQLs)
           -> Nova Pro, temperature 0, JSON {"out_of_scope", "reason", "sql"}
  out_of_scope  -> the fixed reply, no SQL, no Athena
  else          -> agent.guard.check -> agent.athena.run (30 s)
  a guard refusal, an Athena error or a timeout, or a reply that is not the JSON: ONE retry, the
  error text goes back to Nova Pro; a second failure ends cleanly (FAILURE_REPLY, no rows)
  success       -> Nova Lite writes one sentence from at most the first 20 rows
Every attempt is logged with agent.log (one JSON line, the Task 5 fields plus attempt, answer model,
tokens and out_of_scope). Result rows are never logged. Only semantic YAML goes to the models,
plus (for the answer sentence) the first 20 result rows.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path

from agent import athena, guard, log, prompt, retrieve

ROOT = Path(__file__).resolve().parents[1]
SQL_MODEL = json.loads((ROOT / "config/metadata/nova_pro_price.json").read_text())
ANSWER_MODEL = json.loads((ROOT / "config/metadata/nova_lite_price.json").read_text())
SQL_MODEL_ID = SQL_MODEL["model_id"]  # amazon.nova-pro-v1:0
ANSWER_MODEL_ID = ANSWER_MODEL["model_id"]  # amazon.nova-lite-v1:0
MAX_ATTEMPTS = 2  # the first try and ONE retry
SQL_MAX_TOKENS = 1500
ANSWER_MAX_TOKENS = 250
SESSION_SECONDS = 50 * 60  # re-assume the role before the session is 50 minutes old


class RoleSession:
    """boto3 clients under the agent role; the role is assumed again when 50 minutes old."""

    def __init__(self, stage: str = "beta", clock=time.monotonic):
        self.stage, self.clock, self._session, self._at = stage, clock, None, 0.0

    def session(self):
        if self._session is None or self.clock() - self._at > SESSION_SECONDS:
            self._session, self._at = athena.agent_session(self.stage), self.clock()
        return self._session

    def client(self, name: str):
        return self.session().client(name, **({"region_name": "us-east-1"}
                                              if name == "bedrock-runtime" else {}))


@dataclass
class Answer:
    question: str
    status: str  # ok | empty | out_of_scope | failed
    answer: str
    sql: str = ""
    columns: list = field(default_factory=list)
    rows: list = field(default_factory=list)
    retrieved_tables: list = field(default_factory=list)
    attempts: list = field(default_factory=list)  # one dict per attempt, never with rows
    usage: list = field(default_factory=list)  # (model_id, input_tokens, output_tokens)
    bytes_scanned: int = 0
    latency_ms: int = 0
    truncated: bool = False
    log_keys: list = field(default_factory=list)


def cost_usd(usage: list) -> float:
    prices = {SQL_MODEL_ID: SQL_MODEL, ANSWER_MODEL_ID: ANSWER_MODEL}
    return sum(i / 1000 * prices[m]["usd_per_1k_input_tokens"]
               + o / 1000 * prices[m]["usd_per_1k_output_tokens"] for m, i, o in usage)


def converse(bedrock, model_id: str, system: str, user: str, max_tokens: int, clock=time.monotonic):
    """One Converse call at temperature 0 -> (text, input_tokens, output_tokens, latency_ms)."""
    started = clock()
    reply = bedrock.converse(
        modelId=model_id, system=[{"text": system}],
        messages=[{"role": "user", "content": [{"text": user}]}],
        inferenceConfig={"maxTokens": max_tokens, "temperature": 0})
    text = "".join(part.get("text", "") for part in reply["output"]["message"]["content"])
    usage = reply.get("usage", {})
    return (text, int(usage.get("inputTokens", 0)), int(usage.get("outputTokens", 0)),
            int((clock() - started) * 1000))


def ask(question: str, *, stage: str = "beta", clients=None, semantic: dict | None = None,
        write_log: bool = True, clock=time.monotonic, sleep=time.sleep,
        transform_sql=None, answer_line: bool = True, source: str = "ask") -> Answer:
    """Answer one question. `clients(name)` returns a boto3 client (default: the agent role).

    For the evaluation (eval/score.py): `transform_sql` rewrites the SQL the guard has passed
    before it runs, `answer_line=False` skips Nova Lite, `source` goes into the log line."""
    clients = clients or RoleSession(stage).client
    semantic = semantic or retrieve.load_semantic()
    started = clock()
    retrieval = retrieve.retrieve(question, semantic)
    system = prompt.system_prompt(retrieval, semantic)
    out = Answer(question, "failed", prompt.FAILURE_REPLY, retrieved_tables=list(retrieval.tables))
    previous: list = []

    def finish(status: str, answer: str) -> Answer:
        out.status, out.answer = status, answer
        out.latency_ms = int((clock() - started) * 1000)
        return out

    def record(n, *, status, sql_generated="", sql_final="", guard_ok=False, guard_reason="",
               rows_returned=0, truncated=False, bytes_scanned=0, llm_ms=0, athena_ms=0, error="",
               tokens=(0, 0), out_of_scope=False, answered=False):
        entry = {"attempt": n, "status": status, "sql_generated": sql_generated,
                 "sql_final": sql_final, "guard_ok": guard_ok, "guard_reason": guard_reason,
                 "rows_returned": rows_returned, "bytes_scanned": bytes_scanned,
                 "latency_llm_ms": llm_ms, "latency_athena_ms": athena_ms, "error": error,
                 "out_of_scope": out_of_scope, "input_tokens": tokens[0],
                 "output_tokens": tokens[1]}
        out.attempts.append(entry)
        if not write_log:
            return
        rec = log.record(
            question=question, status=status, retrieved_tables=retrieval.tables,
            sql_generated=sql_generated, sql_final=sql_final, guard_ok=guard_ok,
            guard_reason=guard_reason, rows_returned=rows_returned, truncated=truncated,
            bytes_scanned=bytes_scanned, latency_llm_ms=llm_ms, latency_athena_ms=athena_ms,
            model_id=SQL_MODEL_ID, prompt_version=prompt.PROMPT_VERSION, error=error, attempt=n,
            answer_model_id=ANSWER_MODEL_ID if answered else "", input_tokens=tokens[0],
            output_tokens=tokens[1], out_of_scope=out_of_scope, source=source)
        try:
            out.log_keys.append(log.write(rec, clients("s3"), stage))
        except Exception as err:  # noqa: BLE001 - a log failure must not lose the answer
            print(f"warning: could not write the log line: {str(err)[:200]}", file=sys.stderr)

    for n in range(1, MAX_ATTEMPTS + 1):
        try:
            text, tok_in, tok_out, llm_ms = converse(
                clients("bedrock-runtime"), SQL_MODEL_ID, system,
                prompt.user_message(question, previous), SQL_MAX_TOKENS, clock)
        except Exception as err:  # noqa: BLE001 - Bedrock refused or failed: an attempt that failed
            error = f"the model call failed: {str(err)[:300]}"
            record(n, status="error", error=error)
            previous.append({"sql": "(none)", "error": error})
            continue
        out.usage.append((SQL_MODEL_ID, tok_in, tok_out))
        try:
            reply = prompt.parse_reply(text)
        except ValueError as err:
            record(n, status="error", error=str(err), llm_ms=llm_ms, tokens=(tok_in, tok_out))
            previous.append({"sql": text[:500], "error": str(err)})
            continue
        if reply["out_of_scope"]:
            record(n, status="rejected", guard_reason="out of scope: " + reply["reason"][:200],
                   llm_ms=llm_ms, tokens=(tok_in, tok_out), out_of_scope=True)
            return finish("out_of_scope", prompt.OUT_OF_SCOPE_REPLY)
        sql = reply["sql"]
        out.sql = sql
        ok, final, reason, limited = guard.check(sql, stage)
        if not ok:
            record(n, status="rejected", sql_generated=sql, guard_reason=reason, llm_ms=llm_ms,
                   tokens=(tok_in, tok_out), error=reason)
            previous.append({"sql": sql, "error": f"the SQL guard refused it: {reason}"})
            continue
        if transform_sql:
            final = transform_sql(final)
        result = athena.run(final, stage=stage, athena=clients("athena"), clock=clock, sleep=sleep)
        out.bytes_scanned = result.bytes_scanned
        if result.status != "ok":
            record(n, status=result.status, sql_generated=sql, sql_final=final, guard_ok=True,
                   bytes_scanned=result.bytes_scanned, llm_ms=llm_ms, athena_ms=result.latency_ms,
                   tokens=(tok_in, tok_out), error=result.error)
            why = ("it ran longer than 30 seconds and was stopped: make it cheaper"
                   if result.status == "timeout" else f"Athena said: {result.error}")
            previous.append({"sql": sql, "error": why})
            continue
        out.sql, out.columns, out.rows = final, result.columns, result.rows
        out.truncated = guard.truncated(limited, len(result.rows))
        if not result.rows:
            record(n, status="empty", sql_generated=sql, sql_final=final, guard_ok=True,
                   bytes_scanned=result.bytes_scanned, llm_ms=llm_ms, athena_ms=result.latency_ms,
                   tokens=(tok_in, tok_out))
            return finish("empty", prompt.EMPTY_REPLY)
        if not answer_line:
            record(n, status="ok", sql_generated=sql, sql_final=final, guard_ok=True,
                   rows_returned=len(result.rows), truncated=out.truncated,
                   bytes_scanned=result.bytes_scanned, llm_ms=llm_ms,
                   athena_ms=result.latency_ms, tokens=(tok_in, tok_out))
            return finish("ok", "")
        try:
            line, a_in, a_out, a_ms = converse(
                clients("bedrock-runtime"), ANSWER_MODEL_ID, prompt.ANSWER_SYSTEM,
                prompt.answer_message(question, result.columns, result.rows, len(result.rows)),
                ANSWER_MAX_TOKENS, clock)
            out.usage.append((ANSWER_MODEL_ID, a_in, a_out))
        except Exception as err:  # noqa: BLE001 - the rows are fine, only the sentence is missing
            line, a_in, a_out, a_ms = (f"The query returned {len(result.rows)} rows "
                                       f"(the answer sentence failed: {str(err)[:100]}).", 0, 0, 0)
        record(n, status="ok", sql_generated=sql, sql_final=final, guard_ok=True,
               rows_returned=len(result.rows), truncated=out.truncated,
               bytes_scanned=result.bytes_scanned, llm_ms=llm_ms + a_ms,
               athena_ms=result.latency_ms,
               tokens=(tok_in + a_in, tok_out + a_out), answered=True)
        return finish("ok", " ".join(line.split()))
    return finish("failed", prompt.FAILURE_REPLY)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="python -m agent.ask", description=__doc__.split("\n")[0])
    parser.add_argument("question")
    parser.add_argument("--json", action="store_true", help="print the whole answer as JSON")
    parser.add_argument("--stage", default="beta")
    parser.add_argument("--no-log", action="store_true", help="do not write the S3 log line")
    args = parser.parse_args(argv)
    if args.stage != "beta":
        print("refused: the agent runs on beta only", file=sys.stderr)
        return 2
    result = ask(args.question, stage=args.stage, write_log=not args.no_log)
    if args.json:
        data = asdict(result)
        data["cost_usd"] = round(cost_usd(result.usage), 6)
        print(json.dumps(data, indent=2, default=str))
    else:
        print(result.answer)
        if result.sql:
            print(f"\nSQL: {result.sql}")
        for row in result.rows[:5]:
            print("  ", row)
        if len(result.rows) > 5:
            print(f"   ... {len(result.rows)} rows in all")
    return 0 if result.status in ("ok", "empty", "out_of_scope") else 1


if __name__ == "__main__":
    sys.exit(main())
