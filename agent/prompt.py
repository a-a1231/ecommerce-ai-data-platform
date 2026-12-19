"""Build the prompt for the SQL writer and the answer writer (Day 13, Task 6).

Only semantic YAML text goes to the model (names, types, descriptions, rules, sample SQL): never
data rows. The answer writer sees at most the first 20 result rows.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import yaml

PROMPT_VERSION = "text2sql_v1"
PROMPT_FILE = Path(__file__).resolve().parents[1] / "prompts" / f"{PROMPT_VERSION}.txt"
ANSWER_ROWS = 20
OUT_OF_SCOPE_REPLY = "I can't answer that from the available data."
FAILURE_REPLY = "I couldn't produce a safe, working query for that question."
EMPTY_REPLY = "The query ran but returned no rows."

ANSWER_SYSTEM = (
    "You write the one-sentence answer of a data assistant. You get the question and the first "
    "rows "
    "of the query result (CSV, header first). Answer in ONE short sentence, using only numbers and "
    "names shown in the rows; never invent or estimate. Name each value with its label, round "
    "percentages to one decimal and money to cents (never scientific notation), and for many "
    "rows mention the top 5 only. Finish the sentence. If there are more rows than shown, say it "
    "is based on the first rows. Money is in US dollars."
)


def slim(doc: dict) -> str:
    """One table as YAML text for the prompt: no synonyms, no samples, no PII bookkeeping."""
    out = {"table": doc["table"], "description": doc["description"], "grain": doc["grain"],
           "columns": []}
    for col in doc["columns"]:
        item = {"name": col["name"], "type": col["type"], "description": col["description"]}
        if col.get("allowed_values"):
            item["allowed_values"] = col["allowed_values"]
        if col.get("masked") == "hashed":
            item["note"] = "hashed id: count, group and join only"
        out["columns"].append(item)
    for key in ("joins", "definitions", "rules"):
        if doc.get(key):
            out[key] = doc[key]
    return yaml.safe_dump(out, sort_keys=False, width=100, allow_unicode=True)


def system_prompt(retrieval, semantic: dict) -> str:
    schema = "\n---\n".join(slim(semantic[t]) for t in retrieval.tables)
    examples = "\n\n".join(f"Question: {s['question']}\nSQL: {s['sql']}" for s in retrieval.samples)
    text = PROMPT_FILE.read_text()  # str.replace, not format(): the template holds JSON braces
    for key, value in (("{table_count}", str(len(retrieval.tables))), ("{schema}", schema),
                       ("{examples}", examples or "(none)")):
        text = text.replace(key, value)
    return text


def user_message(question: str, previous: list | None = None) -> str:
    """The question, plus the failed attempts (their SQL and error) when this is a retry."""
    text = f"Question: {question}"
    for attempt in previous or []:
        text += (f"\n\nYour previous SQL:\n{attempt['sql']}\nIt failed: {attempt['error']}\n"
                 "Write a corrected query as the same JSON object.")
    return text


def parse_reply(text: str) -> dict:
    """The model's JSON reply as {"out_of_scope", "reason", "sql"}; ValueError if it is not one."""
    body = text.strip()
    body = re.sub(r"^```(?:json)?\s*|\s*```$", "", body)
    try:
        data = json.loads(body)
    except json.JSONDecodeError:
        match = re.search(r"\{.*\}", body, re.S)  # a sentence around the object
        if not match:
            raise ValueError("the reply was not valid JSON") from None
        try:
            data = json.loads(match.group(0))
        except json.JSONDecodeError:
            raise ValueError("the reply was not valid JSON") from None
    if not isinstance(data, dict) or not isinstance(data.get("out_of_scope"), bool):
        raise ValueError("the reply must be a JSON object with a boolean out_of_scope")
    sql, reason = data.get("sql", ""), data.get("reason", "")
    if not isinstance(sql, str) or not isinstance(reason, str):
        raise ValueError("sql and reason must be strings")
    if not data["out_of_scope"] and not sql.strip():
        raise ValueError("the reply has no sql")
    return {"out_of_scope": data["out_of_scope"], "reason": reason, "sql": sql.strip()}


def answer_message(question: str, columns: list, rows: list, total_rows: int) -> str:
    """CSV of at most the first 20 rows for the answer writer."""
    import csv
    import io

    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(columns)
    writer.writerows(rows[:ANSWER_ROWS])
    note = (f"\n(only the first {ANSWER_ROWS} of {total_rows} rows are shown)"
            if total_rows > ANSWER_ROWS else "")
    return f"Question: {question}\n\nRows:\n{buf.getvalue()}{note}"
