"""Pick the semantic YAML a question needs (Day 13, Task 6): deterministic word overlap, no model.

    r = retrieve("Which 5 product categories sold the most units?", semantic=load_semantic())
    r.tables     # the top 3 tables, then the tables they join to (names, in order)
    r.samples    # the 2 best matching sample SQLs whose tables are all in r.tables

Score of a table = sum over the question's distinct words of the best weight that word has in the
table's text: 3 for a synonym word or a word of the table name, 2 for a column name word, 1 for a
word of the description or grain, 0.5 for a word of a column description. Ties break by table
name, so the same question always gives the same answer.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path

import yaml

SEMANTIC_DIR = Path(__file__).resolve().parents[1] / "semantic"
TOP_TABLES = 3
TOP_SAMPLES = 2
STOP = frozenset("""a an the of for in on at to by with and or is are was were be been do does did
how many much what which who whom when where why show me us our we i my your give list tell get
from per
each every all any top most more less than that this those these it its as can could would should
there their them has have had not no vs versus between into over under about also""".split())
W_SYNONYM, W_NAME, W_COLUMN, W_TEXT, W_COLUMN_TEXT = 3.0, 3.0, 2.0, 1.0, 0.5


def stem(word: str) -> str:
    """Cheap plural/ending folding: orders -> order, categories -> category, selling -> sell."""
    for end, new in (("ies", "y"), ("sses", "ss"), ("ing", ""), ("es", ""), ("s", "")):
        if word.endswith(end) and len(word) - len(end) + len(new) >= 3:
            if end == "es" and not word.endswith(("ches", "shes", "xes", "zes")):
                continue
            return word[: len(word) - len(end)] + new
    return word


def words(text: str) -> list:
    return [stem(w) for w in re.findall(r"[a-z0-9]+", str(text).lower()) if w not in STOP]


def load_semantic(folder: Path | None = None) -> dict:
    docs = {}
    for path in sorted((folder or SEMANTIC_DIR).glob("*.yaml")):
        doc = yaml.safe_load(path.read_text())
        docs[doc["table"]] = doc
    if not docs:
        raise FileNotFoundError(f"no semantic/*.yaml in {folder or SEMANTIC_DIR}")
    return docs


def table_weights(doc: dict) -> dict:
    """{word: weight} for one table (the best weight a word gets)."""
    best: dict = {}

    def add(text, weight):
        for w in words(text):
            best[w] = max(best.get(w, 0.0), weight)

    for synonym in doc.get("synonyms", []):
        add(synonym, W_SYNONYM)
    add(doc["table"].replace("_", " "), W_NAME)
    for column in doc["columns"]:
        add(column["name"].replace("_", " "), W_COLUMN)
        add(column.get("description", ""), W_COLUMN_TEXT)
    add(doc.get("description", ""), W_TEXT)
    add(doc.get("grain", ""), W_TEXT)
    return best


def score(question_words: set, weights: dict) -> float:
    return sum(weights.get(w, 0.0) for w in question_words)


@dataclass
class Retrieval:
    question: str
    tables: list = field(default_factory=list)  # top tables first, then the joined ones
    top: list = field(default_factory=list)  # the top-3 names with their scores
    samples: list = field(default_factory=list)  # [{"table", "question", "sql"}]


def retrieve(question: str, semantic: dict | None = None) -> Retrieval:
    semantic = semantic or load_semantic()
    q = set(words(question))
    scored = sorted(((-score(q, table_weights(d)), name) for name, d in semantic.items()))
    top = [(name, -s) for s, name in scored[:TOP_TABLES]]
    tables = [name for name, _ in top]
    for name in list(tables):
        for join in semantic[name].get("joins", []):
            if join["to"] in semantic and join["to"] not in tables:
                tables.append(join["to"])
    candidates = []
    for name in sorted(semantic):
        for sample in semantic[name].get("samples", []):
            text = set(words(sample["question"])) | set(words(name.replace("_", " ")))
            overlap = len(q & text) / (len(text) or 1)
            used = set(re.findall(r"\b[a-z_]+\b", sample["sql"].lower())) & set(semantic)
            if used <= set(tables) and q & text:
                candidates.append(
                    (-len(q & text), -overlap, name, sample["question"], sample["sql"]))
    candidates.sort()
    samples = [{"table": t, "question": sq, "sql": sql}
               for *_, t, sq, sql in candidates[:TOP_SAMPLES]]
    return Retrieval(question, tables, top, samples)
