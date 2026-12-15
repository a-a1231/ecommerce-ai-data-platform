"""Score table search against the eval questions (Day 10, Task 7).

    .venv/bin/python scripts/score_search.py [--questions eval/search_questions.csv]
                                             [--bucket edp-beta-silver-<account>]
                                             [--out-dir docs/numbers]

Reads the 21 profiles from s3://<silver>/_metadata/embeddings/profiles.jsonl (text and stored
vectors). Two rankers, each ranking all 21 tables for every question:
  vector  cosine of the question's Titan V2 vector (same model, dims and normalize as the profiles,
          config/metadata/embedding.json, via glue/metadata_embed.embed) and the stored vector
  bm25    keyword baseline over the profile text (Okapi BM25, k1=1.5, b=0.75; lower-cased words,
          snake_case split into words, no stemming, no stop words)
A question is answered when any of its right_tables is in the top k. Per ranker, overall and for
easy and hard questions: recall@1, recall@5 and MRR (1 / rank of the best-ranked right table).
Writes <out-dir>/p3-search-eval.csv (one line per question) and p3-search-eval.md (the summary) and
prints the summary. Needs AWS credentials: S3 to read the profiles, Bedrock to embed the questions
(41 short texts, a fraction of a cent).
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import re
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "glue"))
import metadata_embed as me  # noqa: E402  (the Titan call and its checks)

ACCOUNT = "496744632397"
QUESTIONS = ROOT / "eval" / "search_questions.csv"
CONFIG_PATH = ROOT / "config" / "metadata" / "embedding.json"
OUT_DIR = ROOT / "docs" / "numbers"
PROFILES_KEY = "_metadata/embeddings/profiles.jsonl"
KS = (1, 5)
RANKERS = ("vector", "bm25")
KINDS = ("easy", "hard")
K1, B = 1.5, 0.75


CHECK_NOTE = """## Check against the OpenSearch app

Before scoring, the vector ranker was run on the four questions saved in `p3-search-app.md`
(cosine = 2 * score - 1). The three answerable ones (refund amounts, order cancelled, daily
revenue) gave the same top 5 order and cosines within 0.0001 of OpenSearch: same vectors, so no
stale index. The weather question differs: every table scores about the same (cosine about 0.08)
and Lucene HNSW is approximate on near-ties, so OpenSearch left out `silver.orders`, which exact
cosine ranks first. So the exact-cosine scores here equal the app's for answerable questions and
are an upper bound at most."""


class EvalError(Exception):
    pass


# ---------- inputs ----------
def read_questions(path: Path, table_ids: set) -> list:
    """[{id, question, right (list), kind}]; raises EvalError for a right table that has no profile,
    an unknown kind, an empty list, or a table no question covers."""
    rows = list(csv.DictReader(path.open(newline="", encoding="utf-8")))
    questions = []
    for row in rows:
        right = [t.strip() for t in row["right_tables"].split(";") if t.strip()]
        if not right:
            raise EvalError(f"{row['id']}: right_tables is empty")
        unknown = [t for t in right if t not in table_ids]
        if unknown:
            raise EvalError(f"{row['id']}: no profile for {', '.join(unknown)}")
        if row["kind"] not in KINDS:
            raise EvalError(f"{row['id']}: kind {row['kind']!r} is not one of {KINDS}")
        questions.append({"id": row["id"], "question": row["question"], "right": right,
                          "kind": row["kind"]})
    missing = table_ids - {t for q in questions for t in q["right"]}
    if missing:
        raise EvalError(f"no question covers {', '.join(sorted(missing))}")
    return questions


def read_profiles(s3, bucket: str) -> list:
    body = s3.get_object(Bucket=bucket, Key=PROFILES_KEY)["Body"].read().decode("utf-8")
    return [json.loads(line) for line in body.splitlines() if line.strip()]


# ---------- rankers ----------
def cosine(a: list, b: list) -> float:
    dot = sum(x * y for x, y in zip(a, b, strict=True))
    na, nb = math.sqrt(sum(x * x for x in a)), math.sqrt(sum(y * y for y in b))
    return dot / (na * nb) if na and nb else 0.0


def tokens(text: str) -> list:
    return re.findall(r"[a-z0-9]+", text.lower())


class Bm25:
    def __init__(self, docs: dict):
        """docs: {id: text}."""
        self.tf = {i: Counter(tokens(t)) for i, t in docs.items()}
        self.len = {i: sum(c.values()) for i, c in self.tf.items()}
        self.avg = sum(self.len.values()) / len(docs)
        df = Counter(w for c in self.tf.values() for w in c)
        n = len(docs)
        self.idf = {w: math.log(1 + (n - d + 0.5) / (d + 0.5)) for w, d in df.items()}

    def score(self, doc_id: str, query: str) -> float:
        tf, length = self.tf[doc_id], self.len[doc_id]
        total = 0.0
        for w in set(tokens(query)):
            f = tf.get(w, 0)
            if f:
                total += self.idf[w] * f * (K1 + 1) / (f + K1 * (1 - B + B * length / self.avg))
        return total


def rank(scores: dict) -> list:
    """Table ids best first; ties keep the id order, so a question no word matches has no luck."""
    return sorted(scores, key=lambda i: (-scores[i], i))


def rank_vector(profiles: list, qvec: list) -> list:
    return rank({p["id"]: cosine(qvec, p["vector"]) for p in profiles})


def rank_bm25(bm25: Bm25, ids: list, question: str) -> list:
    return rank({i: bm25.score(i, question) for i in ids})


# ---------- scoring ----------
def best_rank(ranking: list, right: list) -> int:
    return min(ranking.index(t) for t in right) + 1


def score_rows(questions: list, rankings: dict) -> list:
    """One dict per question with, for each ranker, the best right rank and the top 5."""
    rows = []
    for q in questions:
        row = {"id": q["id"], "kind": q["kind"], "question": q["question"],
               "right_tables": ";".join(q["right"])}
        for name in RANKERS:
            ranking = rankings[name][q["id"]]
            row[f"{name}_rank"] = best_rank(ranking, q["right"])
            row[f"{name}_top5"] = ";".join(ranking[:5])
        rows.append(row)
    return rows


def metrics(rows: list, name: str) -> dict:
    n = len(rows)
    if not n:
        return {"n": 0, **{f"recall@{k}": 0.0 for k in KS}, "mrr": 0.0}
    ranks = [r[f"{name}_rank"] for r in rows]
    return {"n": n, **{f"recall@{k}": sum(x <= k for x in ranks) / n for k in KS},
            "mrr": sum(1 / x for x in ranks) / n}


def summarize(rows: list) -> dict:
    groups = {"overall": rows, **{k: [r for r in rows if r["kind"] == k] for k in KINDS}}
    return {name: {g: metrics(rs, name) for g, rs in groups.items()} for name in RANKERS}


def summary_md(summary: dict, rows: list, model: str) -> str:
    lines = ["# Table search quality (Day 10, Task 7)", "",
             f"{len(rows)} questions against the 21 table profiles. A question is answered when "
             f"any of its right tables is in the top k. `vector` = cosine on {model} vectors; "
             "`bm25` = keyword baseline on the profile text.", "",
             "| ranker | questions | n | recall@1 | recall@5 | MRR |",
             "|---|---|---:|---:|---:|---:|"]
    for name in RANKERS:
        for group, m in summary[name].items():
            lines.append(f"| {name} | {group} | {m['n']} | {m['recall@1']:.2f} | "
                         f"{m['recall@5']:.2f} | {m['mrr']:.3f} |")
    misses = [r for r in rows if r["vector_rank"] > 5]
    lines += ["", f"Questions the vector search misses in the top 5: {len(misses)}"]
    lines += [f"- {r['id']} ({r['kind']}): {r['question']} -> right {r['right_tables']}; "
              f"best right rank {r['vector_rank']}" for r in misses]
    lines += ["", CHECK_NOTE]
    return "\n".join(lines) + "\n"


def write_outputs(rows: list, summary: dict, out_dir: Path, model: str) -> list:
    out_dir.mkdir(parents=True, exist_ok=True)
    csv_path, md_path = out_dir / "p3-search-eval.csv", out_dir / "p3-search-eval.md"
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    md_path.write_text(summary_md(summary, rows, model), encoding="utf-8")
    return [csv_path, md_path]


# ---------- the command line ----------
def run(questions: list, profiles: list, embed_question) -> tuple:
    """(rows, summary). embed_question(text) -> vector."""
    ids = [p["id"] for p in profiles]
    bm25 = Bm25({p["id"]: p["text"] for p in profiles})
    rankings = {"vector": {}, "bm25": {}}
    for q in questions:
        rankings["vector"][q["id"]] = rank_vector(profiles, embed_question(q["question"]))
        rankings["bm25"][q["id"]] = rank_bm25(bm25, ids, q["question"])
    rows = score_rows(questions, rankings)
    return rows, summarize(rows)


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--questions", type=Path, default=QUESTIONS)
    p.add_argument("--bucket", default=f"edp-beta-silver-{ACCOUNT}")
    p.add_argument("--out-dir", type=Path, default=OUT_DIR)
    return p.parse_args(argv)


def main(argv=None) -> int:
    import boto3
    from botocore.config import Config
    args = parse_args(argv)
    config = json.loads(CONFIG_PATH.read_text())
    try:
        profiles = read_profiles(boto3.client("s3"), args.bucket)
        for p in profiles:
            if p.get("model") != config["model_id"] or p.get("dims") != config["dims"]:
                raise EvalError(f"{p['id']}: embedded with {p.get('model')} / {p.get('dims')}, "
                                f"the config says {config['model_id']} / {config['dims']}")
        questions = read_questions(args.questions, {p["id"] for p in profiles})
        bedrock = boto3.client("bedrock-runtime", region_name=config["region"],
                               config=Config(retries={"max_attempts": 8, "mode": "adaptive"}))
        tokens_used = [0]

        def embed_question(text):
            vector, n = me.embed(bedrock, config, text)
            tokens_used[0] += n
            return vector

        rows, summary = run(questions, profiles, embed_question)
    except (EvalError, me.ProfileError) as err:
        print(f"error: {err}", file=sys.stderr)
        return 1
    paths = write_outputs(rows, summary, args.out_dir, config["model_id"])
    print((paths[1]).read_text())
    print(f"embedding cost: {tokens_used[0]} tokens, ${me.cost_usd(tokens_used[0], config)}")
    print("wrote " + ", ".join(str(p) for p in paths))
    return 0


if __name__ == "__main__":
    sys.exit(main())
