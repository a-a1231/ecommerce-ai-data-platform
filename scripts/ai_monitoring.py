"""AI monitoring, weekly (Airflow DAG ai_monitoring). Beta only.

    .venv/bin/python scripts/ai_monitoring.py [--stage beta] [--dry-run]

Feature drift: for every feature of the two daily feature tables, the null rate, mean, p50 and p95
of the newest feature_date against the date 7 days earlier (the earliest date while the history is
shorter than that). Search quality: recall@1, recall@5 and MRR on eval/search_questions.csv. With
the search domain up it asks OpenSearch (ranker "opensearch"); without it, exact cosine on the
stored profile vectors (ranker "exact_cosine", the Day 10 method, an upper bound). The domain is
never created here: it is billed by the hour.

Every number goes to the Iceberg table edp_<stage>_features.ai_monitoring (a rerun of a day replaces
that day's rows). One CloudWatch metric, EDP/AI MonitoringBreaches, counts the features outside
their band plus 1 when recall@5 is below 0.90; the alarm edp-<stage>-medium-ai-monitoring fires
when it is above 0.
"""

from __future__ import annotations

import argparse
import sys
import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "glue"))
sys.path.insert(0, str(ROOT / "scripts"))
import score_search  # noqa: E402  (questions, profiles, the exact-cosine ranker and the metrics)
import search_index  # noqa: E402  (the signed OpenSearch client)

ACCOUNT, REGION = score_search.ACCOUNT, search_index.REGION
NAMESPACE, METRIC = "EDP/AI", "MonitoringBreaches"  # infra/stacks/orchestration.py reads them
TABLE = "ai_monitoring"
MIN_RECALL_AT_5 = 0.90
STATS = ("null_rate", "mean", "p50", "p95")
NULL_RATE_BAND = 0.05  # absolute change
RELATIVE_BAND = 0.25  # of the baseline value, for mean, p50 and p95 ...
# ... but never tighter than this, so a value near zero does not alarm on noise
FEATURES = {
    "customer_features_daily": {"order_count_30d": 0.5, "avg_order_value_90d": 5.0,
                                "return_rate_90d": 0.02, "days_since_last_order": 1.0},
    "product_features_daily": {"product_return_rate_90d": 0.02},
}


# ---------- feature drift ----------
def compare_dates(dates: list) -> tuple:
    """(current, baseline) from the feature dates that exist; baseline None with fewer than two."""
    if not dates:
        return None, None
    current = max(dates)
    week_before = current - timedelta(days=7)
    older = [d for d in dates if d < current]
    if week_before in older:
        return current, week_before
    return current, min(older) if older else None


def stats_sql(database: str, table: str, days: list) -> str:
    selects = []
    for feature in FEATURES[table]:
        selects.append(
            f"select '{feature}' as feature, cast(feature_date as varchar) as day, "
            f"cast(count_if({feature} is null) as double) / count(*) as null_rate, "
            f"avg(cast({feature} as double)) as mean, "
            f"approx_percentile(cast({feature} as double), 0.5) as p50, "
            f"approx_percentile(cast({feature} as double), 0.95) as p95 "
            f"from {database}.{table} "
            f"where feature_date in ({', '.join(f'date {d.isoformat()!r}' for d in days)}) "
            "group by feature_date"
        )
    return " union all ".join(selects)


def outside_band(stat: str, value, baseline, floor: float) -> bool:
    if value is None or baseline is None:  # an all-null column: null_rate is what reports it
        return False
    if stat == "null_rate":
        return abs(value - baseline) > NULL_RATE_BAND
    return abs(value - baseline) > max(RELATIVE_BAND * abs(baseline), floor)


def feature_rows(table: str, stats: list, current: date, baseline: date) -> list:
    """One monitoring row per feature and stat. `stats`: the rows of stats_sql."""
    by_key = {(r["feature"], r["day"]): r for r in stats}
    rows = []
    for feature, floor in FEATURES[table].items():
        now = by_key[(feature, current.isoformat())]
        then = by_key[(feature, baseline.isoformat())]
        for stat in STATS:
            value, base = now[stat], then[stat]
            rows.append({"kind": "feature", "name": f"{table}.{feature}", "stat": stat,
                         "value": value, "baseline": base,
                         "breach": outside_band(stat, value, base, floor),
                         "detail": f"{current} against {baseline}"})
    return rows


# ---------- search quality ----------
def search_rows(questions: list, ranker: str, rank) -> list:
    """recall@1, recall@5 and MRR. rank(question) -> table ids, best first."""
    ranks = []
    for q in questions:
        ranking = rank(q["question"])
        found = [ranking.index(t) for t in q["right"] if t in ranking]
        ranks.append({"x_rank": min(found) + 1 if found else len(ranking) + 1})
    metrics = score_search.metrics(ranks, "x")
    return [{"kind": "search", "name": ranker, "stat": stat, "value": metrics[stat],
             "baseline": MIN_RECALL_AT_5 if stat == "recall@5" else None,
             "breach": stat == "recall@5" and metrics[stat] < MIN_RECALL_AT_5,
             "detail": f"{len(questions)} questions"}
            for stat in ("recall@1", "recall@5", "mrr")]


def domain_client(session, stage: str, profiles_bucket: str, log=print):
    """A client for the search domain with the index loaded, or None when there is no domain."""
    try:
        endpoint = search_index.domain_endpoint(
            session.client("opensearch"), search_index.domain_name(stage))
    except search_index.SearchError as err:
        code = getattr(err.__cause__, "response", {}).get("Error", {}).get("Code")
        if code == "ResourceNotFoundException" or "being deleted" in str(err):
            log("no domain: search scored with exact cosine on the stored vectors")
            return None
        raise
    client = search_index.Client(endpoint, session.get_credentials().get_frozen_credentials())
    config = search_index.load_config()
    if client.request("HEAD", f"/{search_index.INDEX}", ok=(200, 404))[0] == 404:
        log("; ".join(search_index.cmd_create(client, config)))
    log("; ".join(search_index.cmd_load(client, session.client("s3"), config, profiles_bucket)))
    client.request("POST", f"/{search_index.INDEX}/_refresh")
    return client


def score_search_quality(session, stage: str, log=print) -> list:
    from botocore.config import Config

    bucket = f"edp-{stage}-silver-{ACCOUNT}"
    config = search_index.load_config()
    profiles = score_search.read_profiles(session.client("s3"), bucket)
    questions = score_search.read_questions(score_search.QUESTIONS, {p["id"] for p in profiles})
    bedrock = session.client("bedrock-runtime",
                             config=Config(retries={"max_attempts": 8, "mode": "adaptive"}))
    client = domain_client(session, stage, bucket, log)
    if client is None:
        def rank(question):
            vector, _ = search_index.me.embed(bedrock, config, question)
            return score_search.rank_vector(profiles, vector)

        return search_rows(questions, "exact_cosine", rank)

    def rank(question):
        hits = search_index.search_hits(client, bedrock, config, question, k=len(profiles))
        return [hit["id"] for hit in hits]

    return search_rows(questions, "opensearch", rank)


# ---------- Athena, the table, the metric ----------
def athena_rows(athena, sql: str, workgroup: str, sleep=time.sleep) -> list:
    query = athena.start_query_execution(QueryString=sql, WorkGroup=workgroup)["QueryExecutionId"]
    while True:
        status = athena.get_query_execution(QueryExecutionId=query)["QueryExecution"]["Status"]
        if status["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        sleep(1)
    if status["State"] != "SUCCEEDED":
        raise RuntimeError(f"Athena {status['State']}: {status.get('StateChangeReason')}")
    out, header = [], None
    for page in athena.get_paginator("get_query_results").paginate(QueryExecutionId=query):
        for row in page["ResultSet"]["Rows"]:
            values = [cell.get("VarCharValue") for cell in row["Data"]]
            if header is None:
                header = values
            else:
                out.append(dict(zip(header, values, strict=True)))
    return out


def read_feature_drift(athena, stage: str, log=print) -> list:
    database, workgroup, rows = f"edp_{stage}_features", f"edp-{stage}-dbt", []
    for table in FEATURES:
        sql = f"select distinct cast(feature_date as varchar) as day from {database}.{table}"
        days = [date.fromisoformat(r["day"]) for r in athena_rows(athena, sql, workgroup)]
        current, baseline = compare_dates(days)
        if baseline is None:
            log(f"{table}: fewer than two feature dates, no drift to measure")
            continue
        stats = athena_rows(athena, stats_sql(database, table, [current, baseline]), workgroup)
        for row in stats:
            row.update({s: None if row.get(s) is None else float(row[s]) for s in STATS})
        rows += feature_rows(table, stats, current, baseline)
    return rows


def _literal(value) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float):
        return f"cast({value!r} as double)"
    return "'" + str(value).replace("'", "''") + "'"


def write_sql(stage: str, rows: list, now: datetime) -> list:
    """The statements that store one run: create the table, clear the day, insert."""
    table = f"edp_{stage}_features.{TABLE}"
    day = f"date '{now.date().isoformat()}'"
    stamp = f"timestamp '{now:%Y-%m-%d %H:%M:%S}'"
    values = ", ".join(
        f"({day}, {stamp}, " + ", ".join(_literal(r[c]) for c in (
            "kind", "name", "stat", "value", "baseline", "breach", "detail")) + ")"
        for r in rows)
    return [
        f"create table if not exists {table} (run_date date, run_ts timestamp, kind string, "
        "name string, stat string, value double, baseline double, breach boolean, detail string) "
        f"location 's3://edp-{stage}-gold-{ACCOUNT}/monitoring/{TABLE}/' "
        "tblproperties ('table_type'='ICEBERG')",
        f"delete from {table} where run_date = {day}",
        f"insert into {table} values {values}",
    ]


def breaches(rows: list) -> int:
    """Features outside their band (a feature counts once), plus 1 for a low recall@5."""
    return len({(r["kind"], r["name"]) for r in rows if r["breach"]})


def main(argv=None) -> int:
    import boto3

    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--stage", default="beta", choices=["beta"])
    parser.add_argument("--dry-run", action="store_true", help="print, write nothing")
    args = parser.parse_args(argv)

    def log(message):
        print(f"[{datetime.now(UTC):%H:%M:%S}] {message}", flush=True)

    session = boto3.Session(region_name=REGION)
    athena = session.client("athena")
    rows = read_feature_drift(athena, args.stage, log) + score_search_quality(
        session, args.stage, log)
    for r in rows:
        value = "null" if r["value"] is None else f"{r['value']:.4f}"
        base = "null" if r["baseline"] is None else f"{r['baseline']:.4f}"
        log(f"{r['name']} {r['stat']} = {value} (baseline {base})"
            f"{'  BREACH' if r['breach'] else ''} [{r['detail']}]")
    count = breaches(rows)
    log(f"breaches: {count}")
    if args.dry_run:
        return 0
    for sql in write_sql(args.stage, rows, datetime.now(UTC).replace(tzinfo=None)):
        athena_rows(athena, sql, f"edp-{args.stage}-dbt")
    session.client("cloudwatch").put_metric_data(
        Namespace=NAMESPACE, MetricData=[{"MetricName": METRIC, "Value": count, "Unit": "Count"}])
    log(f"wrote {len(rows)} rows to edp_{args.stage}_features.{TABLE} and {NAMESPACE} {METRIC}")
    return 0  # a breach is the alarm's job, not a failed run


if __name__ == "__main__":
    sys.exit(main())
