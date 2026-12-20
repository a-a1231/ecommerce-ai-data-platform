"""scripts/ai_monitoring.py: the drift bands, the search metrics and what is written (offline)."""

from __future__ import annotations

import sys
from datetime import date, datetime
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import ai_monitoring as am  # noqa: E402


def d(day):
    return date(2026, 10, day)


def test_the_baseline_is_a_week_before_or_the_earliest_date():
    assert am.compare_dates([d(1), d(2), d(9)]) == (d(9), d(2))
    assert am.compare_dates([d(3), d(1), d(6)]) == (d(6), d(1))
    assert am.compare_dates([d(6)]) == (d(6), None)
    assert am.compare_dates([]) == (None, None)


@pytest.mark.parametrize("stat,value,baseline,floor,expected", [
    ("mean", 1.84, 1.18, 0.5, True),        # +56%, and more than the floor
    ("mean", 116.0, 114.9, 5.0, False),
    ("mean", 0.0006, 0.0, 0.02, False),     # near zero: the floor holds it
    ("p95", 0.05, 0.0, 0.02, True),
    ("null_rate", 0.10, 0.02, 0.5, True),   # absolute band, the floor is not used
    ("null_rate", 0.05, 0.02, 0.0, False),
    ("p50", None, 1.0, 0.5, False),
])
def test_bands(stat, value, baseline, floor, expected):
    assert am.outside_band(stat, value, baseline, floor) is expected


def stats(day, mean):
    return {"feature": "product_return_rate_90d", "day": day.isoformat(), "null_rate": 0.0,
            "mean": mean, "p50": 0.0, "p95": 0.0}


def test_feature_rows_and_breaches():
    rows = am.feature_rows("product_features_daily", [stats(d(1), 0.0), stats(d(6), 0.5)],
                           d(6), d(1))
    assert [r["stat"] for r in rows] == list(am.STATS)
    assert [r["stat"] for r in rows if r["breach"]] == ["mean"]
    assert am.breaches(rows) == 1


def test_search_metrics_and_the_recall_floor():
    questions = [{"question": "a", "right": ["t1"]}, {"question": "b", "right": ["t9"]}]
    ranking = ["t1", "t2", "t3", "t4", "t5", "t6"]
    rows = {r["stat"]: r for r in am.search_rows(questions, "exact_cosine", lambda q: ranking)}
    assert (rows["recall@1"]["value"], rows["recall@5"]["value"]) == (0.5, 0.5)
    assert rows["recall@5"]["breach"] and not rows["recall@1"]["breach"]
    assert am.breaches(list(rows.values())) == 1


def test_a_run_replaces_its_day():
    row = {"kind": "search", "name": "x", "stat": "mrr", "value": 0.5, "baseline": None,
           "breach": False, "detail": "it's"}
    create, delete, insert = am.write_sql("beta", [row], datetime(2026, 12, 19, 21, 0, 5))
    assert "'table_type'='ICEBERG'" in create and "edp_beta_features.ai_monitoring" in create
    assert delete.endswith("where run_date = date '2026-12-19'")
    assert "'it''s'" in insert and "cast(0.5 as double), null, false" in insert


class NoDomain:
    def client(self, name):
        assert name == "opensearch"
        return self

    def describe_domain(self, DomainName):  # noqa: N803 (boto3's name)
        error = Exception("gone")
        error.response = {"Error": {"Code": "ResourceNotFoundException"}}
        raise error


def test_no_domain_is_logged_and_not_an_error():
    said = []
    assert am.domain_client(NoDomain(), "beta", "bucket", said.append) is None
    assert said == ["no domain: search scored with exact cosine on the stored vectors"]


def test_airflow_has_the_script_and_the_questions():
    compose = (ROOT / "airflow" / "docker-compose.yaml").read_text()
    assert "../eval/search_questions.csv:/opt/airflow/repo/eval/search_questions.csv:ro" in compose
    assert "ai_monitoring.py" in (ROOT / "airflow" / "dags" / "ai_monitoring.py").read_text()
