"""The one data quality metric, for every layer.

CloudWatch EDP/DataQuality / DQIssues with the dimensions Layer and Level only: 3 x 2 = 6 metrics
at most (the free tier has 10). Which stage, table and rule is in _dq_results and _quarantine.

The Glue jobs ship this file with --extra-py-files. For Gold, Airflow runs it after dbt build:
    python dq_alerts.py <target/run_results.json>
"""

import json
import sys

NAMESPACE = "EDP/DataQuality"
METRIC = "DQIssues"
REGION = "us-east-1"
CRITICAL = "critical"
WARNING = "warning"
PASSED = "Passed"
# Freshness: the Silver job puts a 1 here when a nightly load of one of these tables succeeds; the
# alarm (infra/stacks/orchestration.py) fires when none arrives for 26 h. Same namespace as the DQ
# metric, so the job role needs nothing new. One metric per stage and table, so only the tables
# someone alarms on.
FRESHNESS_METRIC = "SilverLoadSuccess"
FRESHNESS_TABLES = ("orders",)


def count_issues(results):
    """[(level, outcome)] -> (critical, warning): how many rules did not pass at each level."""
    failed = [level for level, outcome in results if outcome != PASSED]
    return failed.count(CRITICAL), failed.count(WARNING)


def run_results_counts(run_results):
    """(critical, warning) from dbt's run_results.json: errors and failures are critical."""
    statuses = [r.get("status") for r in run_results.get("results", [])]
    critical = sum(s in ("error", "fail", "runtime error") for s in statuses)
    return critical, statuses.count("warn")


def metric_data(layer, critical, warning):
    """One datum per level with a count above 0."""
    return [
        {"MetricName": METRIC,
         "Dimensions": [{"Name": "Layer", "Value": layer}, {"Name": "Level", "Value": level}],
         "Value": count, "Unit": "Count"}
        for level, count in ((CRITICAL, critical), (WARNING, warning)) if count > 0
    ]


def publish(layer, critical, warning, client=None):
    """Put the counts, if any. Never raises: an alert that cannot be sent must not change
    whether the load passes."""
    data = metric_data(layer, critical, warning)
    if not data:
        return
    try:
        if client is None:
            import boto3

            client = boto3.client("cloudwatch", region_name=REGION)
        client.put_metric_data(Namespace=NAMESPACE, MetricData=data)
    except Exception as err:
        print(f"DQ metric not sent ({layer}: {critical} critical, {warning} warning): {err}")


def freshness_data(stage, table):
    """The success datum, or [] for a table nobody alarms on."""
    if table not in FRESHNESS_TABLES:
        return []
    return [{"MetricName": FRESHNESS_METRIC,
             "Dimensions": [{"Name": "Stage", "Value": stage}, {"Name": "Table", "Value": table}],
             "Value": 1, "Unit": "Count"}]


def publish_fresh(stage, table, client=None):
    """Never raises, like publish: a metric that cannot be sent must not fail a good load."""
    data = freshness_data(stage, table)
    if not data:
        return
    try:
        if client is None:
            import boto3

            client = boto3.client("cloudwatch", region_name=REGION)
        client.put_metric_data(Namespace=NAMESPACE, MetricData=data)
    except Exception as err:
        print(f"freshness metric not sent ({stage} {table}): {err}")


def main(argv):
    """Gold. Exits 0 whatever happens: the DAG task keeps dbt's own exit code."""
    try:
        with open(argv[0]) as handle:
            critical, warning = run_results_counts(json.load(handle))
    except (IndexError, OSError, ValueError) as err:
        print(f"DQ metric not sent, no usable run_results.json: {err}")
        return 0
    print(f"dbt: {critical} critical, {warning} warning")
    publish("gold", critical, warning)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
