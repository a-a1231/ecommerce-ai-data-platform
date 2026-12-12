"""The two senders behind the alarms: Silver's freshness metric and Airflow's failure message."""
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

import dq_alerts

sys.path.insert(0, "airflow/dags")
import edp_alerts  # noqa: E402


def test_publish_fresh_puts_one_datum_for_orders():
    client = MagicMock()
    dq_alerts.publish_fresh("beta", "orders", client=client)
    (call,) = client.put_metric_data.call_args_list
    assert call.kwargs["Namespace"] == dq_alerts.NAMESPACE  # the namespace the job role may write
    assert call.kwargs["MetricData"][0]["MetricName"] == dq_alerts.FRESHNESS_METRIC


def test_publish_fresh_skips_other_tables_and_never_raises():
    client = MagicMock()
    dq_alerts.publish_fresh("beta", "payments", client=client)
    client.put_metric_data.assert_not_called()
    client.put_metric_data.side_effect = RuntimeError("no network")
    dq_alerts.publish_fresh("beta", "orders", client=client)  # must not raise


def _context(map_index=-1):
    ti = SimpleNamespace(dag_id="silver_gold", task_id="silver_orders", try_number=4,
                         map_index=map_index, log_url="http://airflow/log")
    return {"task_instance": ti, "run_id": "manual__1", "exception": ValueError("boom")}


def test_failure_message_is_tagged_medium_and_names_the_task():
    subject, body = edp_alerts.message(_context())
    assert subject.startswith("[MEDIUM] ") and "silver_gold.silver_orders" in subject
    assert "\n" not in subject and len(subject) <= 100
    assert body.startswith("[MEDIUM]") and "boom" in body and "manual__1" in body
    assert "silver_backfill[3]" in edp_alerts.message(
        _context(map_index=3) | {"task_instance": SimpleNamespace(
            dag_id="backfill_silver", task_id="silver_backfill", try_number=11, map_index=3,
            log_url="x")})[0]


def test_notify_failure_publishes_to_the_stage_topic_and_never_raises():
    client = MagicMock()
    edp_alerts.notify_failure(_context(), client=client)
    (call,) = client.publish.call_args_list
    assert call.kwargs["TopicArn"].endswith(":edp-beta-alerts")
    assert call.kwargs["Subject"].startswith("[MEDIUM]")
    client.publish.side_effect = RuntimeError("AccessDenied")
    edp_alerts.notify_failure(_context(), client=client)  # a failed alert never changes a task
