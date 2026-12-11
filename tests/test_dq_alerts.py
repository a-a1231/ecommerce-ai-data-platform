"""glue/dq_alerts.py: the one data quality metric and dbt's run_results.json. No AWS."""

from __future__ import annotations

import json
from unittest.mock import MagicMock

import dq_alerts


def sent(client):
    return [
        (d["Dimensions"], d["Value"])
        for call in client.put_metric_data.call_args_list
        for d in call.kwargs["MetricData"]
    ]


def dims(layer, level):
    return [{"Name": "Layer", "Value": layer}, {"Name": "Level", "Value": level}]


def test_one_datum_per_level_with_only_layer_and_level():
    client = MagicMock()
    dq_alerts.publish("silver", 2, 1, client=client)
    (call,) = client.put_metric_data.call_args_list
    assert call.kwargs["Namespace"] == "EDP/DataQuality"
    assert {d["MetricName"] for d in call.kwargs["MetricData"]} == {"DQIssues"}
    assert sent(client) == [(dims("silver", "critical"), 2), (dims("silver", "warning"), 1)]


def test_nothing_is_put_at_zero():
    client = MagicMock()
    dq_alerts.publish("bronze", 0, 0, client=client)
    client.put_metric_data.assert_not_called()
    dq_alerts.publish("bronze", 0, 3, client=client)
    assert sent(client) == [(dims("bronze", "warning"), 3)]


def test_a_failing_put_never_raises(capsys):
    client = MagicMock()
    client.put_metric_data.side_effect = RuntimeError("denied")
    dq_alerts.publish("gold", 1, 0, client=client)
    assert "DQ metric not sent" in capsys.readouterr().out


def test_only_failed_rules_are_counted():
    results = [("critical", "Passed"), ("critical", "Failed"), ("warning", "Failed"),
               ("warning", "Passed"), ("warning", "Failed")]
    assert dq_alerts.count_issues(results) == (1, 2)


def test_run_results_errors_are_critical_and_warns_are_warnings():
    statuses = ["pass", "success", "fail", "error", "warn", "warn", "skipped"]
    data = {"results": [{"status": s} for s in statuses]}
    assert dq_alerts.run_results_counts(data) == (2, 2)
    assert dq_alerts.run_results_counts({}) == (0, 0)


def test_gold_publishes_from_the_file_and_survives_a_missing_one(tmp_path, monkeypatch):
    publish = MagicMock()
    monkeypatch.setattr(dq_alerts, "publish", publish)
    path = tmp_path / "run_results.json"
    path.write_text(json.dumps({"results": [{"status": "error"}, {"status": "warn"}]}))
    assert dq_alerts.main([str(path)]) == 0
    publish.assert_called_once_with("gold", 1, 1)
    publish.reset_mock()
    path.write_text("{not json")
    assert dq_alerts.main([str(path)]) == 0
    assert dq_alerts.main([str(tmp_path / "absent.json")]) == 0
    publish.assert_not_called()
