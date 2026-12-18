"""scripts/lambda_forwarder.py with a fake consumer and Lambda client. No Kafka, no AWS."""

from __future__ import annotations

import importlib.util
import io
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from botocore.exceptions import ClientError

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location(
    "lambda_forwarder", ROOT / "scripts/lambda_forwarder.py"
)
fw = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fw)


def rec(i, partition=0):
    return SimpleNamespace(
        topic="funnel_metrics",
        partition=partition,
        offset=i,
        key=f"k{i}".encode(),
        value=json.dumps({"n": i}).encode(),
    )


class FakeConsumer:
    """poll() hands out the scripted batches one by one; then nothing."""

    def __init__(self, polls):
        self.polls = list(polls)
        self.commits = 0
        self.events = []

    def poll(self, timeout_ms=0, max_records=None):
        if not self.polls:
            return {}
        records = self.polls.pop(0)
        if max_records is not None:
            records, rest = records[:max_records], records[max_records:]
            if rest:
                self.polls.insert(0, rest)
        return {"tp": records} if records else {}

    def commit(self):
        self.commits += 1
        self.events.append("commit")


class FakeLambda:
    def __init__(self, results):
        self.results = list(results)  # each: dict (ok body), "function_error", or ClientError
        self.calls = []
        self.events = None

    def invoke(self, FunctionName, InvocationType, Payload):
        self.calls.append((FunctionName, InvocationType, json.loads(Payload)))
        if self.events is not None:
            self.events.append("invoke")
        r = self.results.pop(0)
        if isinstance(r, Exception):
            raise r
        if r == "function_error":
            return {"FunctionError": "Unhandled", "Payload": io.BytesIO(b'{"errorMessage":"x"}')}
        return {"Payload": io.BytesIO(json.dumps(r).encode())}


def client_error(code):
    return ClientError({"Error": {"Code": code, "Message": "m"}}, "Invoke")


def test_payload_has_topic_partition_offset_key_value():
    body = json.loads(fw.build_payload([rec(3, partition=2)]))
    assert body == {
        "records": [
            {
                "topic": "funnel_metrics",
                "partition": 2,
                "offset": 3,
                "key": "k3",
                "value": '{"n": 3}',
            }
        ]
    }


def test_batch_stops_at_100_messages():
    consumer = FakeConsumer([[rec(i) for i in range(250)]])
    assert len(fw.collect_batch(consumer)) == 100
    assert len(fw.collect_batch(consumer)) == 100


def test_batch_stops_5_seconds_after_the_first_message():
    now = [0.0]

    def clock():
        return now[0]

    class Slow(FakeConsumer):
        def poll(self, timeout_ms=0, max_records=None):
            now[0] += 2.0  # each poll takes 2 s
            return super().poll(timeout_ms, max_records)

    consumer = Slow([[rec(0)], [rec(1)], [rec(2)], [rec(3)], [rec(4)], [rec(5)]])
    batch = fw.collect_batch(consumer, clock=clock)
    # first message at t=2; the poll that ends at t=8 is the first one after 5 s have passed
    assert [r.offset for r in batch] == [0, 1, 2, 3]


def test_commit_only_after_a_successful_invoke():
    consumer = FakeConsumer([[rec(0), rec(1)]])
    lam = FakeLambda([{"written": 2}])
    lam.events = consumer.events
    n = fw.forward_forever(consumer, lam, once=True, max_wait_s=0)
    assert n == 2 and consumer.events == ["invoke", "commit"]
    assert lam.calls[0][1] == "RequestResponse"


def test_function_error_is_loud_and_nothing_is_committed():
    consumer = FakeConsumer([[rec(0)]])
    with pytest.raises(fw.ForwardError):
        fw.forward_forever(consumer, FakeLambda(["function_error"]), once=True, max_wait_s=0)
    assert consumer.commits == 0


def test_throttling_is_retried_with_backoff_then_succeeds():
    sleeps = []
    lam = FakeLambda(
        [
            client_error("TooManyRequestsException"),
            client_error("ThrottlingException"),
            {"written": 1},
        ]
    )
    out = fw.invoke_with_retry(lam, b"{}", sleep=sleeps.append)
    assert out == {"written": 1} and len(lam.calls) == 3 and len(sleeps) == 2
    assert sleeps[1] > sleeps[0] * 0.9  # growing (within the jitter)


def test_throttling_every_time_ends_in_an_error():
    lam = FakeLambda([client_error("TooManyRequestsException")] * 3)
    with pytest.raises(fw.ForwardError):
        fw.invoke_with_retry(lam, b"{}", attempts=3, sleep=lambda s: None)
    assert len(lam.calls) == 3


def test_other_client_errors_are_not_retried():
    lam = FakeLambda([client_error("AccessDeniedException"), {"written": 1}])
    with pytest.raises(fw.ForwardError):
        fw.invoke_with_retry(lam, b"{}", sleep=lambda s: None)
    assert len(lam.calls) == 1
