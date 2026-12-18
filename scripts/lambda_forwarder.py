"""Forward Kafka funnel_metrics to the funnel writer Lambda (beta, AWS). Ctrl-C stops it.

Consumer group `lambda-forwarder` on funnel_metrics (read_committed: Flink's sink is
exactly-once). Messages are batched, up to 100 or 5 s, and sent in one synchronous Invoke of
edp-beta-funnel-writer. Offsets are committed only after the Lambda answered without an error, so
a failed batch is read again. Throttling is retried with backoff; any other error stops the script
with a non-zero exit code (it does not skip a batch).

Uses the local AWS session. If it has expired: run `aws login`, then start this again.

    .venv/bin/python scripts/lambda_forwarder.py [--bootstrap localhost:9092] [--once]
                                                 [--from-beginning]
Without a committed offset it starts at the end of the topic (live data only).
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import time
from collections.abc import Callable

REGION = "us-east-1"
FUNCTION = "edp-beta-funnel-writer"
TOPIC = "funnel_metrics"
GROUP = "lambda-forwarder"
MAX_BATCH = 100
MAX_WAIT_S = 5.0
RETRY_ATTEMPTS = 6
THROTTLE_CODES = {
    "TooManyRequestsException",
    "ThrottlingException",
    "Throttling",
    "RequestLimitExceeded",
    "ServiceException",
    "ProvisionedThroughputExceededException",
}


class ForwardError(RuntimeError):
    """The Lambda failed (not just throttled): the batch was not committed."""


def build_payload(records) -> bytes:
    """The Lambda event for a batch of Kafka records (lambdas/funnel_writer.py)."""
    return json.dumps(
        {
            "records": [
                {
                    "topic": r.topic,
                    "partition": r.partition,
                    "offset": r.offset,
                    "key": r.key.decode() if r.key else None,
                    "value": r.value.decode(),
                }
                for r in records
            ]
        }
    ).encode()


def invoke_with_retry(
    client,
    payload: bytes,
    function: str = FUNCTION,
    attempts: int = RETRY_ATTEMPTS,
    sleep: Callable[[float], None] = time.sleep,
) -> dict:
    """Synchronous Invoke. Throttling is retried with exponential backoff; a function error or any
    other failure raises ForwardError at once. Returns the Lambda's JSON answer."""
    from botocore.exceptions import ClientError

    for attempt in range(attempts):
        try:
            resp = client.invoke(
                FunctionName=function, InvocationType="RequestResponse", Payload=payload
            )
        except ClientError as e:
            code = e.response.get("Error", {}).get("Code", "")
            if code in THROTTLE_CODES and attempt < attempts - 1:
                sleep(min(30.0, 2.0**attempt) * (0.5 + random.random() / 2))
                continue
            raise ForwardError(f"invoke failed: {code or e}") from e
        body = resp["Payload"].read()
        if resp.get("FunctionError"):
            raise ForwardError(
                f"{function} returned {resp['FunctionError']}: {body.decode()[:500]}"
            )
        return json.loads(body or b"{}")
    raise ForwardError("invoke was throttled on every attempt")  # pragma: no cover


def collect_batch(
    consumer,
    max_batch: int = MAX_BATCH,
    max_wait_s: float = MAX_WAIT_S,
    clock: Callable[[], float] = time.monotonic,
    should_stop: Callable[[], bool] = lambda: False,
) -> list:
    """Records until max_batch of them, or max_wait_s after the first one arrived."""
    batch: list = []
    first_at = None
    while len(batch) < max_batch and not should_stop():
        if first_at is not None and clock() - first_at >= max_wait_s:
            break
        got = consumer.poll(timeout_ms=500, max_records=max_batch - len(batch))
        for records in got.values():
            batch.extend(records)
        if batch and first_at is None:
            first_at = clock()
    return batch


def forward_forever(
    consumer,
    client,
    once: bool = False,
    should_stop: Callable[[], bool] = lambda: False,
    log: Callable[[str], None] = print,
    **kwargs,
) -> int:
    """Batch, invoke, commit; repeat. Returns the number of messages forwarded."""
    total = 0
    while not should_stop():
        batch = collect_batch(consumer, should_stop=should_stop, **kwargs)
        if not batch:
            continue
        answer = invoke_with_retry(client, build_payload(batch))
        consumer.commit()  # only after the Lambda said yes
        total += len(batch)
        log(f"forwarded {len(batch)} messages (total {total}); lambda: {answer}")
        if once:
            break
    return total


def check_aws_session():
    """The local boto3 session, after proving it works. Exits with a hint if it does not."""
    import boto3
    from botocore.exceptions import BotoCoreError, ClientError

    session = boto3.Session(region_name=REGION)
    try:
        session.client("sts").get_caller_identity()
    except (BotoCoreError, ClientError) as e:
        print(f"AWS session is not usable ({type(e).__name__}): run `aws login`.", file=sys.stderr)
        raise SystemExit(2) from e
    return session


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--once", action="store_true", help="stop after the first batch")
    ap.add_argument("--from-beginning", action="store_true", help="when the group has no offset")
    args = ap.parse_args(argv)

    session = check_aws_session()
    client = session.client("lambda")
    from kafka import KafkaConsumer

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=args.bootstrap,
        group_id=GROUP,
        enable_auto_commit=False,
        auto_offset_reset="earliest" if args.from_beginning else "latest",
        isolation_level="read_committed",
    )
    print(f"forwarding {TOPIC} (group {GROUP}) to {FUNCTION}; Ctrl-C to stop", flush=True)
    try:
        forward_forever(consumer, client, once=args.once)
    except KeyboardInterrupt:
        print("stopped")
    except ForwardError as e:
        print(f"FAILED, offsets not committed: {e}", file=sys.stderr)
        return 1
    finally:
        consumer.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
