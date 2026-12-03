import json
import logging
import os
import signal
import time

import boto3
import requests
from boto3.dynamodb.conditions import Attr
from botocore.exceptions import BotoCoreError, ClientError

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("worker")

REGION = os.environ.get("AWS_REGION")
SQS_QUEUE_URL = os.environ["SQS_QUEUE_URL"]
DDB_TABLE = os.environ["DDB_TABLE"]
ZOHO_FUNCTION_URL = os.environ["ZOHO_FUNCTION_URL"]
ZOHO_TIMEOUT = int(os.environ.get("ZOHO_TIMEOUT", "15"))
LOCK_SECONDS = int(os.environ.get("LOCK_SECONDS", "120"))
DEDUPE_TTL_DAYS = int(os.environ.get("DEDUPE_TTL_DAYS", "30"))
BASE_BACKOFF = int(os.environ.get("BASE_BACKOFF_SECONDS", "30"))
MAX_BACKOFF = int(os.environ.get("MAX_BACKOFF_SECONDS", "900"))

sqs = boto3.client("sqs", region_name=REGION)
table = boto3.resource("dynamodb", region_name=REGION).Table(DDB_TABLE)
running = True


def stop(signum, frame):
    global running
    running = False


def dedupe_key(event):
    return "|".join([event["app_id"], event["type"], event["outcome"]])


def build_item(event, status, now):
    return {
        "dedupe_key": dedupe_key(event),
        "status": status,
        "locked_until": now + LOCK_SECONDS,
        "event_id": event["event_id"],
        "type": event["type"],
        "outcome": event["outcome"],
        "app_id": event["app_id"],
        "tenant_id": event["tenant_id"],
        "created_at": now,
        "expires_at": now + DEDUPE_TTL_DAYS * 86400,
    }


def claim(event):
    now = int(time.time())
    condition = Attr("dedupe_key").not_exists() | (
        Attr("status").eq("processing") & Attr("locked_until").lt(now)
    )
    try:
        table.put_item(Item=build_item(event, "processing", now), ConditionExpression=condition)
        return True
    except ClientError as error:
        if error.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return False
        raise


def mark_sent(event):
    table.put_item(Item=build_item(event, "sent", int(time.time())))


def release(event):
    try:
        table.delete_item(
            Key={"dedupe_key": dedupe_key(event)},
            ConditionExpression=Attr("status").eq("processing"),
        )
    except ClientError as error:
        if error.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise


def forward(event):
    response = requests.post(ZOHO_FUNCTION_URL, json=event, timeout=ZOHO_TIMEOUT)
    response.raise_for_status()


def delete_message(message):
    sqs.delete_message(QueueUrl=SQS_QUEUE_URL, ReceiptHandle=message["ReceiptHandle"])


def backoff(message):
    count = int(message.get("Attributes", {}).get("ApproximateReceiveCount", "1"))
    delay = min(MAX_BACKOFF, BASE_BACKOFF * 2 ** (count - 1))
    try:
        sqs.change_message_visibility(
            QueueUrl=SQS_QUEUE_URL,
            ReceiptHandle=message["ReceiptHandle"],
            VisibilityTimeout=delay,
        )
    except (BotoCoreError, ClientError):
        log.exception("could not change visibility")


def handle(message):
    event = json.loads(message["Body"])
    for key in ("event_id", "type", "outcome", "app_id", "tenant_id"):
        if key not in event:
            raise ValueError("missing field " + key)

    if not claim(event):
        log.info("duplicate skipped event_id=%s", event["event_id"])
        delete_message(message)
        return

    try:
        forward(event)
    except Exception:
        release(event)
        raise

    mark_sent(event)
    delete_message(message)
    log.info("forwarded event_id=%s", event["event_id"])


def main():
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    while running:
        try:
            response = sqs.receive_message(
                QueueUrl=SQS_QUEUE_URL,
                MaxNumberOfMessages=10,
                WaitTimeSeconds=20,
                AttributeNames=["ApproximateReceiveCount"],
            )
        except (BotoCoreError, ClientError):
            log.exception("receive failed")
            time.sleep(5)
            continue

        for message in response.get("Messages", []):
            try:
                handle(message)
            except Exception:
                log.exception("processing failed message_id=%s", message["MessageId"])
                backoff(message)


if __name__ == "__main__":
    main()
