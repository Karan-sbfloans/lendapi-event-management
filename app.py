import hmac
import json
import os

import boto3
from botocore.exceptions import BotoCoreError, ClientError
from flask import Flask, jsonify, request

app = Flask(__name__)

WEBHOOK_SECRET = os.environ.get("WEBHOOK_SECRET", "")
SQS_QUEUE_URL = os.environ.get("SQS_QUEUE_URL", "")

sqs = boto3.client("sqs", region_name=os.environ.get("AWS_REGION"))


def is_authorized():
    if not WEBHOOK_SECRET:
        return True
    provided = request.headers.get("X-Webhook-Secret", "")
    return hmac.compare_digest(provided, WEBHOOK_SECRET)


def extract_event(payload):
    if isinstance(payload, dict) and isinstance(payload.get("body"), str):
        try:
            payload = json.loads(payload["body"])
        except ValueError:
            return None
    if not isinstance(payload, dict):
        return None
    data = payload.get("data")
    if not isinstance(data, dict):
        return None
    event = {
        "event_id": payload.get("event_id"),
        "type": payload.get("type"),
        "outcome": payload.get("outcome") or "",
        "app_id": data.get("app_id"),
        "tenant_id": data.get("tenant_id"),
    }
    for key in ("event_id", "type", "app_id", "tenant_id"):
        if not event[key]:
            return None
    return event


@app.get("/health")
def health():
    return jsonify(status="ok")


@app.post("/webhook")
def webhook():
    if not is_authorized():
        return jsonify(error="unauthorized"), 401

    payload = request.get_json(silent=True)
    if payload is None:
        return jsonify(error="invalid json"), 400

    event = extract_event(payload)
    if event is None:
        return jsonify(error="missing required fields"), 400

    if not SQS_QUEUE_URL:
        return jsonify(status="received", queued=False, event=event), 200

    try:
        sqs.send_message(QueueUrl=SQS_QUEUE_URL, MessageBody=json.dumps(event))
    except (BotoCoreError, ClientError):
        return jsonify(error="queue unavailable"), 503

    return jsonify(status="queued", queued=True, event=event), 202


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 5000)))
