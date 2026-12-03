import hmac
import json
import os
from datetime import datetime, timezone

from flask import Flask, jsonify, request

app = Flask(__name__)

EVENTS_FILE = os.environ.get("EVENTS_FILE", "events.jsonl")
WEBHOOK_SECRET = os.environ.get("WEBHOOK_SECRET", "")


def is_authorized():
    if not WEBHOOK_SECRET:
        return True
    provided = request.headers.get("X-Webhook-Secret", "")
    return hmac.compare_digest(provided, WEBHOOK_SECRET)


@app.get("/health")
def health():
    return jsonify(status="ok")


@app.post("/webhook")
def webhook():
    if not is_authorized():
        return jsonify(error="unauthorized"), 401

    payload = request.get_json(silent=True)
    if payload is None:
        payload = request.form.to_dict() or request.get_data(as_text=True)

    event = {
        "received_at": datetime.now(timezone.utc).isoformat(),
        "source_ip": request.headers.get("X-Forwarded-For", request.remote_addr),
        "content_type": request.content_type,
        "data": payload,
    }

    with open(EVENTS_FILE, "a", encoding="utf-8") as f:
        f.write(json.dumps(event) + "\n")

    return jsonify(status="received"), 200


@app.get("/events")
def events():
    if not is_authorized():
        return jsonify(error="unauthorized"), 401

    if not os.path.exists(EVENTS_FILE):
        return jsonify([])

    with open(EVENTS_FILE, encoding="utf-8") as f:
        return jsonify([json.loads(line) for line in f if line.strip()])


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 5000)))
