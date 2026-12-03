import hmac
import json
import os
import sqlite3
from datetime import datetime, timezone

import requests
from flask import Flask, jsonify, request

app = Flask(__name__)

EVENTS_FILE = os.environ.get("EVENTS_FILE", "events.jsonl")
DB_FILE = os.environ.get("DB_FILE", "dedupe.db")
WEBHOOK_SECRET = os.environ.get("WEBHOOK_SECRET", "")
ZOHO_FUNCTION_URL = os.environ.get("ZOHO_FUNCTION_URL", "")
ZOHO_TIMEOUT = int(os.environ.get("ZOHO_TIMEOUT", "15"))


def get_db():
    conn = sqlite3.connect(DB_FILE, timeout=10)
    conn.execute(
        "CREATE TABLE IF NOT EXISTS processed ("
        "app_id TEXT NOT NULL, type TEXT NOT NULL, outcome TEXT NOT NULL, "
        "event_id TEXT, created_at TEXT, "
        "PRIMARY KEY (app_id, type, outcome))"
    )
    return conn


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


def claim(conn, event):
    try:
        conn.execute(
            "INSERT INTO processed (app_id, type, outcome, event_id, created_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (
                event["app_id"],
                event["type"],
                event["outcome"],
                event["event_id"],
                datetime.now(timezone.utc).isoformat(),
            ),
        )
        conn.commit()
        return True
    except sqlite3.IntegrityError:
        return False


def release(conn, event):
    conn.execute(
        "DELETE FROM processed WHERE app_id = ? AND type = ? AND outcome = ?",
        (event["app_id"], event["type"], event["outcome"]),
    )
    conn.commit()


def forward(event):
    response = requests.post(ZOHO_FUNCTION_URL, json=event, timeout=ZOHO_TIMEOUT)
    response.raise_for_status()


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

    with open(EVENTS_FILE, "a", encoding="utf-8") as f:
        f.write(json.dumps({
            "received_at": datetime.now(timezone.utc).isoformat(),
            "data": payload,
        }) + "\n")

    event = extract_event(payload)
    if event is None:
        return jsonify(error="missing required fields"), 400

    if not ZOHO_FUNCTION_URL:
        return jsonify(status="received", forwarded=False, event=event), 200

    conn = get_db()
    try:
        if not claim(conn, event):
            return jsonify(status="duplicate", forwarded=False), 200
        try:
            forward(event)
        except requests.RequestException:
            release(conn, event)
            return jsonify(error="forward failed"), 502
    finally:
        conn.close()

    return jsonify(status="forwarded", forwarded=True, event=event), 200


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
