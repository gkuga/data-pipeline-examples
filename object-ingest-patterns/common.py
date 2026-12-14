import os
import sqlite3

import boto3

ENDPOINT = os.environ.get("AWS_ENDPOINT_URL", "http://localhost:5055")
DB_PATH = os.environ.get("DB_PATH", "state.db")
GATEWAY_URL = os.environ.get("GATEWAY_URL", "http://localhost:8080")
REGISTER_GATEWAY_URL = os.environ.get("REGISTER_GATEWAY_URL", "http://localhost:8081")
ENQUEUE_GATEWAY_URL = os.environ.get("ENQUEUE_GATEWAY_URL", "http://localhost:8082")

NOTIFY_BUCKET = "notify-raw"
GATEWAY_BUCKET = "gateway-raw"
LIST_BUCKET = "list-raw"
REGISTER_BUCKET = "register-raw"
ENQUEUE_BUCKET = "enqueue-raw"
QUEUE_NAME = "events"
DLQ_NAME = "events-dlq"
ENQUEUE_QUEUE_NAME = "enqueue-events"

s3 = boto3.client("s3", endpoint_url=ENDPOINT)
sqs = boto3.client("sqs", endpoint_url=ENDPOINT)

SCHEMA = """
CREATE TABLE requests (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    status     TEXT NOT NULL,
    key        TEXT,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE registrations (
    request_id TEXT PRIMARY KEY,
    key        TEXT NOT NULL,
    status     TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE processed (
    bucket       TEXT NOT NULL,
    key          TEXT NOT NULL,
    processed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (bucket, key)
);
"""


def connect():
    # A short timeout makes a locked database fail fast, like an unreachable RDB.
    return sqlite3.connect(DB_PATH, timeout=2, isolation_level=None)


def process(bucket, key):
    body = s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
    print(f"  processed s3://{bucket}/{key}: {body.strip()}")


def is_processed(db, bucket, key):
    row = db.execute("SELECT 1 FROM processed WHERE bucket = ? AND key = ?", (bucket, key))
    return row.fetchone() is not None


def mark_processed(db, bucket, key):
    db.execute("INSERT OR IGNORE INTO processed (bucket, key) VALUES (?, ?)", (bucket, key))
