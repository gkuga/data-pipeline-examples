import json
import os
import random
import sqlite3
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import boto3

ENDPOINT = os.environ.get("AWS_ENDPOINT_URL", "http://localhost:5055")
DB_PATH = os.environ.get("DB_PATH", "state.db")
GATEWAY_URL = os.environ.get("GATEWAY_URL", "http://localhost:8080")
REGISTER_GATEWAY_URL = os.environ.get("REGISTER_GATEWAY_URL", "http://localhost:8081")
ENQUEUE_GATEWAY_URL = os.environ.get("ENQUEUE_GATEWAY_URL", "http://localhost:8082")
IDEMPOTENT_GATEWAY_URL = os.environ.get("IDEMPOTENT_GATEWAY_URL", "http://localhost:8083")
SPOOL_GATEWAY_URL = os.environ.get("SPOOL_GATEWAY_URL", "http://localhost:8084")
BATCH_GATEWAY_URL = os.environ.get("BATCH_GATEWAY_URL", "http://localhost:8085")
PRESIGN_GATEWAY_URL = os.environ.get("PRESIGN_GATEWAY_URL", "http://localhost:8086")
OUTBOX_GATEWAY_URL = os.environ.get("OUTBOX_GATEWAY_URL", "http://localhost:8087")
SPLIT_GATEWAY_URL = os.environ.get("SPLIT_GATEWAY_URL", "http://localhost:8088")
EDGE_BATCH_GATEWAY_URL = os.environ.get("EDGE_BATCH_GATEWAY_URL", "http://localhost:8089")
LEDGER_GATEWAY_URL = os.environ.get("LEDGER_GATEWAY_URL", "http://localhost:8090")
EDGE_LEDGER_GATEWAY_URL = os.environ.get("EDGE_LEDGER_GATEWAY_URL", "http://localhost:8091")
EDGE_PULL_GATEWAY_URL = os.environ.get("EDGE_PULL_GATEWAY_URL", "http://localhost:8092")
CRASH_AFTER_PUT_RATE = float(os.environ.get("CRASH_AFTER_PUT_RATE", "0"))
DROP_RESPONSE_RATE = float(os.environ.get("DROP_RESPONSE_RATE", "0"))

NOTIFY_BUCKET = "notify-raw"
GATEWAY_BUCKET = "gateway-raw"
LIST_BUCKET = "list-raw"
REGISTER_BUCKET = "register-raw"
ENQUEUE_BUCKET = "enqueue-raw"
IDEMPOTENT_BUCKET = "idempotent-raw"
SPOOL_BUCKET = "spool-raw"
BATCH_BUCKET = "batch-raw"
PRESIGN_BUCKET = "presign-raw"
OUTBOX_BUCKET = "outbox-raw"
SPLIT_BUCKET = "split-archive"
EDGE_BATCH_BUCKET = "edge-batch-raw"
LEDGER_BUCKET = "ledger-raw"
EDGE_LEDGER_BUCKET = "edge-ledger-raw"
EDGE_PULL_BUCKET = "edge-pull-raw"
QUEUE_NAME = "events"
DLQ_NAME = "events-dlq"
ENQUEUE_QUEUE_NAME = "enqueue-events"
OUTBOX_QUEUE_NAME = "outbox-events"
HOT_QUEUE_NAME = "hot-events"
LEDGER_QUEUE_NAME = "ledger-events"
EDGE_LEDGER_QUEUE_NAME = "edge-ledger-events"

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
    bucket     TEXT NOT NULL,
    key        TEXT NOT NULL,
    status     TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE outbox (
    id         TEXT PRIMARY KEY,
    bucket     TEXT NOT NULL,
    key        TEXT NOT NULL,
    sent       INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE ledger (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    status      TEXT NOT NULL,
    created_at  TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    requeued_at TEXT
);
CREATE TABLE edge_ledger (
    request_id  TEXT PRIMARY KEY,
    key         TEXT NOT NULL,
    status      TEXT NOT NULL,
    created_at  TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    requeued_at TEXT
);
CREATE TABLE processed_batches (
    batch_id     TEXT PRIMARY KEY,
    device       TEXT NOT NULL,
    key          TEXT NOT NULL,
    first_seq    INTEGER NOT NULL,
    last_seq     INTEGER NOT NULL,
    processed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE device_progress (
    device            TEXT PRIMARY KEY,
    processed_through INTEGER NOT NULL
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
    lines = body.strip().splitlines()
    if len(lines) == 1:
        print(f"  processed s3://{bucket}/{key}: {lines[0]}")
        return
    seqs = [json.loads(line)["seq"] for line in lines]
    missing = sorted(set(range(seqs[0], seqs[-1] + 1)) - set(seqs))
    gaps = f"missing seq {missing}" if missing else "no gaps"
    print(f"  processed s3://{bucket}/{key}: {len(lines)} readings, seq {seqs[0]}-{seqs[-1]}, {gaps}")


def is_processed(db, bucket, key):
    row = db.execute("SELECT 1 FROM processed WHERE bucket = ? AND key = ?", (bucket, key))
    return row.fetchone() is not None


def mark_processed(db, bucket, key):
    db.execute("INSERT OR IGNORE INTO processed (bucket, key) VALUES (?, ?)", (bucket, key))


def register(db, request_id, bucket, key):
    """Returns True if this call added the row."""
    # OR IGNORE: a retry or the reconciler may have registered the object first.
    return db.execute(
        "INSERT OR IGNORE INTO registrations (request_id, bucket, key, status)"
        " VALUES (?, ?, ?, 'uploaded')",
        (request_id, bucket, key),
    ).rowcount == 1


def drop_response():
    """Fault injection: the object is stored but the client never hears back."""
    return random.random() < DROP_RESPONSE_RATE


class JsonHandler(BaseHTTPRequestHandler):
    def read_body(self):
        return self.rfile.read(int(self.headers["Content-Length"]))

    def reply(self, status, payload):
        data = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args):
        pass


def serve(name, url, handler):
    port = int(url.rsplit(":", 1)[1])
    server = ThreadingHTTPServer(("localhost", port), handler)
    print(f"{name}: listening on {url}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
