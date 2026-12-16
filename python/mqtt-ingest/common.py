import os
import sqlite3

import boto3

ENDPOINT = os.environ.get("AWS_ENDPOINT_URL", "http://localhost:5056")
DB_PATH = os.environ.get("DB_PATH", "state.db")
MQTT_HOST = os.environ.get("MQTT_HOST", "localhost")
MQTT_PORT = int(os.environ.get("MQTT_PORT", "1884"))

BUCKET = "mqtt-raw"

s3 = boto3.client("s3", endpoint_url=ENDPOINT)

SCHEMA = """
CREATE TABLE batches (
    key        TEXT PRIMARY KEY,
    count      INTEGER NOT NULL,
    status     TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
"""


def connect():
    return sqlite3.connect(DB_PATH, timeout=2, isolation_level=None)
