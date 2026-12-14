import os

import boto3
import nats

NATS_URL = os.environ.get("NATS_URL", "nats://localhost:4223")
ENDPOINT = os.environ.get("AWS_ENDPOINT_URL", "http://localhost:5057")

STREAM = "READINGS"
SUBJECTS = ["sensors.>"]
ARCHIVE_BUCKET = "stream-archive"

s3 = boto3.client("s3", endpoint_url=ENDPOINT)


async def connect():
    nc = await nats.connect(NATS_URL)
    return nc, nc.jetstream()
