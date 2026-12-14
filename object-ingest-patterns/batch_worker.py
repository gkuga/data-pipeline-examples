import json
import os
import sqlite3
import time
from datetime import datetime, timedelta, timezone

from common import BATCH_BUCKET, connect, is_processed, mark_processed, s3

BUCKET = os.environ.get("BUCKET", BATCH_BUCKET)


def manifest_prefixes():
    today = datetime.now(timezone.utc)
    for day in (today - timedelta(days=1), today):
        yield f"manifests/{day:%Y/%m/%d}/"


def process_window(manifest_key):
    manifest = json.loads(s3.get_object(Bucket=BUCKET, Key=manifest_key)["Body"].read())
    count = 0
    for batch in manifest["batches"]:
        body = s3.get_object(Bucket=BUCKET, Key=batch["key"])["Body"].read()
        count += len(body.splitlines())
    status = "ok" if count == manifest["count"] else f"MISMATCH, manifest says {manifest['count']}"
    print(f"  processed window {manifest['window']}: {count} readings in "
          f"{len(manifest['batches'])} objects ({status})")


def scan(db):
    paginator = s3.get_paginator("list_objects_v2")
    for prefix in manifest_prefixes():
        for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
            for obj in page.get("Contents", []):
                if is_processed(db, BUCKET, obj["Key"]):
                    continue
                process_window(obj["Key"])
                mark_processed(db, BUCKET, obj["Key"])


def main():
    db = connect()
    print(f"batch worker: waiting for window manifests in {BUCKET}")
    while True:
        try:
            scan(db)
        except sqlite3.OperationalError as e:
            print(f"  database error: {e}; retrying")
        time.sleep(2)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
