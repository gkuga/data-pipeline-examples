import os
import sqlite3
import time
from datetime import datetime, timedelta, timezone

from botocore.exceptions import BotoCoreError, ClientError

from common import ENQUEUE_BUCKET, connect, is_processed, s3
from enqueue_gateway import enqueue
from list_worker import LOOKBACK_MINUTES, recent_prefixes

# Objects younger than this are probably still on their way through the queue.
GRACE_SECONDS = int(os.environ.get("GRACE_SECONDS", "15"))


def reconcile(db, resent):
    cutoff = datetime.now(timezone.utc) - timedelta(seconds=GRACE_SECONDS)
    paginator = s3.get_paginator("list_objects_v2")
    for prefix in recent_prefixes():
        for page in paginator.paginate(Bucket=ENQUEUE_BUCKET, Prefix=prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                if key in resent or obj["LastModified"] > cutoff:
                    continue
                if is_processed(db, ENQUEUE_BUCKET, key):
                    continue
                enqueue(key)
                resent.add(key)
                print(f"  re-enqueued s3://{ENQUEUE_BUCKET}/{key}")


def main():
    db = connect()
    resent = set()
    print(f"enqueue reconciler: scanning the last {LOOKBACK_MINUTES} minutes of {ENQUEUE_BUCKET}")
    while True:
        try:
            reconcile(db, resent)
        except (sqlite3.OperationalError, BotoCoreError, ClientError) as e:
            print(f"  error: {e}; retrying")
        time.sleep(5)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
