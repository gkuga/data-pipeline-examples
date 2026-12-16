import os
import sqlite3
import time
from datetime import datetime, timedelta, timezone

from common import LIST_BUCKET, connect, is_processed, mark_processed, process, s3

# Prefixes are rescanned for this many minutes, so objects that show up late
# under a recent minute are still picked up.
LOOKBACK_MINUTES = int(os.environ.get("LOOKBACK_MINUTES", "2"))


def recent_prefixes():
    now = datetime.now(timezone.utc)
    for m in range(LOOKBACK_MINUTES, -1, -1):
        yield f"{now - timedelta(minutes=m):%Y/%m/%d/%H%M}/"


def scan(db):
    paginator = s3.get_paginator("list_objects_v2")
    for prefix in recent_prefixes():
        for page in paginator.paginate(Bucket=LIST_BUCKET, Prefix=prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                if is_processed(db, LIST_BUCKET, key):
                    continue
                process(LIST_BUCKET, key)
                mark_processed(db, LIST_BUCKET, key)


def main():
    db = connect()
    print(f"list worker: scanning the last {LOOKBACK_MINUTES} minutes of {LIST_BUCKET}")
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
