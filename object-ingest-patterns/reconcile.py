import posixpath
import sqlite3
import time

from common import (EDGE_BATCH_BUCKET, IDEMPOTENT_BUCKET, PRESIGN_BUCKET, REGISTER_BUCKET, connect,
                    register, s3)
from list_worker import LOOKBACK_MINUTES, recent_prefixes


BUCKETS = (REGISTER_BUCKET, PRESIGN_BUCKET, IDEMPOTENT_BUCKET, EDGE_BATCH_BUCKET)


def reconcile(db):
    paginator = s3.get_paginator("list_objects_v2")
    for bucket in BUCKETS:
        for prefix in recent_prefixes():
            for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
                for obj in page.get("Contents", []):
                    key = obj["Key"]
                    request_id = posixpath.splitext(posixpath.basename(key))[0]
                    if register(db, request_id, bucket, key):
                        print(f"  recovered s3://{bucket}/{key}")


def main():
    db = connect()
    print(f"reconciler: scanning the last {LOOKBACK_MINUTES} minutes of {', '.join(BUCKETS)}")
    while True:
        try:
            reconcile(db)
        except sqlite3.OperationalError as e:
            print(f"  database error: {e}; retrying")
        time.sleep(5)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
