import posixpath
import sqlite3
import time

from common import REGISTER_BUCKET, connect, s3
from list_worker import LOOKBACK_MINUTES, recent_prefixes


def reconcile(db):
    paginator = s3.get_paginator("list_objects_v2")
    for prefix in recent_prefixes():
        for page in paginator.paginate(Bucket=REGISTER_BUCKET, Prefix=prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                request_id = posixpath.splitext(posixpath.basename(key))[0]
                inserted = db.execute(
                    "INSERT OR IGNORE INTO registrations (request_id, key, status)"
                    " VALUES (?, ?, 'uploaded')",
                    (request_id, key),
                ).rowcount
                if inserted:
                    print(f"  recovered s3://{REGISTER_BUCKET}/{key}")


def main():
    db = connect()
    print(f"reconciler: scanning the last {LOOKBACK_MINUTES} minutes of {REGISTER_BUCKET}")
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
