import os
import sqlite3
import time

from botocore.exceptions import BotoCoreError, ClientError

from common import EDGE_LEDGER_BUCKET, connect, s3
from edge_ledger_gateway import enqueue, record, request_id_of
from list_worker import LOOKBACK_MINUTES, recent_prefixes

# Rows younger than this are probably still on their way through the queue.
GRACE_SECONDS = int(os.environ.get("GRACE_SECONDS", "15"))


def record_missing_rows(db):
    paginator = s3.get_paginator("list_objects_v2")
    for prefix in recent_prefixes():
        for page in paginator.paginate(Bucket=EDGE_LEDGER_BUCKET, Prefix=prefix):
            for obj in page.get("Contents", []):
                request_id = request_id_of(obj["Key"])
                before = db.total_changes
                record(db, request_id, obj["Key"])
                if db.total_changes > before:
                    print(f"  {request_id}: object without a row, recorded")


def requeue_stuck_rows(db):
    stale = f"-{GRACE_SECONDS} seconds"
    rows = db.execute(
        "SELECT request_id, key FROM edge_ledger WHERE status = 'received'"
        " AND created_at < datetime('now', ?)"
        " AND (requeued_at IS NULL OR requeued_at < datetime('now', ?))",
        (stale, stale),
    ).fetchall()
    for request_id, key in rows:
        enqueue(request_id, key)
        db.execute(
            "UPDATE edge_ledger SET requeued_at = CURRENT_TIMESTAMP WHERE request_id = ?", (request_id,)
        )
        print(f"  {request_id}: stuck in 'received', re-enqueued")


def main():
    db = connect()
    print(f"edge ledger reconciler: last {LOOKBACK_MINUTES} minutes of {EDGE_LEDGER_BUCKET}, rows stuck in 'received'")
    while True:
        try:
            record_missing_rows(db)
            requeue_stuck_rows(db)
        except (sqlite3.OperationalError, BotoCoreError, ClientError) as e:
            print(f"  error: {e}; retrying")
        time.sleep(5)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
