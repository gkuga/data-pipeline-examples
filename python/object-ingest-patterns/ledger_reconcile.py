import os
import sqlite3
import time

from botocore.exceptions import BotoCoreError, ClientError

from common import LEDGER_BUCKET, connect, s3
from ledger_gateway import enqueue, key_for

# Rows younger than this are probably still on their way through the queue.
GRACE_SECONDS = int(os.environ.get("GRACE_SECONDS", "15"))


def stored(request_id):
    try:
        s3.head_object(Bucket=LEDGER_BUCKET, Key=key_for(request_id))
        return True
    except ClientError:
        return False


def reconcile(db):
    stale = f"-{GRACE_SECONDS} seconds"
    rows = db.execute(
        "SELECT id FROM ledger WHERE status = 'received' AND created_at < datetime('now', ?)"
        " AND (requeued_at IS NULL OR requeued_at < datetime('now', ?))",
        (stale, stale),
    ).fetchall()
    for (request_id,) in rows:
        if not stored(request_id):
            db.execute("UPDATE ledger SET status = 'failed' WHERE id = ?", (request_id,))
            print(f"  request {request_id}: no object, marked failed")
            continue
        enqueue(request_id)
        db.execute("UPDATE ledger SET requeued_at = CURRENT_TIMESTAMP WHERE id = ?", (request_id,))
        print(f"  request {request_id}: stuck in 'received', re-enqueued")


def main():
    db = connect()
    print("ledger reconciler: looking for rows stuck in 'received'")
    while True:
        try:
            reconcile(db)
        except (sqlite3.OperationalError, BotoCoreError, ClientError) as e:
            print(f"  error: {e}; retrying")
        time.sleep(5)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
