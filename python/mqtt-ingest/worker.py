import json
import sqlite3
import time

from common import BUCKET, connect, s3


def summarize(key):
    body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read().decode()
    readings = [json.loads(line) for line in body.splitlines()]
    devices = {}
    for r in readings:
        devices.setdefault(r["device"], []).append(r["seq"])
    parts = ", ".join(f"{d} seq {sorted(s)}" for d, s in sorted(devices.items()))
    print(f"  processed {key}: {len(readings)} readings ({parts})")


def main():
    db = connect()
    print("worker: polling the batches table")
    while True:
        try:
            rows = db.execute(
                "SELECT key FROM batches WHERE status = 'registered' ORDER BY created_at, key"
            ).fetchall()
            for (key,) in rows:
                summarize(key)
                db.execute("UPDATE batches SET status = 'done' WHERE key = ?", (key,))
        except sqlite3.OperationalError as e:
            print(f"  database error: {e}; retrying")
        time.sleep(1)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
