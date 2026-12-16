import sqlite3
import time

from common import GATEWAY_BUCKET, connect, process


def main():
    db = connect()
    print("gateway worker: polling the requests table")
    while True:
        try:
            rows = db.execute(
                "SELECT id, key FROM requests WHERE status = 'uploaded' ORDER BY id LIMIT 10"
            ).fetchall()
            for request_id, key in rows:
                process(GATEWAY_BUCKET, key)
                db.execute("UPDATE requests SET status = 'done' WHERE id = ?", (request_id,))
        except sqlite3.OperationalError as e:
            print(f"  database error: {e}; retrying")
        time.sleep(1)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
