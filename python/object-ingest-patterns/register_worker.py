import sqlite3
import time

from common import connect, process


def main():
    db = connect()
    print("register worker: polling the registrations table")
    while True:
        try:
            rows = db.execute(
                "SELECT request_id, bucket, key FROM registrations WHERE status = 'uploaded'"
                " ORDER BY request_id LIMIT 10"
            ).fetchall()
            for request_id, bucket, key in rows:
                process(bucket, key)
                db.execute(
                    "UPDATE registrations SET status = 'done' WHERE request_id = ?", (request_id,)
                )
        except sqlite3.OperationalError as e:
            print(f"  database error: {e}; retrying")
        time.sleep(1)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
