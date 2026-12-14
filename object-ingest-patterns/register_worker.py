import sqlite3
import time

from common import REGISTER_BUCKET, connect, process


def main():
    db = connect()
    print("register worker: polling the registrations table")
    while True:
        try:
            rows = db.execute(
                "SELECT request_id, key FROM registrations WHERE status = 'uploaded'"
                " ORDER BY request_id LIMIT 10"
            ).fetchall()
            for request_id, key in rows:
                process(REGISTER_BUCKET, key)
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
