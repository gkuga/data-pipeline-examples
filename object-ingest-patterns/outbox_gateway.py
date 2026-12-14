import sqlite3
from datetime import datetime, timezone

from botocore.exceptions import BotoCoreError, ClientError

from common import OUTBOX_BUCKET, OUTBOX_GATEWAY_URL, JsonHandler, connect, s3, serve
from register_gateway import new_request_id


def record(request_id, key):
    db = connect()
    # In a real service the business rows go into this same transaction;
    # the outbox row is what makes "rows written" and "message sent" agree.
    with db:
        db.execute("BEGIN")
        db.execute(
            "INSERT INTO outbox (id, bucket, key) VALUES (?, ?, ?)", (request_id, OUTBOX_BUCKET, key)
        )


class Handler(JsonHandler):
    def do_POST(self):
        body = self.read_body()
        request_id = new_request_id()
        key = f"{datetime.now(timezone.utc):%Y/%m/%d/%H%M}/{request_id}.json"
        try:
            s3.put_object(Bucket=OUTBOX_BUCKET, Key=key, Body=body)
            record(request_id, key)
        except (BotoCoreError, ClientError) as e:
            self.reply(503, {"error": f"storage error: {e}"})
            return
        except sqlite3.OperationalError as e:
            print(f"stored {key} but could not record it: {e}")
            self.reply(503, {"error": f"database error: {e}"})
            return
        print(f"stored and recorded {key}")
        self.reply(200, {"request_id": request_id})


if __name__ == "__main__":
    serve("outbox gateway", OUTBOX_GATEWAY_URL, Handler)
