import json
import sqlite3
import time

from botocore.exceptions import BotoCoreError, ClientError

from common import OUTBOX_QUEUE_NAME, connect, sqs


def relay(db, queue_url):
    rows = db.execute("SELECT id, bucket, key FROM outbox WHERE sent = 0 ORDER BY id LIMIT 10")
    for row_id, bucket, key in rows.fetchall():
        sqs.send_message(QueueUrl=queue_url, MessageBody=json.dumps({"bucket": bucket, "key": key}))
        # A crash right here sends the message again on restart; the worker skips repeats.
        db.execute("UPDATE outbox SET sent = 1 WHERE id = ?", (row_id,))
        print(f"  relayed {key}")


def main():
    db = connect()
    queue_url = sqs.get_queue_url(QueueName=OUTBOX_QUEUE_NAME)["QueueUrl"]
    print(f"relay: outbox table -> {OUTBOX_QUEUE_NAME}")
    while True:
        try:
            relay(db, queue_url)
        except (sqlite3.OperationalError, BotoCoreError, ClientError) as e:
            print(f"  error: {e}; retrying")
        time.sleep(1)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
