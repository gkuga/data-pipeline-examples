import json
import random
import sqlite3

from botocore.exceptions import BotoCoreError, ClientError

from common import (CRASH_AFTER_PUT_RATE, LEDGER_BUCKET, LEDGER_GATEWAY_URL, LEDGER_QUEUE_NAME,
                    JsonHandler, connect, s3, serve, sqs)


def key_for(request_id):
    return f"requests/{request_id:08d}.json"


def enqueue(request_id):
    queue_url = sqs.get_queue_url(QueueName=LEDGER_QUEUE_NAME)["QueueUrl"]
    sqs.send_message(QueueUrl=queue_url, MessageBody=json.dumps({"id": request_id}))


class Handler(JsonHandler):
    def do_POST(self):
        body = self.read_body()
        try:
            request_id = connect().execute(
                "INSERT INTO ledger (status) VALUES ('received')"
            ).lastrowid
        except sqlite3.OperationalError as e:
            print(f"rejected a reading: database error: {e}")
            self.reply(503, {"error": f"database error: {e}"})
            return
        try:
            s3.put_object(Bucket=LEDGER_BUCKET, Key=key_for(request_id), Body=body)
        except (BotoCoreError, ClientError) as e:
            self.reply(503, {"error": f"storage error: {e}"})
            return
        if random.random() < CRASH_AFTER_PUT_RATE:
            # Fault injection: the process dies here, so no message and no answer.
            print(f"request {request_id}: stored, then crashed before enqueueing")
            return
        try:
            enqueue(request_id)
        except (BotoCoreError, ClientError) as e:
            print(f"request {request_id}: stored, enqueue failed: {e}")
            self.reply(202, {"request_id": request_id, "queued": False})
            return
        print(f"request {request_id}: stored and enqueued")
        self.reply(200, {"request_id": request_id, "queued": True})


if __name__ == "__main__":
    serve("ledger gateway", LEDGER_GATEWAY_URL, Handler)
