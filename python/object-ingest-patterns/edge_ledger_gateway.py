import json
import posixpath
import random
import sqlite3

from botocore.exceptions import BotoCoreError, ClientError

from common import (CRASH_AFTER_PUT_RATE, EDGE_LEDGER_BUCKET, EDGE_LEDGER_GATEWAY_URL,
                    EDGE_LEDGER_QUEUE_NAME, JsonHandler, connect, s3, serve, sqs)
from idempotent_gateway import key_for


def request_id_of(key):
    return posixpath.splitext(posixpath.basename(key))[0]


def record(db, request_id, key):
    db.execute(
        "INSERT OR IGNORE INTO edge_ledger (request_id, key, status) VALUES (?, ?, 'received')",
        (request_id, key),
    )


def enqueue(request_id, key):
    queue_url = sqs.get_queue_url(QueueName=EDGE_LEDGER_QUEUE_NAME)["QueueUrl"]
    sqs.send_message(QueueUrl=queue_url, MessageBody=json.dumps({"id": request_id, "key": key}))


class Handler(JsonHandler):
    def do_POST(self):
        body = self.read_body()
        key = key_for(json.loads(body))
        request_id = request_id_of(key)
        try:
            s3.put_object(Bucket=EDGE_LEDGER_BUCKET, Key=key, Body=body)
        except (BotoCoreError, ClientError) as e:
            self.reply(503, {"error": f"storage error: {e}"})
            return
        if random.random() < CRASH_AFTER_PUT_RATE:
            # Fault injection: the process dies here, before the ledger and the queue hear of it.
            print(f"{request_id}: stored, then crashed")
            return
        reply = {"request_id": request_id, "recorded": True, "queued": True}
        try:
            record(connect(), request_id, key)
        except sqlite3.OperationalError as e:
            print(f"{request_id}: stored, ledger deferred: {e}")
            reply["recorded"] = False
        try:
            enqueue(request_id, key)
        except (BotoCoreError, ClientError) as e:
            print(f"{request_id}: stored, enqueue failed: {e}")
            reply["queued"] = False
        if reply["recorded"] and reply["queued"]:
            print(f"{request_id}: stored, recorded and enqueued")
        self.reply(200 if reply["recorded"] and reply["queued"] else 202, reply)


if __name__ == "__main__":
    serve("edge ledger gateway", EDGE_LEDGER_GATEWAY_URL, Handler)
