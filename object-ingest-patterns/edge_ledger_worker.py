import json
import time

from botocore.exceptions import ClientError

from common import EDGE_LEDGER_BUCKET, EDGE_LEDGER_QUEUE_NAME, connect, process, sqs


def handle(db, request_id, key):
    row = db.execute("SELECT status FROM edge_ledger WHERE request_id = ?", (request_id,)).fetchone()
    if row and row[0] == "done":
        print(f"  skipped {request_id}: already done")
        return
    process(EDGE_LEDGER_BUCKET, key)
    # Upsert: the gateway may have stored the object without ever writing its row.
    db.execute(
        "INSERT INTO edge_ledger (request_id, key, status) VALUES (?, ?, 'done')"
        " ON CONFLICT (request_id) DO UPDATE SET status = 'done'",
        (request_id, key),
    )


def main():
    db = connect()
    print(f"edge ledger worker: polling {EDGE_LEDGER_QUEUE_NAME}")
    while True:
        try:
            queue_url = sqs.get_queue_url(QueueName=EDGE_LEDGER_QUEUE_NAME)["QueueUrl"]
            resp = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=5)
        except ClientError as e:
            print(f"  queue error: {e}; retrying")
            time.sleep(2)
            continue
        for message in resp.get("Messages", []):
            body = json.loads(message["Body"])
            try:
                handle(db, body["id"], body["key"])
            except Exception as e:
                # Left undeleted, it is redelivered after the visibility timeout.
                print(f"  failed: {e}")
                continue
            sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=message["ReceiptHandle"])


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
