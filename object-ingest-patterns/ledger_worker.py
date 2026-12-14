import json
import time

from botocore.exceptions import ClientError

from common import LEDGER_BUCKET, LEDGER_QUEUE_NAME, connect, process, sqs
from ledger_gateway import key_for


def handle(db, request_id):
    row = db.execute("SELECT status FROM ledger WHERE id = ?", (request_id,)).fetchone()
    if row and row[0] == "done":
        print(f"  skipped request {request_id}: already done")
        return
    process(LEDGER_BUCKET, key_for(request_id))
    # A failure here, after processing, redelivers the message and processes it again.
    db.execute("UPDATE ledger SET status = 'done' WHERE id = ?", (request_id,))


def main():
    db = connect()
    print(f"ledger worker: polling {LEDGER_QUEUE_NAME}")
    while True:
        try:
            queue_url = sqs.get_queue_url(QueueName=LEDGER_QUEUE_NAME)["QueueUrl"]
            resp = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=5)
        except ClientError as e:
            print(f"  queue error: {e}; retrying")
            time.sleep(2)
            continue
        for message in resp.get("Messages", []):
            try:
                handle(db, json.loads(message["Body"])["id"])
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
