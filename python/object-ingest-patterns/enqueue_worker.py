import json
import os
import time

from botocore.exceptions import ClientError

from common import ENQUEUE_QUEUE_NAME, connect, is_processed, mark_processed, process, sqs

QUEUE_NAME = os.environ.get("QUEUE_NAME", ENQUEUE_QUEUE_NAME)


def handle(db, message):
    body = json.loads(message["Body"])
    bucket, key = body["bucket"], body["key"]
    if is_processed(db, bucket, key):
        print(f"  skipped s3://{bucket}/{key}: already processed")
        return
    process(bucket, key)
    mark_processed(db, bucket, key)


def receive(queue_url):
    resp = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=5)
    return resp.get("Messages", [])


def main():
    db = connect()
    print(f"queue worker: polling {QUEUE_NAME}")
    while True:
        try:
            queue_url = sqs.get_queue_url(QueueName=QUEUE_NAME)["QueueUrl"]
            messages = receive(queue_url)
        except ClientError as e:
            print(f"  queue error: {e}; retrying")
            time.sleep(2)
            continue
        for message in messages:
            try:
                handle(db, message)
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
