import json
from urllib.parse import unquote_plus

from common import QUEUE_NAME, connect, is_processed, mark_processed, process, sqs


def handle(db, message):
    body = json.loads(message["Body"])
    if body.get("Event") == "s3:TestEvent":
        return
    for record in body["Records"]:
        bucket = record["s3"]["bucket"]["name"]
        # Keys in S3 events are URL-encoded ("a b.json" arrives as "a+b.json").
        key = unquote_plus(record["s3"]["object"]["key"])
        if is_processed(db, bucket, key):
            print(f"  skipped s3://{bucket}/{key}: already processed")
            continue
        process(bucket, key)
        mark_processed(db, bucket, key)


def main():
    db = connect()
    queue_url = sqs.get_queue_url(QueueName=QUEUE_NAME)["QueueUrl"]
    print(f"notify worker: polling {queue_url}")
    while True:
        resp = sqs.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=5,
            MessageSystemAttributeNames=["ApproximateReceiveCount"],
        )
        for message in resp.get("Messages", []):
            count = message["Attributes"]["ApproximateReceiveCount"]
            try:
                handle(db, message)
            except Exception as e:
                # Left undeleted, it is redelivered after the visibility timeout.
                print(f"  failed (receive count {count}): {e}")
                continue
            sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=message["ReceiptHandle"])


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
